"""AC2 -- an embedding failure retries automatically and still ends in done.

The retry delays are injected as (0, 0, 0) by the ``cfg`` fixture, so the test
exercises the real backoff code path without waiting the production 1/5/15
minutes.
"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import Config
from app.models import KbChunk, KbDocument, KbIngestJob
from app.state import DONE, EMBEDDING, FAILED, QUEUED
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser
from app.worker import delay_for, due_jobs, run_once
from tests.conftest import make_document, make_job, make_version


def _drain(session: Session, cfg: Config, parser, embedder, notifier, limit: int = 10):
    """Run scheduler ticks until the queue is quiet; return every report."""
    reports = []
    for _ in range(limit):
        report = run_once(
            session, parser=parser, embedder=embedder, notifier=notifier, config=cfg
        )
        if report.claimed is None:
            break
        reports.append(report)
    return reports


def test_embedding_failure_then_success_reaches_done(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。\n\n第三段。")
    embedder = FakeEmbedder(dim=8, fail_times=2)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    reports = _drain(session, cfg, parser, embedder, notifier)

    assert [r.final_status for r in reports] == [FAILED, FAILED, DONE]
    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    assert stored.status == DONE
    assert stored.attempt == 3
    assert stored.failed_stage == EMBEDDING
    assert stored.error_message is None
    assert [r.failed_stage_seen for r in reports[:2]] == [EMBEDDING, EMBEDDING]


def test_each_failed_attempt_notifies_the_uploader(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8, fail_times=2)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    session.commit()

    _drain(session, cfg, parser, embedder, notifier)

    assert notifier.count == 2
    assert all(m["stage"] == EMBEDDING for m in notifier.messages)
    assert [m["attempt"] for m in notifier.messages] == [1, 2]
    assert all("embedding backend unavailable" in str(m["error"]) for m in notifier.messages)


def test_failed_job_is_not_immediately_due_when_delay_is_positive(session, org_id, site_id) -> None:
    """Production delays push the retry into the future; nothing is claimed early."""
    cfg = Config(dsn="postgresql+psycopg://kb@example/db", retry_delays=(60, 300, 900))
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8, fail_times=1)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    session.commit()

    first = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)
    assert first.final_status == FAILED
    assert due_jobs(session) == []
    second = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)
    assert second.claimed is None


def test_backoff_schedule_matches_one_five_fifteen_minutes(session, org_id, site_id) -> None:
    cfg = Config(dsn="postgresql+psycopg://kb@example/db")
    assert [delay_for(cfg, i) for i in range(3)] == [60, 300, 900]


def test_backoff_uses_the_last_configured_entry_beyond_the_list(session) -> None:
    cfg = Config(dsn="postgresql+psycopg://kb@example/db", retry_delays=(0, 0, 0))
    assert [delay_for(cfg, i) for i in range(5)] == [0, 0, 0, 0, 0]
    assert delay_for(Config(dsn="postgresql+psycopg://kb@example/db", retry_delays=(7,)), 3) == 7


def test_attempt_budget_stops_at_max_attempts(session, org_id, site_id) -> None:
    """max_attempts = 2: one first try plus one retry, then failed is terminal."""
    cfg = Config(dsn="postgresql+psycopg://kb@example/db", retry_delays=(0, 0, 0))
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8, fail_times=99)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1), max_attempts=2)
    session.commit()

    reports = _drain(session, cfg, parser, embedder, notifier)

    assert len(reports) == 2
    assert [r.final_status for r in reports] == [FAILED, FAILED]
    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    assert stored.attempt == 2
    assert stored.next_retry_at is None
    assert due_jobs(session) == []
    assert stored.status == FAILED


def test_parse_failure_is_recorded_with_its_stage(session, org_id, site_id, cfg) -> None:
    class BrokenParser(FakeParser):
        def parse(self, source_uri: str) -> str:
            raise ValueError("unsupported container format")

    parser = BrokenParser()
    embedder = FakeEmbedder(dim=8)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    report = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    assert report.final_status == FAILED
    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    assert stored.failed_stage == "parsing"
    assert "unsupported container format" in (stored.error_message or "")
    assert notifier.count == 1


def test_retry_does_not_duplicate_chunks(session, org_id, site_id, cfg) -> None:
    """A retried version must not accumulate a second set of chunk rows."""
    # Three paragraphs of 120 characters each: every one needs its own window,
    # so a successful attempt must produce exactly three chunks.
    parser = FakeParser(default_text="\n\n".join("段" * 120 for _ in range(3)))
    embedder = FakeEmbedder(dim=8, fail_times=1)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    make_job(session, document, version)
    session.commit()

    _drain(session, cfg, parser, embedder, notifier)

    session.expire_all()
    rows = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == version.id)).scalars()
    )
    assert [c.ordinal for c in rows] == [0, 1, 2]
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None and stored_doc.current_version_id == version.id


def test_failed_attempt_leaves_no_partial_version_pointer(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8, fail_times=1)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    make_job(session, document, version)
    session.commit()

    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    session.expire_all()
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None
    assert stored_doc.current_version_id is None


def test_requeue_transition_is_visible_in_the_event_log(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8, fail_times=1)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    _drain(session, cfg, parser, embedder, notifier)

    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    targets = [e.to_status for e in sorted(stored.events, key=lambda e: e.created_at)]
    assert targets.count(FAILED) == 1
    assert targets.count(QUEUED) == 1
    assert targets[-1] == DONE