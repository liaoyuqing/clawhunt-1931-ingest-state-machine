"""AC1 -- the whole queued -> done flow with parser and embedder stubs."""

from __future__ import annotations

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import KbChunk, KbDocument, KbIngestJob
from app.state import CHUNKING, DONE, EMBEDDING, INDEXING, PARSING, QUEUED
from app.worker import claim_one, due_jobs, process_one, run_once
from tests.conftest import make_document, make_job, make_version


def _status_sequence(job: KbIngestJob) -> list[str]:
    """queued plus every recorded target status, in log order."""
    events = sorted(job.events, key=lambda e: (e.created_at, e.to_status))
    first = events[0].from_status if events else job.status
    return [first or QUEUED] + [e.to_status for e in events]


def test_claim_one_returns_the_oldest_queued_job(session, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    first = make_job(session, document, make_version(session, document, 1))
    make_job(session, document, make_version(session, document, 2))
    claimed = claim_one(session, "worker-a")
    assert claimed is not None
    assert claimed.id == first.id
    assert claimed.locked_by == "worker-a"
    assert claimed.locked_at is not None


def test_claim_one_returns_none_on_an_empty_queue(session) -> None:
    assert claim_one(session, "worker-a") is None


def test_claim_query_uses_skip_locked() -> None:
    from app.worker import CLAIM_SQL

    compiled = str(CLAIM_SQL)
    assert "FOR UPDATE SKIP LOCKED" in compiled.upper()


def test_run_once_full_pipeline_reaches_done(session, org_id, site_id, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    job = make_job(session, document, version)
    session.commit()

    report = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    assert report.final_status == DONE
    assert report.claimed == job.id
    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    assert stored.status == DONE
    assert _status_sequence(stored) == [QUEUED, PARSING, CHUNKING, INDEXING, EMBEDDING, DONE]
    assert stored.attempt == 1
    assert stored.started_at is not None
    assert stored.finished_at is not None
    assert stored.error_message is None


def test_run_once_publishes_the_version_and_activates_new_chunks(session, org_id, site_id, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    make_job(session, document, version)
    session.commit()

    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    session.expire_all()
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None
    assert stored_doc.current_version_id == version.id
    chunks = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == version.id)).scalars()
    )
    assert len(chunks) >= 1
    assert all(c.is_active for c in chunks)
    assert all(c.embedding is not None for c in chunks)


def test_timestamps_are_monotonic_across_the_pipeline(session, org_id, site_id, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    stamps = [e.created_at for e in sorted(stored.events, key=lambda e: e.created_at)]
    assert stamps == sorted(stamps)
    assert stored.started_at is not None and stored.finished_at is not None
    assert stored.started_at <= stored.finished_at


def test_parser_and_embedder_are_called_once_each(session, org_id, site_id, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    session.commit()

    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    assert parser.calls == ["fixtures/doc-1.txt"]
    assert embedder.calls == 1
    assert notifier.count == 0


def test_run_once_with_an_empty_queue_is_a_no_op(session, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    report = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)
    assert report.claimed is None
    assert report.final_status is None


def test_second_job_for_a_done_version_short_circuits(session, org_id, site_id, cfg, stubs) -> None:
    """Idempotency on (document_id, version_id): no second parse or embed."""
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    first_job = make_job(session, document, version)
    session.commit()
    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    duplicate = make_job(session, document, version)
    session.commit()
    calls_before = embedder.calls

    report = run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)

    assert report.claimed == duplicate.id
    assert report.skipped_as_duplicate is True
    assert report.final_status == DONE
    assert embedder.calls == calls_before
    assert parser.calls == ["fixtures/doc-1.txt"]
    session.expire_all()
    stored = session.get(KbIngestJob, duplicate.id)
    assert stored is not None and stored.status == DONE
    assert session.get(KbIngestJob, first_job.id).status == DONE


def test_partial_unique_index_blocks_two_active_jobs_per_version(session, org_id, site_id) -> None:
    from sqlalchemy.exc import IntegrityError

    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    make_job(session, document, version)
    session.commit()
    with pytest.raises(IntegrityError):
        make_job(session, document, version)
        session.commit()
    session.rollback()


def test_due_jobs_lists_only_runnable_rows(session, org_id, site_id, cfg, stubs) -> None:
    parser, embedder, notifier = stubs
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    session.commit()
    assert len(due_jobs(session)) == 1
    run_once(session, parser=parser, embedder=embedder, notifier=notifier, config=cfg)
    assert due_jobs(session) == []
