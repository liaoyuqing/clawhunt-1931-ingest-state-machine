"""AC4 -- two workers racing for the same job: exactly one processes it.

The claim runs through threading on two independent engine connections, released
together by a threading.Barrier. Sequential calls to claim_one would prove nothing
about SKIP LOCKED, so both transactions stay open at the same instant: the loser
must see the row as locked and skipped, not block and not take it.

Transaction boundary: claim_one only holds a row lock. The crash-safe unit is
run_once, which claims, processes and commits in one transaction. A worker that
commits right after claiming releases the lock and leaves the job queued, which is
why the last two tests pin that at-least-once behaviour explicitly.
"""

from __future__ import annotations

import asyncio
import threading
from collections import Counter

import pytest
from sqlalchemy import select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.config import Config
from app.models import KbChunk, KbDocument, KbIngestJob
from app.state import DONE
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser
from app.worker import claim_one, process_one, run_once
from tests.conftest import make_document, make_job, make_version


@pytest.fixture()
def factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


class CountingParser(FakeParser):
    """Counts how many times a job body actually ran, under a lock."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._lock = threading.Lock()
        self.processed = 0

    def parse(self, source_uri: str) -> str:
        with self._lock:
            self.processed += 1
        return super().parse(source_uri)


def _race(
    factory: sessionmaker[Session],
    barrier: threading.Barrier,
    results: list,
    idx: int,
    worker: str,
) -> None:
    with factory() as session:
        barrier.wait(timeout=10.0)
        job = claim_one(session, worker)
        results[idx] = job.id if job is not None else None
        # Hold the row lock until both threads have looked at the queue, so the
        # race is real rather than a scheduling accident.
        barrier.wait(timeout=10.0)
        session.commit()


def test_two_workers_claim_the_same_row_only_once(session, factory, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    barrier = threading.Barrier(2)
    results: list = [None, None]
    threads = [
        threading.Thread(target=_race, args=(factory, barrier, results, 0, "worker-a")),
        threading.Thread(target=_race, args=(factory, barrier, results, 1, "worker-b")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20.0)
    assert not any(t.is_alive() for t in threads)

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    assert winners[0] == job.id
    assert results.count(None) == 1


def test_two_workers_processing_concurrently_run_the_body_once(session, factory, org_id, site_id) -> None:
    """End-to-end race: both attempt claim plus process, only one body executes."""
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()
    cfg = Config(
        dsn="postgresql+psycopg://kb@example/db", retry_delays=(0, 0, 0), chunk_size_chars=200
    )
    parser = CountingParser(default_text="\n\n".join("段" * 120 for _ in range(3)))
    embedder = FakeEmbedder(dim=8)
    notifier = FakeNotifier()
    barrier = threading.Barrier(2)
    outcomes: list = [None, None]

    def worker(idx: int, worker_id: str) -> None:
        with factory() as s:
            barrier.wait(timeout=10.0)
            claimed = claim_one(s, worker_id)
            if claimed is None:
                outcomes[idx] = None
                s.commit()
                return
            report = process_one(
                s,
                claimed,
                parser=parser,
                embedder=embedder,
                notifier=notifier,
                config=cfg,
            )
            outcomes[idx] = report.final_status
            s.commit()

    threads = [
        threading.Thread(target=worker, args=(0, "worker-a")),
        threading.Thread(target=worker, args=(1, "worker-b")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20.0)
    assert not any(t.is_alive() for t in threads)

    assert parser.processed == 1, "the job body must run exactly once"
    assert Counter(outcomes)[DONE] == 1
    assert outcomes.count(None) == 1

    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None
    assert stored.status == DONE
    assert stored.attempt == 1
    chunks = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == job.version_id)).scalars()
    )
    assert len(chunks) == 3


def test_second_worker_takes_the_next_job_instead_of_blocking(session, factory, org_id, site_id) -> None:
    """SKIP LOCKED also means the loser moves on to other work immediately."""
    document = make_document(session, org_id, site_id)
    first = make_job(session, document, make_version(session, document, 1))
    second = make_job(session, document, make_version(session, document, 2))
    session.commit()
    barrier = threading.Barrier(2)
    results: list = [None, None]

    threads = [
        threading.Thread(target=_race, args=(factory, barrier, results, 0, "worker-a")),
        threading.Thread(target=_race, args=(factory, barrier, results, 1, "worker-b")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20.0)

    claimed = {r for r in results if r is not None}
    assert claimed == {first.id, second.id}


def test_claim_marks_the_lock_owner(session, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    session.commit()
    claimed = claim_one(session, "worker-lock-owner")
    assert claimed is not None
    session.commit()
    session.expire_all()
    stored = session.get(KbIngestJob, claimed.id)
    assert stored is not None
    assert stored.locked_by == "worker-lock-owner"
    assert stored.locked_at is not None


def test_run_once_processes_each_job_exactly_once_over_ticks(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    embedder = FakeEmbedder(dim=8)
    notifier = FakeNotifier()
    document = make_document(session, org_id, site_id)
    # The claim query orders by the insertion sequence, so the enqueue order below
    # is exactly the order the worker must observe.
    jobs = [make_job(session, document, make_version(session, document, i)) for i in (1, 2)]
    session.commit()

    seen = []
    for _ in range(5):
        report = run_once(
            session, parser=parser, embedder=embedder, notifier=notifier, config=cfg
        )
        if report.claimed is None:
            break
        seen.append(report.claimed)

    assert seen == [jobs[0].id, jobs[1].id]
    assert embedder.calls == 2
    session.expire_all()
    for job in jobs:
        assert session.get(KbIngestJob, job.id).status == DONE


def test_document_pointer_is_the_last_version_after_two_jobs(session, org_id, site_id, cfg) -> None:
    parser = FakeParser(default_text="第一段。\n\n第二段。")
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1)
    v2 = make_version(session, document, 2)
    make_job(session, document, v1)
    make_job(session, document, v2)
    session.commit()
    for _ in range(4):
        report = run_once(
            session,
            parser=parser,
            embedder=FakeEmbedder(dim=8),
            notifier=FakeNotifier(),
            config=cfg,
        )
        if report.claimed is None:
            break
    session.expire_all()
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None and stored_doc.current_version_id == v2.id


def test_async_two_workers_process_one_job_once(session, factory, org_id, site_id) -> None:
    """Same race driven from asyncio: claim and process inside one transaction."""
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()
    parser = CountingParser(default_text="第一段。\n\n第二段。")

    def take(worker_id: str):
        with factory() as s:
            report = run_once(
                s,
                parser=parser,
                embedder=FakeEmbedder(dim=8),
                notifier=FakeNotifier(),
                config=Config(
                    dsn="postgresql+psycopg://kb@example/db",
                    retry_delays=(0, 0, 0),
                    worker_id=worker_id,
                ),
            )
            return report.final_status

    async def main():
        return await asyncio.gather(
            asyncio.to_thread(take, "worker-a"),
            asyncio.to_thread(take, "worker-b"),
        )

    results = asyncio.run(main())
    assert parser.processed == 1
    assert results.count(DONE) == 1
    assert results.count(None) == 1
    session.expire_all()
    stored = session.get(KbIngestJob, job.id)
    assert stored is not None and stored.status == DONE


def test_claim_without_progress_releases_the_job(session, factory, org_id, site_id) -> None:
    """The claim alone does not consume a job: commit releases the row lock."""
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    def take(worker_id: str):
        with factory() as s:
            claimed = claim_one(s, worker_id)
            result = claimed.id if claimed is not None else None
            s.commit()
            return result

    assert take("worker-a") == job.id
    assert take("worker-b") == job.id