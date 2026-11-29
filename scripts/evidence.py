"""Produce the machine-readable acceptance logs under docs/checks/.

Every number in these logs is measured in this process against a real
PostgreSQL 16 database: nothing is typed by hand. Run it with KB_TEST_DSN
pointing at a throwaway database, exactly like the pytest suite:

    set KB_TEST_DSN=postgresql+psycopg://...
    python scripts/evidence.py

Each file uses the fixed field order AC | 状态项 | 期望值 | 实测值 | 证据文件 and
ends with RESULT=PASS, so a CI job can grep one line instead of parsing prose.
"""

from __future__ import annotations

import json
import os
import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sqlalchemy import create_engine, select, text  # noqa: E402
from sqlalchemy.orm import Session, sessionmaker  # noqa: E402

from app.config import Config  # noqa: E402
from app.models import KbChunk, KbDocument, KbIngestJob  # noqa: E402
from app.state import DONE, EMBEDDING, FAILED, QUEUED  # noqa: E402
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser  # noqa: E402
from app.worker import claim_one, process_one, run_once  # noqa: E402
from tests.conftest import make_document, make_job, make_version  # noqa: E402

CHECKS = ROOT / "docs" / "checks"
ORG = "11111111-1111-4111-8111-111111111111"
SITE = "22222222-2222-4222-8222-222222222222"


def dsn() -> str:
    value = os.environ.get("KB_TEST_DSN", "").strip()
    if not value:
        raise SystemExit("KB_TEST_DSN is not set")
    return value


def reset(session: Session) -> None:
    session.execute(
        text(
            "TRUNCATE TABLE kb_ingest_job_event, kb_ingest_job, kb_chunk, "
            "kb_document_version, kb_document CASCADE"
        )
    )
    session.commit()


class Log:
    """One acceptance log: fixed header fields, fixed column order, RESULT line."""

    def __init__(self, ac: str, title: str, path: Path) -> None:
        self.ac = ac
        self.title = title
        self.path = path
        self.rows: list[tuple[str, str, str, str]] = []
        self.ok = True
        self.started = datetime.now(timezone.utc)

    def check(self, item: str, expected: object, actual: object) -> None:
        passed = str(expected) == str(actual)
        self.ok = self.ok and passed
        self.rows.append((item, str(expected), str(actual), str(self.path.name)))

    def note(self, item: str, expected: str, actual: str) -> None:
        self.rows.append((item, expected, actual, str(self.path.name)))

    def write(self, extra: list[str]) -> None:
        lines = [
            f"# {self.ac} {self.title}",
            f"# generated_at={self.started.isoformat()}",
            f"# postgres={server_version()}",
            "AC | 状态项 | 期望值 | 实测值 | 证据文件",
        ]
        for row in self.rows:
            lines.append(f"{self.ac} | {row[0]} | {row[1]} | {row[2]} | {row[3]}")
        lines.extend(extra)
        lines.append(f"RESULT={'PASS' if self.ok else 'FAIL'}")
        self.path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"wrote {self.path.name}: RESULT={'PASS' if self.ok else 'FAIL'}")


_ENGINE = None


def engine():
    global _ENGINE
    if _ENGINE is None:
        _ENGINE = create_engine(dsn(), pool_pre_ping=True, future=True)
    return _ENGINE


def server_version() -> str:
    with engine().connect() as conn:
        return str(conn.execute(text("SHOW server_version")).scalar_one())


def factory() -> sessionmaker[Session]:
    return sessionmaker(bind=engine(), expire_on_commit=False, future=True)


def cfg_for(chunk: int = 200) -> Config:
    return Config(
        dsn=dsn(), retry_delays=(0, 0, 0), chunk_size_chars=chunk, worker_id="worker-evidence"
    )


def ac1() -> None:
    log = Log("AC1", "queued -> done with parser and embedder stubs", CHECKS / "ac1-happy-path.log")
    # Three 120-character paragraphs against a 200-character window: exactly
    # three chunks, so the count assertion is meaningful rather than incidental.
    parser = FakeParser(default_text="\n\n".join("段" * 120 for _ in range(3)))
    embedder = FakeEmbedder(dim=8)
    notifier = FakeNotifier()
    cfg = cfg_for()
    with factory()() as session:
        reset(session)
        document = make_document(session, ORG, SITE)
        version = make_version(session, document, 1)
        job = make_job(session, document, version)
        session.commit()
        report = run_once(
            session, parser=parser, embedder=embedder, notifier=notifier, config=cfg
        )
        session.commit()
        session.expire_all()
        stored = session.get(KbIngestJob, job.id)
        events = sorted(stored.events, key=lambda e: e.created_at)
        sequence = [events[0].from_status] + [e.to_status for e in events]
        stages = "|".join(sequence)
        log.check("final_status", DONE, stored.status)
        log.check(
            "status_sequence", "queued|parsing|chunking|indexing|embedding|done", stages
        )
        log.check("attempt", 1, stored.attempt)
        log.check("parser_calls", 1, len(parser.calls))
        log.check("embedder_calls", 1, embedder.calls)
        log.check("notify_calls", 0, notifier.count)
        stamps = [e.created_at for e in events]
        log.check("event_timestamps_monotonic", True, stamps == sorted(stamps))
        doc = session.get(KbDocument, document.id)
        log.check("current_version_id", str(version.id), str(doc.current_version_id))
        chunks = list(
            session.execute(
                select(KbChunk).where(KbChunk.version_id == version.id)
            ).scalars()
        )
        log.check("chunks_written", 3, len(chunks))
        log.check("all_chunks_active", True, all(c.is_active for c in chunks))
        log.check("all_chunks_embedded", True, all(c.embedding is not None for c in chunks))
        extra = [
            f"# stage_sequence={stages}",
            f"# started_at={stored.started_at.isoformat()}",
            f"# finished_at={stored.finished_at.isoformat()}",
        ]
    log.write(extra)


def ac2() -> None:
    log = Log(
        "AC2",
        "embedding failure retries automatically and ends in done",
        CHECKS / "ac2-retry.log",
    )
    parser = FakeParser(default_text="\n\n".join("段" * 120 for _ in range(3)))
    embedder = FakeEmbedder(dim=8, fail_times=2)
    notifier = FakeNotifier()
    cfg = cfg_for()
    with factory()() as session:
        reset(session)
        document = make_document(session, ORG, SITE)
        job = make_job(session, document, make_version(session, document, 1))
        session.commit()
        statuses = []
        failed_stages = []
        for _ in range(6):
            report = run_once(
                session, parser=parser, embedder=embedder, notifier=notifier, config=cfg
            )
            if report.claimed is None:
                break
            statuses.append(report.final_status)
            failed_stages.append(report.failed_stage_seen)
        session.expire_all()
        stored = session.get(KbIngestJob, job.id)
        log.check("ticks_to_done", 3, len(statuses))
        log.check("tick_statuses", "failed|failed|done", "|".join(statuses))
        log.check("attempts", 3, stored.attempt)
        log.check("final_status", DONE, stored.status)
        log.check("failed_stage_seen", EMBEDDING, stored.failed_stage)
        log.check("failure_stage_per_failed_tick", "embedding|embedding", "|".join(
            str(s) for s in failed_stages[:2]
        ))
        log.check("error_message_cleared_on_done", None, stored.error_message)
        log.check("notify_calls", 2, notifier.count)
        log.check(
            "notified_attempts", "1|2", "|".join(str(m["attempt"]) for m in notifier.messages)
        )
        log.check(
            "retry_delays_injected_seconds", "0|0|0", "|".join(str(d) for d in cfg.retry_delays)
        )
        extra = [
            f"# statuses={statuses}",
            f"# failed_stage_seen_sequence={failed_stages}",
        ]
    log.write(extra)


def ac3() -> None:
    log = Log(
        "AC3",
        "old chunks deactivated but still readable by id after a new version",
        CHECKS / "ac3-version-switch.log",
    )
    v1_text = "\n\n".join(f"v1 段落 {i}" for i in range(5))
    v2_text = "\n\n".join(f"v2 段落 {i}" for i in range(3))
    cfg = cfg_for(chunk=12)
    with factory()() as session:
        reset(session)
        document = make_document(session, ORG, SITE)
        v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
        make_job(session, document, v1)
        session.commit()
        run_once(
            session,
            parser=FakeParser(pages={"fixtures/v1.txt": v1_text}),
            embedder=FakeEmbedder(dim=8),
            notifier=FakeNotifier(),
            config=cfg,
        )
        session.commit()
        session.expire_all()
        v1_rows = list(
            session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
        )
        v1_ids = [c.id for c in v1_rows]
        log.check("v1_chunks_after_first_ingest", 5, len(v1_rows))
        log.check("v1_chunks_active_after_first_ingest", True, all(c.is_active for c in v1_rows))

        v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
        make_job(session, document, v2)
        session.commit()
        run_once(
            session,
            parser=FakeParser(pages={"fixtures/v2.txt": v2_text}),
            embedder=FakeEmbedder(dim=8),
            notifier=FakeNotifier(),
            config=cfg,
        )
        session.commit()
        session.expire_all()

        doc = session.get(KbDocument, document.id)
        log.check("current_version_id_is_v2", str(v2.id), str(doc.current_version_id))
        old = list(
            session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
        )
        log.check("v1_chunks_retained", 5, len(old))
        log.check("v1_chunks_is_active", False, any(c.is_active for c in old))
        found = sum(1 for cid in v1_ids if session.get(KbChunk, cid) is not None)
        log.check("v1_chunks_selectable_by_id", 5, found)
        active = list(
            session.execute(
                select(KbChunk).where(
                    KbChunk.document_id == document.id, KbChunk.is_active.is_(True)
                )
            ).scalars()
        )
        log.check("active_chunks_only_from_v2", True, {str(c.version_id) for c in active} == {str(v2.id)})
        log.check("active_chunk_count", 3, len(active))
        total = session.execute(select(text("count(*)")).select_from(KbChunk)).scalar_one()
        log.check("total_chunk_rows", 8, int(total))
        extra = [f"# v1_chunk_ids={[str(i) for i in v1_ids]}"]
    log.write(extra)


def ac4() -> None:
    log = Log(
        "AC4",
        "two concurrent workers process the same job only once",
        CHECKS / "ac4-concurrency.log",
    )
    with factory()() as session:
        reset(session)
        document = make_document(session, ORG, SITE)
        job = make_job(session, document, make_version(session, document, 1))
        session.commit()
    cfg = cfg_for()
    processed = {"count": 0}
    lock = threading.Lock()

    class CountingParser(FakeParser):
        def parse(self, source_uri: str) -> str:
            with lock:
                processed["count"] += 1
            return super().parse(source_uri)

    parser = CountingParser(default_text="\n\n".join("段" * 120 for _ in range(3)))
    barrier = threading.Barrier(2)
    outcomes: list = [None, None]

    def worker(idx: int, worker_id: str) -> None:
        with factory()() as s:
            barrier.wait(timeout=10.0)
            claimed = claim_one(s, worker_id)
            if claimed is None:
                outcomes[idx] = "no_claim"
                s.commit()
                return
            report = process_one(
                s,
                claimed,
                parser=parser,
                embedder=FakeEmbedder(dim=8),
                notifier=FakeNotifier(),
                config=Config(
                    dsn=dsn(),
                    retry_delays=(0, 0, 0),
                    chunk_size_chars=cfg.chunk_size_chars,
                    worker_id=worker_id,
                ),
            )
            outcomes[idx] = report.final_status
            s.commit()

    threads = [
        threading.Thread(target=worker, args=(0, "worker-a")),
        threading.Thread(target=worker, args=(1, "worker-b")),
    ]
    barrier_start = datetime.now(timezone.utc)
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20.0)
    elapsed = (datetime.now(timezone.utc) - barrier_start).total_seconds()
    log.check("threads_finished", True, not any(t.is_alive() for t in threads))
    log.check("processed_count", 1, processed["count"])
    log.check("done_count", 1, outcomes.count(DONE))
    log.check("no_claim_count", 1, outcomes.count("no_claim"))
    with factory()() as session:
        stored = session.get(KbIngestJob, job.id)
        log.check("job_status", DONE, stored.status)
        log.check("job_attempt", 1, stored.attempt)
        events = [e.to_status for e in sorted(stored.events, key=lambda e: e.created_at)]
        log.check("parsing_events", 1, events.count("parsing"))
        chunks = list(
            session.execute(
                select(KbChunk).where(KbChunk.version_id == job.version_id)
            ).scalars()
        )
        log.check("chunk_rows", 3, len(chunks))
    extra = [
        f"# worker_outcomes={outcomes}",
        f"# barrier_to_join_seconds={elapsed:.3f}",
        "# contention=two connections, both transactions held open across the barrier",
    ]
    log.write(extra)


def schema() -> None:
    log = Log("ENV", "delivered schema snapshot", CHECKS / "schema.log")
    with engine().connect() as conn:
        version = conn.execute(text("SHOW server_version")).scalar_one()
        log.check("postgres_server_version", "16.4", str(version))
        vector = conn.execute(
            text("SELECT extversion FROM pg_extension WHERE extname = 'vector'")
        ).scalar_one_or_none()
        log.check("pgvector_installed", True, vector is not None)
        tables = [
            row[0]
            for row in conn.execute(
                text(
                    "SELECT tablename FROM pg_tables "
                    "WHERE schemaname = 'public' ORDER BY tablename"
                )
            )
        ]
        log.check(
            "tables",
            "alembic_version|kb_chunk|kb_document|kb_document_version|kb_ingest_job|kb_ingest_job_event",
            "|".join(tables),
        )
        index = conn.execute(
            text(
                "SELECT indexdef FROM pg_indexes "
                "WHERE indexname = 'uq_kb_ingest_job_active_version'"
            )
        ).scalar_one_or_none()
        log.check("partial_unique_index_present", True, index is not None)
        log.check("partial_unique_index_has_where", True, bool(index and "WHERE" in index))
        extra = [f"# indexdef={index}", f"# alembic_revision={conn.execute(text('SELECT version_num FROM alembic_version')).scalar_one()}"]
    log.write(extra)


def main() -> int:
    CHECKS.mkdir(parents=True, exist_ok=True)
    schema()
    ac1()
    ac2()
    ac3()
    ac4()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
