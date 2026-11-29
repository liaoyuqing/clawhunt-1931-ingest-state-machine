"""Ingest worker: claim with SKIP LOCKED, drive one job, publish atomically.

Responsibility split:

* ``claim_one()`` is the only place a job gets locked. It uses
  ``SELECT ... FOR UPDATE SKIP LOCKED`` so two workers polling the same table
  can never take the same row, and neither blocks on the other.
* ``process_one()`` drives the claimed job through ``state.transition()`` and
  closes with ``switch_version()`` inside the caller's single transaction.
* ``run_once()`` is one scheduler tick: claim, process, commit, notify.

Idempotency contract (also in README): a job is keyed by
``(document_id, version_id)``. When any job for that pair is already ``done``,
the new job is closed as ``done`` without parsing, chunking or embedding again,
and no stored vector is rewritten. The partial unique index
``uq_kb_ingest_job_active_version`` allows at most one non-done job per pair, so
two concurrent enqueues cannot fan out into duplicate work either.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Sequence

from sqlalchemy import and_, delete, or_, select, text, update
from sqlalchemy.orm import Session

from app.chunking import split_text
from app.config import Config
from app.models import KbChunk, KbDocument, KbDocumentVersion, KbIngestJob
from app.state import DONE, FAILED, PIPELINE, QUEUED, transition
from app.stubs import Embedder, Notifier, Parser

log = logging.getLogger("kb.worker")

#: The claim query. SKIP LOCKED is what makes N workers safe without a mutex:
#: rows already locked by a peer are skipped instead of blocking the poll.
CLAIM_SQL = text(
    "SELECT id FROM kb_ingest_job "
    "WHERE deleted_at IS NULL "
    "  AND (status = 'queued' "
    "       OR (status = 'failed' AND attempt < max_attempts "
    "           AND (next_retry_at IS NULL OR next_retry_at <= now()))) "
    "ORDER BY seq "
    "LIMIT 1 "
    "FOR UPDATE SKIP LOCKED"
)


@dataclass
class RunReport:
    """Result of one tick, consumed by tests and by the worker log line."""

    claimed: uuid.UUID | None = None
    final_status: str | None = None
    attempts: int = 0
    failed_stage_seen: str | None = None
    notified: int = 0
    skipped_as_duplicate: bool = False
    stages: list[str] = field(default_factory=list)


def claim_one(session: Session, worker_id: str) -> KbIngestJob | None:
    """Lock and return exactly one runnable job, or ``None`` when none is due.

    The lock is taken by ``CLAIM_SQL`` itself, so the follow-up fetch must not
    ask for a second locking clause: repeating FOR UPDATE here without
    SKIP LOCKED would turn a skip into a wait and defeat the point.
    """
    row = session.execute(CLAIM_SQL).first()
    if row is None:
        return None
    job = session.get(KbIngestJob, row[0])
    if job is None:
        return None
    job.locked_by = worker_id
    job.locked_at = datetime.now(timezone.utc)
    session.flush()
    return job


def already_completed(session: Session, job: KbIngestJob) -> bool:
    """True when a different job already finished this (document, version)."""
    stmt = select(KbIngestJob.id).where(
        KbIngestJob.document_id == job.document_id,
        KbIngestJob.version_id == job.version_id,
        KbIngestJob.status == DONE,
        KbIngestJob.id != job.id,
    )
    return session.execute(stmt).first() is not None


def switch_version(session: Session, job: KbIngestJob) -> None:
    """Publish a finished version inside the caller's transaction.

    Two effects, one commit: ``document.current_version_id`` moves to the new
    version and every older chunk of the same document flips to
    ``is_active = false``. Because both happen in the worker's single
    transaction, a crash between them leaves the document on the previous
    version with its chunks still active -- never a half-switched state.

    Old chunks are deactivated, never deleted: a historical answer that cites
    ``chunk_id`` must keep resolving after the document is re-ingested.
    """
    session.execute(
        update(KbChunk)
        .where(
            KbChunk.document_id == job.document_id,
            KbChunk.version_id != job.version_id,
            KbChunk.is_active.is_(True),
        )
        .values(is_active=False)
    )
    session.execute(
        update(KbChunk)
        .where(KbChunk.version_id == job.version_id, KbChunk.deleted_at.is_(None))
        .values(is_active=True)
    )
    document = session.get(KbDocument, job.document_id)
    if document is None:
        raise LookupError(f"document {job.document_id} vanished during ingest")
    document.current_version_id = job.version_id
    session.flush()


def process_one(
    session: Session,
    job: KbIngestJob,
    *,
    parser: Parser,
    embedder: Embedder,
    notifier: Notifier,
    config: Config,
) -> RunReport:
    """Drive one claimed job from its committed status toward done."""
    report = RunReport(claimed=job.id)
    version = session.get(KbDocumentVersion, job.version_id)
    if version is None:
        raise LookupError(f"version {job.version_id} vanished during ingest")

    if already_completed(session, job):
        transition(session, job, DONE, stage=job.stage, actor=config.worker_id)
        report.final_status = DONE
        report.skipped_as_duplicate = True
        report.attempts = job.attempt
        return report

    # Attempt number for this run. Tracked in Python because a failing stage
    # rolls the row back to its committed state; the number is re-applied to the
    # reloaded row before the failure transition so the budget still advances.
    attempt = job.attempt
    if job.status == FAILED:
        attempt += 1
        transition(session, job, QUEUED, stage=QUEUED, actor=config.worker_id)
    if attempt == 0:
        attempt = 1
    job.attempt = attempt
    job.started_at = job.started_at or datetime.now(timezone.utc)

    raw_text: str | None = None
    chunks = []
    current_stage = job.status
    try:
        for stage in PIPELINE:
            current_stage = stage
            transition(session, job, stage, actor=config.worker_id)
            session.flush()
            report.stages.append(stage)
            if stage == "parsing":
                raw_text = parser.parse(version.source_uri)
            elif stage == "chunking":
                chunks = split_text(raw_text or "", config.chunk_size_chars)
                if not chunks:
                    raise ValueError("parser returned no chunkable text")
            elif stage == "indexing":
                # Unpublished chunks of this version are scratch data: a retried
                # attempt must rewrite them, never append a second set.
                session.execute(
                    delete(KbChunk).where(KbChunk.version_id == job.version_id)
                )
                for chunk in chunks:
                    session.add(
                        KbChunk(
                            org_id=job.org_id,
                            site_id=job.site_id,
                            document_id=job.document_id,
                            version_id=job.version_id,
                            ordinal=chunk.ordinal,
                            text=chunk.text,
                            is_active=False,
                        )
                    )
                session.flush()
            elif stage == "embedding":
                rows = list(
                    session.execute(
                        select(KbChunk)
                        .where(KbChunk.version_id == job.version_id)
                        .order_by(KbChunk.ordinal)
                    ).scalars()
                )
                vectors = embedder.embed([c.text for c in rows])
                if len(vectors) != len(rows):
                    raise ValueError("embedder returned a mismatched vector count")
                for row_chunk, vector in zip(rows, vectors):
                    row_chunk.embedding = vector
                session.flush()
        switch_version(session, job)
        transition(session, job, DONE, actor=config.worker_id)
        report.stages.append(DONE)
    except Exception as exc:  # noqa: BLE001 - any stage failure fails the job
        session.rollback()
        # The rollback released this worker's row lock, so the retry record is
        # re-fetched with SKIP LOCKED too: if a peer already took the row over,
        # this worker stays out of the way instead of blocking on it or writing
        # a second history for the same attempt.
        reloaded = (
            session.execute(
                select(KbIngestJob)
                .where(KbIngestJob.id == report.claimed)
                .with_for_update(skip_locked=True)
            )
            .scalars()
            .first()
        )
        if reloaded is None:
            report.final_status = "claimed_by_peer"
            return report
        if reloaded.status == FAILED:
            # The rollback restored the row to the status of the previous attempt.
            # Re-apply this attempt's re-queue first, otherwise failed -> failed
            # would be rejected by the transition table.
            transition(session, reloaded, QUEUED, stage=QUEUED, actor=config.worker_id)
        reloaded.attempt = attempt
        exhausted = attempt >= reloaded.max_attempts
        delay = None if exhausted else delay_for(config, attempt - 1)
        transition(
            session,
            reloaded,
            FAILED,
            stage=current_stage,
            error=f"{type(exc).__name__}: {exc}",
            actor=config.worker_id,
            retry_delay_seconds=delay,
        )
        notifier.notify_uploader(
            str(reloaded.id),
            str(reloaded.document_id),
            reloaded.attempt,
            current_stage,
            f"{type(exc).__name__}: {exc}",
        )
        report.notified += 1
        report.failed_stage_seen = current_stage
        log.warning(
            "job %s failed at stage=%s attempt=%s retry_after_seconds=%s",
            reloaded.id,
            current_stage,
            reloaded.attempt,
            delay,
        )
        job = reloaded
    report.final_status = job.status
    report.attempts = job.attempt
    return report


def delay_for(config: Config, retry_index: int) -> int:
    """Backoff seconds for the n-th retry (0-based), from the injected config."""
    delays: Sequence[int] = config.retry_delays
    if not delays:
        return 0
    if retry_index < len(delays):
        return delays[retry_index]
    return delays[-1]


def run_once(
    session: Session,
    *,
    parser: Parser,
    embedder: Embedder,
    notifier: Notifier,
    config: Config,
) -> RunReport:
    """One scheduler tick: claim at most one job, process it, commit once."""
    job = claim_one(session, config.worker_id)
    if job is None:
        session.commit()
        return RunReport()
    report = process_one(
        session, job, parser=parser, embedder=embedder, notifier=notifier, config=config
    )
    session.commit()
    return report


def due_jobs(session: Session) -> list[tuple[uuid.UUID, str, int]]:
    """Diagnostics: jobs that are runnable right now, oldest first."""
    stmt = (
        select(KbIngestJob.id, KbIngestJob.status, KbIngestJob.attempt)
        .where(
            KbIngestJob.deleted_at.is_(None),
            or_(
                KbIngestJob.status == QUEUED,
                and_(
                    KbIngestJob.status == FAILED,
                    KbIngestJob.attempt < KbIngestJob.max_attempts,
                    or_(
                        KbIngestJob.next_retry_at.is_(None),
                        KbIngestJob.next_retry_at <= datetime.now(timezone.utc),
                    ),
                ),
            ),
        )
        .order_by(KbIngestJob.seq)
    )
    return [(r[0], r[1], r[2]) for r in session.execute(stmt)]
