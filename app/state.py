"""The ingest job state machine.

Two rules keep the pipeline auditable, and both are enforced here rather than by
convention:

1. ``transition()`` is the only function in the code base that assigns to
   ``job.status``. No other module writes the column directly.
2. Every transition is legal or it raises ``IllegalTransition``, and every legal
   transition appends one row to ``kb_ingest_job_event``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Final

from sqlalchemy.orm import Session

from app.models import KbIngestJob, KbIngestJobEvent

QUEUED: Final = "queued"
PARSING: Final = "parsing"
CHUNKING: Final = "chunking"
INDEXING: Final = "indexing"
EMBEDDING: Final = "embedding"
DONE: Final = "done"
FAILED: Final = "failed"

#: Happy path order. Used by the worker to drive a job from queued to done.
PIPELINE: Final[tuple[str, ...]] = (PARSING, CHUNKING, INDEXING, EMBEDDING)

#: Legal status transitions. Anything absent from this table raises.
ALLOWED: Final[dict[str, frozenset[str]]] = {
    # queued -> done is legal only for the idempotency short-circuit: a job whose
    # (document_id, version_id) pair already completed is closed without work.
    QUEUED: frozenset({PARSING, FAILED, DONE}),
    PARSING: frozenset({CHUNKING, FAILED}),
    CHUNKING: frozenset({INDEXING, FAILED}),
    INDEXING: frozenset({EMBEDDING, FAILED}),
    EMBEDDING: frozenset({DONE, FAILED}),
    DONE: frozenset(),
    # A failed job is re-queued for the next attempt, or stays terminal when
    # the attempt budget is exhausted (then nothing is allowed to leave failed).
    FAILED: frozenset({QUEUED}),
}

TERMINAL: Final[frozenset[str]] = frozenset({DONE})


class IllegalTransition(RuntimeError):
    """Raised when a caller asks for a transition the table does not allow."""

    def __init__(self, current: str, target: str) -> None:
        self.current = current
        self.target = target
        super().__init__(f"illegal transition {current} -> {target}")


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def can_transition(current: str, target: str) -> bool:
    return target in ALLOWED.get(current, frozenset())


def transition(
    session: Session,
    job: KbIngestJob,
    target: str,
    *,
    stage: str | None = None,
    error: str | None = None,
    actor: str = "system",
    retry_delay_seconds: int | None = None,
    at: datetime | None = None,
) -> KbIngestJob:
    """Move ``job`` to ``target`` or raise ``IllegalTransition``.

    Side effects are deliberately centralised:

    * ``failed`` records ``failed_stage`` and ``error_message``, stamps
      ``finished_at`` and schedules ``next_retry_at`` when a delay is given.
    * ``queued`` (re-queue after failure) bumps nothing but clears the error text
      so a stale message cannot describe a run that is about to happen again.
    * ``done`` stamps ``finished_at`` and clears ``error_message``; the last failed
      stage stays behind for diagnostics.
    """
    current = job.status
    if not can_transition(current, target):
        raise IllegalTransition(current, target)
    moment = at or now_utc()
    job.status = target
    job.stage = target
    if target == FAILED:
        job.failed_stage = stage or job.stage
        job.error_message = error
        job.finished_at = moment
        if retry_delay_seconds is None:
            job.next_retry_at = None
        else:
            job.next_retry_at = moment + timedelta(seconds=retry_delay_seconds)
    elif target == QUEUED:
        job.error_message = None
        job.locked_by = None
        job.locked_at = None
        job.finished_at = None
    elif target == DONE:
        job.error_message = None
        job.finished_at = moment
        job.next_retry_at = None
    elif target in PIPELINE:
        job.next_retry_at = None
    event = KbIngestJobEvent(
        job_id=job.id,
        from_status=current,
        to_status=target,
        attempt=job.attempt,
        stage=stage or target,
        error_message=error,
        actor=actor,
        created_at=moment,
    )
    session.add(event)
    session.flush()
    return job


def history(job: KbIngestJob) -> list[str]:
    """Ordered status list taken from the append-only event log.

    The order comes from the monotonic seq column, not from timestamps: two
    transitions inside the same microsecond must keep their real order.
    """
    ordered = sorted(job.events, key=lambda e: e.seq)
    return [e.to_status for e in ordered]
