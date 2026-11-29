"""State machine table, transition side effects and the append-only log."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.orm import Session

from app.state import (
    ALLOWED,
    CHUNKING,
    DONE,
    EMBEDDING,
    FAILED,
    INDEXING,
    PIPELINE,
    PARSING,
    QUEUED,
    IllegalTransition,
    can_transition,
    transition,
)
from tests.conftest import make_document, make_job, make_version


def _job(session: Session, org_id, site_id):
    document = make_document(session, org_id, site_id)
    version = make_version(session, document, 1)
    return make_job(session, document, version)


def test_pipeline_order_matches_requirement() -> None:
    assert PIPELINE == (PARSING, CHUNKING, INDEXING, EMBEDDING)


def test_allowed_table_is_forward_only() -> None:
    assert can_transition(QUEUED, PARSING)
    assert can_transition(PARSING, CHUNKING)
    assert can_transition(CHUNKING, INDEXING)
    assert can_transition(INDEXING, EMBEDDING)
    assert can_transition(EMBEDDING, DONE)
    assert not can_transition(QUEUED, CHUNKING)
    assert not can_transition(DONE, FAILED)
    assert not can_transition(DONE, QUEUED)


def test_every_pipeline_stage_can_fail() -> None:
    for stage in PIPELINE:
        assert can_transition(stage, FAILED)


def test_illegal_transition_raises_and_leaves_row_untouched(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    with pytest.raises(IllegalTransition) as err:
        transition(session, job, EMBEDDING)
    assert "queued -> embedding" in str(err.value)
    assert job.status == QUEUED
    assert job.events == []


def test_happy_path_records_one_event_per_stage(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    for stage in PIPELINE:
        transition(session, job, stage, actor="worker-test")
    transition(session, job, DONE, actor="worker-test")
    assert [e.to_status for e in job.events] == [PARSING, CHUNKING, INDEXING, EMBEDDING, DONE]
    assert [e.from_status for e in job.events][0] == QUEUED
    assert job.status == DONE
    assert job.finished_at is not None


def test_failure_records_stage_and_message(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    transition(session, job, PARSING)
    transition(session, job, FAILED, stage=PARSING, error="ParseError: broken pdf", retry_delay_seconds=60)
    assert job.status == FAILED
    assert job.failed_stage == PARSING
    assert job.error_message == "ParseError: broken pdf"
    assert job.next_retry_at is not None


def test_retry_delay_is_applied_to_next_retry_at(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    moment = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
    transition(session, job, PARSING, at=moment)
    transition(session, job, FAILED, stage=PARSING, error="boom", retry_delay_seconds=300, at=moment)
    assert job.next_retry_at == moment + timedelta(seconds=300)


def test_failure_without_delay_leaves_next_retry_empty(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    transition(session, job, PARSING)
    transition(session, job, FAILED, stage=PARSING, error="terminal")
    assert job.next_retry_at is None


def test_requeue_clears_previous_error(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    transition(session, job, PARSING)
    transition(session, job, FAILED, stage=PARSING, error="boom", retry_delay_seconds=0)
    transition(session, job, QUEUED)
    assert job.status == QUEUED
    assert job.error_message is None
    assert job.locked_by is None


def test_done_clears_error_but_keeps_failed_stage(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    transition(session, job, PARSING)
    transition(session, job, FAILED, stage=PARSING, error="boom", retry_delay_seconds=0)
    transition(session, job, QUEUED)
    for stage in PIPELINE:
        transition(session, job, stage)
    transition(session, job, DONE)
    assert job.status == DONE
    assert job.error_message is None
    assert job.failed_stage == PARSING


def test_queued_to_done_is_reserved_for_the_idempotent_short_circuit(session, org_id, site_id) -> None:
    job = _job(session, org_id, site_id)
    transition(session, job, DONE, stage=QUEUED, actor="worker-test")
    assert job.status == DONE
    assert [e.to_status for e in job.events] == [DONE]


def test_terminal_states_are_closed() -> None:
    assert ALLOWED[DONE] == frozenset()
    assert ALLOWED[FAILED] == frozenset({QUEUED})
