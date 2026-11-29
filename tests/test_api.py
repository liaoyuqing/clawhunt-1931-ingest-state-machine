"""The two read-only progress endpoints.

``TestClient`` runs against the same PostgreSQL database as the rest of the
suite: the app dependency is overridden with the test session factory so the
request sees committed worker output, not a fixture-owned identity map.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.api import app
from app.db import get_session
from app.state import DONE, EMBEDDING, FAILED, PARSING, QUEUED, transition
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser
from app.worker import run_once
from tests.conftest import make_document, make_job, make_version


@pytest.fixture()
def client(engine: Engine) -> TestClient:
    factory = sessionmaker(bind=engine, expire_on_commit=False, future=True)

    def override() -> Session:
        session = factory()
        try:
            yield session
        finally:
            session.close()

    app.dependency_overrides[get_session] = override
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def test_healthz(client: TestClient) -> None:
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_get_job_reports_a_queued_job(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()

    response = client.get(f"/api/kb/jobs/{job.id}")

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == str(job.id)
    assert body["status"] == QUEUED
    assert body["attempt"] == 0
    assert body["max_attempts"] == 4
    assert body["failed_stage"] is None
    assert body["error_message"] is None
    assert body["events"] == []


def test_get_job_exposes_failure_details(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    transition(session, job, PARSING, actor="worker-test")
    transition(
        session,
        job,
        FAILED,
        stage=PARSING,
        error="ParseError: unsupported container format",
        retry_delay_seconds=300,
        actor="worker-test",
    )
    session.commit()

    body = client.get(f"/api/kb/jobs/{job.id}").json()

    assert body["status"] == FAILED
    assert body["failed_stage"] == PARSING
    assert body["error_message"] == "ParseError: unsupported container format"
    assert body["next_retry_at"] is not None
    assert body["finished_at"] is not None
    assert [e["to_status"] for e in body["events"]] == [PARSING, FAILED]
    assert body["events"][-1]["actor"] == "worker-test"


def test_get_job_after_a_successful_ingest(session, client, org_id, site_id, cfg) -> None:
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()
    run_once(
        session,
        parser=FakeParser(default_text="第一段。\n\n第二段。"),
        embedder=FakeEmbedder(dim=8),
        notifier=FakeNotifier(),
        config=cfg,
    )
    session.commit()

    body = client.get(f"/api/kb/jobs/{job.id}").json()

    assert body["status"] == DONE
    assert body["attempt"] == 1
    assert [e["to_status"] for e in body["events"]][-1] == DONE
    assert body["started_at"] is not None
    assert body["finished_at"] is not None


def test_get_job_unknown_id_is_404(client: TestClient) -> None:
    response = client.get(f"/api/kb/jobs/{uuid.uuid4()}")
    assert response.status_code == 404
    assert response.json()["detail"] == "job not found"


def test_get_job_rejects_a_malformed_id(client: TestClient) -> None:
    assert client.get("/api/kb/jobs/not-a-uuid").status_code == 422


def _stamped(i: int) -> datetime:
    return datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc) + timedelta(minutes=i)


def test_list_document_jobs_is_newest_first(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    jobs = [
        make_job(session, document, make_version(session, document, i), created_at=_stamped(i))
        for i in (1, 2, 3)
    ]
    session.commit()

    body = client.get(f"/api/kb/documents/{document.id}/jobs").json()

    assert body["total"] == 3
    assert body["limit"] == 20
    assert body["offset"] == 0
    assert [item["id"] for item in body["items"]] == [str(j.id) for j in reversed(jobs)]


def test_list_document_jobs_paginates(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    jobs = [
        make_job(session, document, make_version(session, document, i), created_at=_stamped(i))
        for i in (1, 2, 3, 4)
    ]
    session.commit()

    page = client.get(
        f"/api/kb/documents/{document.id}/jobs", params={"limit": 2, "offset": 0}
    ).json()
    tail = client.get(
        f"/api/kb/documents/{document.id}/jobs", params={"limit": 2, "offset": 2}
    ).json()

    assert page["total"] == 4
    assert len(page["items"]) == 2
    assert len(tail["items"]) == 2
    assert tail["offset"] == 2
    assert [i["id"] for i in page["items"]] == [str(jobs[3].id), str(jobs[2].id)]
    assert [i["id"] for i in tail["items"]] == [str(jobs[1].id), str(jobs[0].id)]


def test_list_document_jobs_empty_document(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    session.commit()
    body = client.get(f"/api/kb/documents/{document.id}/jobs").json()
    assert body == {"items": [], "total": 0, "limit": 20, "offset": 0}


def test_list_document_jobs_unknown_document_is_404(client: TestClient) -> None:
    response = client.get(f"/api/kb/documents/{uuid.uuid4()}/jobs")
    assert response.status_code == 404
    assert response.json()["detail"] == "document not found"


def test_list_rejects_out_of_range_limit(client: TestClient) -> None:
    response = client.get(
        f"/api/kb/documents/{uuid.uuid4()}/jobs", params={"limit": 500}
    )
    assert response.status_code == 422


def test_deleted_document_is_not_listed(session, client, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    make_job(session, document, make_version(session, document, 1))
    document.deleted_at = datetime.now(timezone.utc)
    session.commit()
    assert client.get(f"/api/kb/documents/{document.id}/jobs").status_code == 404


def test_job_payload_reports_the_last_failed_stage_after_recovery(session, client, org_id, site_id, cfg) -> None:
    document = make_document(session, org_id, site_id)
    job = make_job(session, document, make_version(session, document, 1))
    session.commit()
    # One embedder instance across ticks: it fails the first call, then recovers.
    embedder = FakeEmbedder(dim=8, fail_times=1)
    for _ in range(4):
        report = run_once(
            session,
            parser=FakeParser(default_text="第一段。\n\n第二段。"),
            embedder=embedder,
            notifier=FakeNotifier(),
            config=cfg,
        )
        if report.claimed is None:
            break
    session.commit()

    body = client.get(f"/api/kb/jobs/{job.id}").json()
    assert body["status"] == DONE
    assert body["failed_stage"] == EMBEDDING
    assert body["attempt"] == 2