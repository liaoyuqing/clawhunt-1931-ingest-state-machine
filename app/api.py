"""FastAPI app exposing ingest progress.

Two endpoints, both read-only:

* ``GET /api/kb/jobs/{job_id}``                -- one job with its state history
* ``GET /api/kb/documents/{document_id}/jobs`` -- paginated jobs of a document

Unknown ids answer 404, soft-deleted documents are treated as absent, and the
list endpoint is newest-first so a client can poll the head of the list.
"""

from __future__ import annotations

import uuid

from fastapi import Depends, FastAPI, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from app.db import get_session, make_engine, make_session_factory
from app.models import KbDocument, KbIngestJob
from app.schemas import JobDetailOut, JobListOut, JobOut

app = FastAPI(title="KB ingest progress", version="1.0.0")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/kb/jobs/{job_id}", response_model=JobDetailOut)
def get_job(job_id: uuid.UUID, session: Session = Depends(get_session)) -> KbIngestJob:
    """One ingest job: status, stage, attempt, failure detail, timestamps, history."""
    stmt = (
        select(KbIngestJob)
        .where(KbIngestJob.id == job_id, KbIngestJob.deleted_at.is_(None))
        .options(selectinload(KbIngestJob.events))
    )
    job = session.execute(stmt).scalar_one_or_none()
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


@app.get("/api/kb/documents/{document_id}/jobs", response_model=JobListOut)
def list_document_jobs(
    document_id: uuid.UUID,
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    session: Session = Depends(get_session),
) -> JobListOut:
    """Ingest jobs of one document, newest first, with paging metadata."""
    document = session.execute(
        select(KbDocument.id).where(
            KbDocument.id == document_id, KbDocument.deleted_at.is_(None)
        )
    ).scalar_one_or_none()
    if document is None:
        raise HTTPException(status_code=404, detail="document not found")
    base = select(KbIngestJob).where(
        KbIngestJob.document_id == document_id,
        KbIngestJob.deleted_at.is_(None),
    )
    total = session.execute(
        select(func.count()).select_from(base.subquery())
    ).scalar_one()
    rows = session.execute(
        base.order_by(KbIngestJob.created_at.desc(), KbIngestJob.id.desc())
        .limit(limit)
        .offset(offset)
    ).scalars()
    return JobListOut(
        items=[JobOut.model_validate(row) for row in rows],
        total=int(total),
        limit=limit,
        offset=offset,
    )
