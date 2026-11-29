"""Response models for the two read-only progress endpoints."""

from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict


class JobEventOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    from_status: str | None
    to_status: str
    attempt: int
    stage: str | None
    error_message: str | None
    actor: str
    created_at: datetime


class JobOut(BaseModel):
    """Everything a caller needs to explain why an ingest is where it is."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    document_id: uuid.UUID
    version_id: uuid.UUID
    status: str
    stage: str
    attempt: int
    max_attempts: int
    failed_stage: str | None
    error_message: str | None
    next_retry_at: datetime | None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class JobDetailOut(JobOut):
    events: list[JobEventOut] = []


class JobListOut(BaseModel):
    items: list[JobOut]
    total: int
    limit: int
    offset: int
