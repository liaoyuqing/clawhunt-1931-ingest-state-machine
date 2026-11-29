"""SQLAlchemy 2 models for the ingest pipeline.

Every business table follows the platform convention: UUID primary key, org_id,
site_id, created_at / created_by / updated_at and a soft-delete deleted_at.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pgvector.sqlalchemy import Vector
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Sequence,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

EMBEDDING_DIM = 8


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_by: Mapped[str] = mapped_column(String(64), nullable=False, default="system")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class KbDocument(TimestampMixin, Base):
    """A logical knowledge base document; its live version pointer moves on ingest."""

    __tablename__ = "kb_document"

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    site_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    # Nullable: a document exists before its first version finishes embedding.
    current_version_id: Mapped[uuid.UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_document_version.id", name="fk_kb_document_current_version"),
        nullable=True,
    )
    uploader_id: Mapped[str] = mapped_column(String(64), nullable=False, default="uploader-1")

    versions: Mapped[list["KbDocumentVersion"]] = relationship(
        back_populates="document",
        foreign_keys="KbDocumentVersion.document_id",
        cascade="all, delete-orphan",
    )

    __table_args__ = (Index("ix_kb_document_org_site", "org_id", "site_id"),)


class KbDocumentVersion(TimestampMixin, Base):
    """One uploaded revision of a document. Chunks always belong to a version."""

    __tablename__ = "kb_document_version"

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    site_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    document_id: Mapped[uuid.UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_document.id", name="fk_kb_document_version_document"),
        nullable=False,
    )
    version_no: Mapped[int] = mapped_column(Integer, nullable=False)
    source_uri: Mapped[str] = mapped_column(String(512), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)

    document: Mapped[KbDocument] = relationship(
        back_populates="versions", foreign_keys=[document_id]
    )
    chunks: Mapped[list["KbChunk"]] = relationship(
        back_populates="version", cascade="all, delete-orphan"
    )

    __table_args__ = (
        UniqueConstraint("document_id", "version_no", name="uq_kb_version_document_version_no"),
    )


class KbChunk(TimestampMixin, Base):
    """A retrievable slice of text. Old versions keep their rows, only is_active flips."""

    __tablename__ = "kb_chunk"

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    site_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    document_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    version_id: Mapped[uuid.UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_document_version.id", name="fk_kb_chunk_version"),
        nullable=False,
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    embedding: Mapped[list[float] | None] = mapped_column(Vector(EMBEDDING_DIM), nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    version: Mapped[KbDocumentVersion] = relationship(back_populates="chunks")

    __table_args__ = (
        Index("ix_kb_chunk_version_ordinal", "version_id", "ordinal"),
        Index("ix_kb_chunk_active", "document_id", "is_active"),
    )


class KbIngestJob(TimestampMixin, Base):
    """The job state machine row. status/stage are only ever written by state.transition()."""

    __tablename__ = "kb_ingest_job"

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Insertion order. created_at is the transaction timestamp, so several jobs
    # enqueued in one transaction share it; the queue order must not depend on
    # that tie or on random UUIDs, hence a dedicated monotonic column.
    seq: Mapped[int] = mapped_column(
        BigInteger, Sequence("kb_ingest_job_seq"), nullable=False, unique=True
    )
    org_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    site_id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    document_id: Mapped[uuid.UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_document.id", name="fk_kb_ingest_job_document"),
        nullable=False,
    )
    version_id: Mapped[uuid.UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_document_version.id", name="fk_kb_ingest_job_version"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="queued")
    stage: Mapped[str] = mapped_column(String(16), nullable=False, default="queued")
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=4)
    failed_stage: Mapped[str | None] = mapped_column(String(16), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    next_retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    locked_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    locked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    events: Mapped[list["KbIngestJobEvent"]] = relationship(
        back_populates="job", order_by="KbIngestJobEvent.seq", cascade="all, delete-orphan"
    )

    __table_args__ = (
        # One in-flight job per (document, version). A finished job does not block a
        # later re-ingest of the same version, which short-circuits as idempotent.
        Index(
            "uq_kb_ingest_job_active_version",
            "document_id",
            "version_id",
            unique=True,
            postgresql_where=text("status <> 'done' AND deleted_at IS NULL"),
        ),
        Index("ix_kb_ingest_job_claim", "status", "next_retry_at"),
    )


class KbIngestJobEvent(Base):
    """Append-only transition log. This is the machine-readable state history."""

    __tablename__ = "kb_ingest_job_event"

    id: Mapped[uuid.UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    # Monotonic per-database sequence. Timestamps are not enough to order the log:
    # two fast transitions can share a microsecond, and sorting those by status
    # name would silently reorder the history the acceptance tests assert on.
    seq: Mapped[int] = mapped_column(
        BigInteger, Sequence("kb_ingest_job_event_seq"), nullable=False, unique=True
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("kb_ingest_job.id", name="fk_kb_job_event_job"),
        nullable=False,
    )
    from_status: Mapped[str | None] = mapped_column(String(16), nullable=True)
    to_status: Mapped[str] = mapped_column(String(16), nullable=False)
    attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    stage: Mapped[str | None] = mapped_column(String(16), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    actor: Mapped[str] = mapped_column(String(64), nullable=False, default="system")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    job: Mapped[KbIngestJob] = relationship(back_populates="events")

    __table_args__ = (Index("ix_kb_job_event_job_seq", "job_id", "seq"),)


__all__ = [
    "Base",
    "EMBEDDING_DIM",
    "KbChunk",
    "KbDocument",
    "KbDocumentVersion",
    "KbIngestJob",
    "KbIngestJobEvent",
    "Any",
]
