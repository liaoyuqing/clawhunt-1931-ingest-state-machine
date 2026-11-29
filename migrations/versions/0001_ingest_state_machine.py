"""Ingest state machine tables: document, version, chunk, job, job event.

Revision ID: 0001_ingest
Revises:
Create Date: 2026-11-29
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

revision = "0001_ingest"
down_revision = None
branch_labels = None
depends_on = None

EMBEDDING_DIM = 8


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.create_table(
        "kb_document",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("title", sa.String(255), nullable=False),
        sa.Column("current_version_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("uploader_id", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("created_by", sa.String(64), nullable=False, server_default="system"),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_kb_document_org_site", "kb_document", ["org_id", "site_id"])

    op.create_table(
        "kb_document_version",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("document_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version_no", sa.Integer(), nullable=False),
        sa.Column("source_uri", sa.String(512), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("created_by", sa.String(64), nullable=False, server_default="system"),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["document_id"], ["kb_document.id"], name="fk_kb_document_version_document"),
        sa.UniqueConstraint("document_id", "version_no", name="uq_kb_version_document_version_no"),
    )

    op.create_foreign_key(
        "fk_kb_document_current_version",
        "kb_document",
        "kb_document_version",
        ["current_version_id"],
        ["id"],
    )

    op.create_table(
        "kb_chunk",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("document_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column("embedding", Vector(EMBEDDING_DIM), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("created_by", sa.String(64), nullable=False, server_default="system"),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["version_id"], ["kb_document_version.id"], name="fk_kb_chunk_version"),
    )
    op.create_index("ix_kb_chunk_version_ordinal", "kb_chunk", ["version_id", "ordinal"])
    op.create_index("ix_kb_chunk_active", "kb_chunk", ["document_id", "is_active"])

    op.execute("CREATE SEQUENCE IF NOT EXISTS kb_ingest_job_seq START WITH 1")
    op.create_table(
        "kb_ingest_job",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "seq",
            sa.BigInteger(),
            sa.Sequence("kb_ingest_job_seq"),
            nullable=False,
            unique=True,
        ),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("site_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("document_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("version_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("status", sa.String(16), nullable=False, server_default="queued"),
        sa.Column("stage", sa.String(16), nullable=False, server_default="queued"),
        sa.Column("attempt", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="4"),
        sa.Column("failed_stage", sa.String(16), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("locked_by", sa.String(64), nullable=True),
        sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("created_by", sa.String(64), nullable=False, server_default="system"),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["document_id"], ["kb_document.id"], name="fk_kb_ingest_job_document"),
        sa.ForeignKeyConstraint(["version_id"], ["kb_document_version.id"], name="fk_kb_ingest_job_version"),
    )
    op.create_index(
        "uq_kb_ingest_job_active_version",
        "kb_ingest_job",
        ["document_id", "version_id"],
        unique=True,
        postgresql_where=sa.text("status <> 'done' AND deleted_at IS NULL"),
    )
    op.create_index("ix_kb_ingest_job_claim", "kb_ingest_job", ["status", "next_retry_at"])
    op.create_index("ix_kb_ingest_job_seq", "kb_ingest_job", ["seq"])

    op.execute("CREATE SEQUENCE IF NOT EXISTS kb_ingest_job_event_seq START WITH 1")
    op.create_table(
        "kb_ingest_job_event",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "seq",
            sa.BigInteger(),
            sa.Sequence("kb_ingest_job_event_seq"),
            nullable=False,
            unique=True,
        ),
        sa.Column("job_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("from_status", sa.String(16), nullable=True),
        sa.Column("to_status", sa.String(16), nullable=False),
        sa.Column("attempt", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("stage", sa.String(16), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("actor", sa.String(64), nullable=False, server_default="system"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["job_id"], ["kb_ingest_job.id"], name="fk_kb_job_event_job"),
    )
    op.create_index("ix_kb_job_event_job_seq", "kb_ingest_job_event", ["job_id", "seq"])


def downgrade() -> None:
    op.drop_table("kb_ingest_job_event")
    op.execute("DROP SEQUENCE IF EXISTS kb_ingest_job_event_seq")
    op.drop_index("ix_kb_ingest_job_seq", table_name="kb_ingest_job")
    op.drop_index("ix_kb_ingest_job_claim", table_name="kb_ingest_job")
    op.execute("DROP SEQUENCE IF EXISTS kb_ingest_job_seq")
    op.drop_index("uq_kb_ingest_job_active_version", table_name="kb_ingest_job")
    op.drop_table("kb_ingest_job")
    op.drop_table("kb_chunk")
    op.drop_constraint("fk_kb_document_current_version", "kb_document", type_="foreignkey")
    op.drop_table("kb_document_version")
    op.drop_table("kb_document")
