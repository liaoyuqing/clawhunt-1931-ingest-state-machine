"""Test fixtures against a real PostgreSQL 16 instance.

The suite never touches SQLite: SKIP LOCKED, partial unique indexes and the
pgvector column type only exist in PostgreSQL. Point ``KB_TEST_DSN`` at a
throwaway database and the session fixture creates the schema by running the
real Alembic migration, so the migration itself is covered by every run.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config as AlembicConfig
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.config import Config
from app.models import KbDocument, KbDocumentVersion, KbIngestJob
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dsn() -> str:
    dsn = os.environ.get("KB_TEST_DSN", "").strip()
    if not dsn:
        raise RuntimeError(
            "KB_TEST_DSN is not set; point it at a throwaway PostgreSQL 16 database"
        )
    return dsn


@pytest.fixture(scope="session")
def engine() -> Iterator[Engine]:
    eng = create_engine(test_dsn(), pool_pre_ping=True, future=True)
    with eng.connect() as conn:
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        conn.commit()
    cfg = AlembicConfig(str(REPO_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))
    os.environ["KB_DSN"] = test_dsn()
    command.upgrade(cfg, "head")
    yield eng
    eng.dispose()


@pytest.fixture(scope="session")
def factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


@pytest.fixture()
def session(factory: sessionmaker[Session]) -> Iterator[Session]:
    with factory() as s:
        s.execute(text(
            "TRUNCATE TABLE kb_ingest_job_event, kb_ingest_job, kb_chunk, "
            "kb_document_version, kb_document CASCADE"
        ))
        s.commit()
        yield s
        s.rollback()


@pytest.fixture()
def cfg() -> Config:
    """Retry delays injected as 0 so the retry test needs no wall-clock wait."""
    return Config(dsn=test_dsn(), retry_delays=(0, 0, 0), chunk_size_chars=200)


@pytest.fixture()
def org_id() -> uuid.UUID:
    return uuid.UUID("11111111-1111-4111-8111-111111111111")


@pytest.fixture()
def site_id() -> uuid.UUID:
    return uuid.UUID("22222222-2222-4222-8222-222222222222")


def make_document(
    session: Session,
    org_id: uuid.UUID,
    site_id: uuid.UUID,
    title: str = "虚构文档 A",
) -> KbDocument:
    document = KbDocument(
        org_id=org_id,
        site_id=site_id,
        title=title,
        uploader_id="uploader-fixture-1",
        created_by="uploader-fixture-1",
    )
    session.add(document)
    session.flush()
    return document


def make_version(
    session: Session,
    document: KbDocument,
    version_no: int,
    source_uri: str | None = None,
) -> KbDocumentVersion:
    version = KbDocumentVersion(
        org_id=document.org_id,
        site_id=document.site_id,
        document_id=document.id,
        version_no=version_no,
        source_uri=source_uri or f"fixtures/doc-{version_no}.txt",
        content_hash=f"hash-{version_no}",
        created_by="uploader-fixture-1",
    )
    session.add(version)
    session.flush()
    return version


def make_job(
    session: Session,
    document: KbDocument,
    version: KbDocumentVersion,
    max_attempts: int = 4,
    created_at: datetime | None = None,
) -> KbIngestJob:
    job = KbIngestJob(
        org_id=document.org_id,
        site_id=document.site_id,
        document_id=document.id,
        version_id=version.id,
        status="queued",
        stage="queued",
        attempt=0,
        max_attempts=max_attempts,
        created_by="uploader-fixture-1",
    )
    if created_at is not None:
        job.created_at = created_at
    session.add(job)
    session.flush()
    return job


@pytest.fixture()
def stubs() -> tuple[FakeParser, FakeEmbedder, FakeNotifier]:
    parser = FakeParser(
        default_text=(
            "第一段：虚构的会员空间知识库条目，用于集成测试。\n\n"
            "第二段：入库状态机需要按顺序推进每一个阶段。\n\n"
            "第三段：切片与向量都由桩实现提供，不依赖外部服务。"
        )
    )
    return parser, FakeEmbedder(dim=8), FakeNotifier()
