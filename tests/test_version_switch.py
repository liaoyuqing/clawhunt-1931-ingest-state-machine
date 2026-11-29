"""AC3 -- a new version retires the old chunks without deleting them.

Two families of assertions live here:

* after v2 lands, every v1 chunk has ``is_active = false`` and the document
  points at v2; the v1 rows are still selectable by their own ids, which is what
  a historical answer needs in order to keep citing them;
* the pointer move and the deactivation are one transaction, proven by a forced
  failure between them: then neither effect is visible.
"""

from __future__ import annotations

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.config import Config
from app.models import KbChunk, KbDocument, KbIngestJob
from app.state import DONE
from app.stubs import FakeEmbedder, FakeNotifier, FakeParser
from app.worker import run_once, switch_version
from tests.conftest import make_document, make_job, make_version

V1_TEXT = "\n\n".join(f"v1 段落 {i}" for i in range(5))
V2_TEXT = "\n\n".join(f"v2 段落 {i}" for i in range(3))


def _cfg() -> Config:
    """12-character window: one fixture paragraph per chunk, so counts are exact."""
    return Config(
        dsn="postgresql+psycopg://kb@example/db",
        retry_delays=(0, 0, 0),
        chunk_size_chars=12,
    )


def _ingest(session: Session, cfg, document, version) -> None:
    parser = FakeParser(
        pages={"fixtures/v1.txt": V1_TEXT, "fixtures/v2.txt": V2_TEXT},
        default_text=V1_TEXT,
    )
    run_once(
        session,
        parser=parser,
        embedder=FakeEmbedder(dim=8),
        notifier=FakeNotifier(),
        config=cfg,
    )


def test_new_version_deactivates_old_chunks_but_keeps_them(session, org_id, site_id) -> None:
    cfg = _cfg()
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    make_job(session, document, v1)
    session.commit()
    _ingest(session, cfg, document, v1)

    session.expire_all()
    v1_chunks = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
    )
    assert len(v1_chunks) == 5
    assert all(c.is_active for c in v1_chunks)
    v1_ids = [c.id for c in v1_chunks]

    v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
    make_job(session, document, v2)
    session.commit()
    _ingest(session, cfg, document, v2)

    session.expire_all()
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None
    assert stored_doc.current_version_id == v2.id

    old = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
    )
    assert len(old) == 5, "old chunks must be retained, not deleted"
    assert all(c.is_active is False for c in old)

    for chunk_id in v1_ids:
        still_there = session.get(KbChunk, chunk_id)
        assert still_there is not None
        assert still_there.is_active is False
        assert still_there.version_id == v1.id


def test_only_the_new_version_chunks_are_active(session, org_id, site_id) -> None:
    cfg = _cfg()
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    make_job(session, document, v1)
    session.commit()
    _ingest(session, cfg, document, v1)
    v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
    make_job(session, document, v2)
    session.commit()
    _ingest(session, cfg, document, v2)

    session.expire_all()
    active = list(
        session.execute(
            select(KbChunk).where(
                KbChunk.document_id == document.id, KbChunk.is_active.is_(True)
            )
        ).scalars()
    )
    assert {c.version_id for c in active} == {v2.id}
    assert len(active) == 3


def test_total_chunk_rows_grow_monotonically(session, org_id, site_id) -> None:
    cfg = _cfg()
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    make_job(session, document, v1)
    session.commit()
    _ingest(session, cfg, document, v1)
    before = session.execute(select(func.count()).select_from(KbChunk)).scalar_one()
    v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
    make_job(session, document, v2)
    session.commit()
    _ingest(session, cfg, document, v2)
    after = session.execute(select(func.count()).select_from(KbChunk)).scalar_one()
    assert before == 5
    assert after == 8


def test_switch_version_rolls_back_as_one_unit(session, org_id, site_id) -> None:
    cfg = _cfg()
    """Forced failure after the pointer move: neither effect may persist."""
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    make_job(session, document, v1)
    session.commit()
    _ingest(session, cfg, document, v1)
    session.expire_all()

    v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
    job = make_job(session, document, v2)
    session.add(
        KbChunk(
            org_id=org_id,
            site_id=site_id,
            document_id=document.id,
            version_id=v2.id,
            ordinal=0,
            text="v2 段落 0",
            is_active=False,
        )
    )
    session.commit()

    original_get = session.get

    def failing_get(entity, ident, **kwargs):
        if entity is KbDocument:
            raise RuntimeError("simulated crash after chunk deactivation")
        return original_get(entity, ident, **kwargs)

    session.get = failing_get  # type: ignore[method-assign]
    try:
        with pytest.raises(RuntimeError):
            switch_version(session, job)
    finally:
        session.get = original_get  # type: ignore[method-assign]
    session.rollback()

    session.expire_all()
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None
    assert stored_doc.current_version_id == v1.id, "pointer must not move"
    v1_rows = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
    )
    assert all(c.is_active for c in v1_rows), "old chunks must stay active"
    v2_rows = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == v2.id)).scalars()
    )
    assert all(c.is_active is False for c in v2_rows)


def test_switch_version_is_idempotent_when_repeated(session, org_id, site_id) -> None:
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    job = make_job(session, document, v1)
    session.add(
        KbChunk(
            org_id=org_id,
            site_id=site_id,
            document_id=document.id,
            version_id=v1.id,
            ordinal=0,
            text="alpha",
            is_active=False,
        )
    )
    session.commit()

    switch_version(session, job)
    switch_version(session, job)
    session.commit()

    session.expire_all()
    rows = list(
        session.execute(select(KbChunk).where(KbChunk.version_id == v1.id)).scalars()
    )
    assert len(rows) == 1
    assert rows[0].is_active is True
    stored_doc = session.get(KbDocument, document.id)
    assert stored_doc is not None and stored_doc.current_version_id == v1.id


def test_second_version_job_lands_in_done_and_updates_the_pointer(session, org_id, site_id) -> None:
    cfg = _cfg()
    document = make_document(session, org_id, site_id)
    v1 = make_version(session, document, 1, source_uri="fixtures/v1.txt")
    make_job(session, document, v1)
    session.commit()
    _ingest(session, cfg, document, v1)
    v2 = make_version(session, document, 2, source_uri="fixtures/v2.txt")
    job2 = make_job(session, document, v2)
    session.commit()
    _ingest(session, cfg, document, v2)

    session.expire_all()
    stored = session.get(KbIngestJob, job2.id)
    assert stored is not None and stored.status == DONE