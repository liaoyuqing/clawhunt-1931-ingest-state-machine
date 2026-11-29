"""Engine and session helpers. The DSN arrives from the environment only."""

from __future__ import annotations

import os
from collections.abc import Iterator

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker


def make_engine(dsn: str | None = None, **kwargs: object) -> Engine:
    """Create an engine for ``dsn`` or for the ``KB_DSN`` environment value."""
    url = dsn or os.environ.get("KB_DSN")
    if not url:
        raise RuntimeError("KB_DSN is not set")
    return create_engine(url, pool_pre_ping=True, future=True, **kwargs)  # type: ignore[arg-type]


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


_default_factory: sessionmaker[Session] | None = None


def get_session() -> Iterator[Session]:
    """FastAPI dependency: one session per request, rolled back on error."""
    global _default_factory
    if _default_factory is None:
        _default_factory = make_session_factory(make_engine())
    session = _default_factory()
    try:
        yield session
    finally:
        session.close()
