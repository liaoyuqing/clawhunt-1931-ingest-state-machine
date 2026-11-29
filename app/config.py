"""Runtime configuration. Every value comes from the environment, never from code."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Mapping

DEFAULT_RETRY_DELAYS: tuple[int, ...] = (60, 300, 900)


class ConfigError(RuntimeError):
    """Raised when an environment value cannot be used."""


def parse_retry_delays(raw: str | None) -> tuple[int, ...]:
    """Parse RETRY_DELAYS_SECONDS such as "1,5,15" into a tuple of seconds."""
    if raw is None or raw.strip() == "":
        return DEFAULT_RETRY_DELAYS
    parts = [p.strip() for p in raw.split(",") if p.strip() != ""]
    if not parts:
        raise ConfigError("RETRY_DELAYS_SECONDS is empty")
    delays: list[int] = []
    for part in parts:
        if not re.fullmatch(r"[0-9]+", part):
            raise ConfigError(f"RETRY_DELAYS_SECONDS entry is not an integer: {part!r}")
        delays.append(int(part))
    return tuple(delays)


def mask_dsn(dsn: str) -> str:
    """Hide the password part of a DSN before it reaches a log line."""
    return re.sub(r"//([^:/@]+):([^@]*)@", r"//\1:***@", dsn)


@dataclass(frozen=True)
class Config:
    dsn: str
    retry_delays: tuple[int, ...] = DEFAULT_RETRY_DELAYS
    chunk_size_chars: int = 600
    poll_interval_seconds: float = 5.0
    worker_id: str = "worker-local-1"

    @property
    def max_attempts(self) -> int:
        """First attempt plus one attempt per configured retry delay."""
        return len(self.retry_delays) + 1

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Config":
        source = os.environ if env is None else env
        dsn = source.get("KB_DSN", "").strip()
        if dsn == "":
            raise ConfigError("KB_DSN is not set")
        if not dsn.startswith("postgresql"):
            raise ConfigError("KB_DSN must be a PostgreSQL DSN")
        chunk = source.get("KB_CHUNK_SIZE_CHARS", "600").strip()
        if not chunk.isdigit() or int(chunk) < 50:
            raise ConfigError("KB_CHUNK_SIZE_CHARS must be an integer >= 50")
        poll = source.get("KB_POLL_INTERVAL_SECONDS", "5").strip()
        try:
            poll_value = float(poll)
        except ValueError as exc:
            raise ConfigError("KB_POLL_INTERVAL_SECONDS must be numeric") from exc
        return cls(
            dsn=dsn,
            retry_delays=parse_retry_delays(source.get("RETRY_DELAYS_SECONDS")),
            chunk_size_chars=int(chunk),
            poll_interval_seconds=poll_value,
            worker_id=source.get("KB_WORKER_ID", "worker-local-1").strip() or "worker-local-1",
        )

    def safe_repr(self) -> str:
        return (
            f"Config(dsn={mask_dsn(self.dsn)!r}, retry_delays={self.retry_delays!r}, "
            f"chunk_size_chars={self.chunk_size_chars}, max_attempts={self.max_attempts})"
        )
