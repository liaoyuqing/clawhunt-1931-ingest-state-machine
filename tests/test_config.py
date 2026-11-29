"""Configuration surface: every knob comes from the environment, delays included."""

from __future__ import annotations

import pytest

from app.config import Config, ConfigError, DEFAULT_RETRY_DELAYS, mask_dsn, parse_retry_delays


def test_default_retry_delays_are_one_five_fifteen_minutes() -> None:
    assert parse_retry_delays(None) == (60, 300, 900)
    assert DEFAULT_RETRY_DELAYS == (60, 300, 900)


def test_retry_delays_can_be_injected_for_tests() -> None:
    assert parse_retry_delays("0,0,0") == (0, 0, 0)


def test_retry_delays_accepts_spaces_and_trailing_comma() -> None:
    assert parse_retry_delays(" 1 , 5 , 15 , ") == (1, 5, 15)


def test_retry_delays_rejects_non_numeric() -> None:
    with pytest.raises(ConfigError):
        parse_retry_delays("1,5,abc")


def test_retry_delays_rejects_negative() -> None:
    with pytest.raises(ConfigError):
        parse_retry_delays("-1")


def test_max_attempts_is_first_try_plus_retries() -> None:
    assert Config(dsn="postgresql+psycopg://u@h/db").max_attempts == 4
    assert Config(dsn="postgresql+psycopg://u@h/db", retry_delays=(0, 0, 0)).max_attempts == 4
    assert Config(dsn="postgresql+psycopg://u@h/db", retry_delays=(0,)).max_attempts == 2


def test_from_env_reads_every_value() -> None:
    cfg = Config.from_env(
        {
            "KB_DSN": "postgresql+psycopg://kb@example-host:5432/kb",
            "RETRY_DELAYS_SECONDS": "2,4,8",
            "KB_CHUNK_SIZE_CHARS": "300",
            "KB_POLL_INTERVAL_SECONDS": "1.5",
            "KB_WORKER_ID": "worker-7",
        }
    )
    assert cfg.retry_delays == (2, 4, 8)
    assert cfg.chunk_size_chars == 300
    assert cfg.poll_interval_seconds == 1.5
    assert cfg.worker_id == "worker-7"


def test_from_env_requires_dsn() -> None:
    with pytest.raises(ConfigError):
        Config.from_env({})


def test_from_env_rejects_non_postgres_dsn() -> None:
    with pytest.raises(ConfigError):
        Config.from_env({"KB_DSN": "sqlite:///tmp.db"})


def test_from_env_rejects_tiny_chunk_size() -> None:
    with pytest.raises(ConfigError):
        Config.from_env({"KB_DSN": "postgresql+psycopg://kb@h/db", "KB_CHUNK_SIZE_CHARS": "10"})


def test_safe_repr_masks_password() -> None:
    cfg = Config(dsn="postgresql+psycopg://kb_app:s3cret@db-host:5432/kb_ingest")
    assert "s3cret" not in cfg.safe_repr()
    assert "kb_app:***@db-host" in mask_dsn(cfg.dsn)


def test_mask_dsn_leaves_passwordless_urls_alone() -> None:
    assert mask_dsn("postgresql+psycopg://kb@db-host/kb") == "postgresql+psycopg://kb@db-host/kb"
