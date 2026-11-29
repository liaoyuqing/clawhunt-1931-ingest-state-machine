"""Interfaces this ticket owns the stubs for.

S2-INFRA supplies the real parser service, the embedding endpoint and the
notification channel. Until those land, the worker depends on the protocols
below and the tests inject deterministic fakes. The seams are:

* ``Parser.parse(source_uri) -> str``      -- raw text of one uploaded version
* ``Embedder.embed(list[str]) -> list[list[float]]`` -- one vector per chunk
* ``Notifier.notify_uploader(...)``        -- failure notification to the uploader
"""

from __future__ import annotations

from typing import Callable, Protocol, Sequence, runtime_checkable


@runtime_checkable
class Parser(Protocol):
    def parse(self, source_uri: str) -> str:
        """Return the plain text of the uploaded document version."""
        ...


@runtime_checkable
class Embedder(Protocol):
    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """Return one vector per input text, in the same order."""
        ...


@runtime_checkable
class Notifier(Protocol):
    def notify_uploader(self, job_id: str, document_id: str, attempt: int, stage: str, error: str) -> None:
        """Tell the uploader that their ingest job failed."""
        ...


class FakeParser:
    """Deterministic parser stub. Records every source it was asked to parse."""

    def __init__(self, pages: dict[str, str] | None = None, default_text: str | None = None) -> None:
        self.pages = dict(pages or {})
        self.default_text = default_text
        self.calls: list[str] = []

    def parse(self, source_uri: str) -> str:
        self.calls.append(source_uri)
        if source_uri in self.pages:
            return self.pages[source_uri]
        if self.default_text is not None:
            return self.default_text
        raise KeyError(f"no fixture for source {source_uri}")


class FakeEmbedder:
    """Vector stub with programmable failures.

    ``fail_times`` is the number of leading ``embed`` calls that raise. The
    vectors themselves are derived from the chunk text so they are stable and
    reproducible without a model download.
    """

    def __init__(self, dim: int = 8, fail_times: int = 0) -> None:
        self.dim = dim
        self.fail_times = fail_times
        self.calls = 0

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError(f"embedding backend unavailable (call {self.calls})")
        return [self._vector(t) for t in texts]

    def _vector(self, text: str) -> list[float]:
        seed = sum(ord(c) * (i + 1) for i, c in enumerate(text)) or 1
        return [((seed % (prime + 1)) / (prime + 1)) for prime in range(2, 2 + self.dim)]


class FakeNotifier:
    """Notification stub that records deliveries instead of sending them."""

    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    def notify_uploader(
        self, job_id: str, document_id: str, attempt: int, stage: str, error: str
    ) -> None:
        self.messages.append(
            {
                "job_id": job_id,
                "document_id": document_id,
                "attempt": attempt,
                "stage": stage,
                "error": error,
            }
        )

    @property
    def count(self) -> int:
        return len(self.messages)


Defect = Callable[[str, int], None]
