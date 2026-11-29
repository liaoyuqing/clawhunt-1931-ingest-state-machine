"""Deterministic text chunking.

The real pipeline will use a tokenizer-aware splitter supplied with S2-INFRA.
Until then this character-window splitter keeps the integration tests free of
model downloads while preserving the property that matters for the state
machine: chunk boundaries are stable for identical input, so re-running an
attempt produces the same ordinals and the upsert stays idempotent.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Chunk:
    ordinal: int
    text: str


def split_text(raw: str, max_chars: int = 600) -> list[Chunk]:
    """Split on blank lines, then pack paragraphs up to ``max_chars`` characters."""
    if max_chars < 1:
        raise ValueError("max_chars must be positive")
    paragraphs = [p.strip() for p in raw.replace("\r\n", "\n").split("\n\n")]
    paragraphs = [p for p in paragraphs if p != ""]
    chunks: list[Chunk] = []
    buffer = ""
    for para in paragraphs:
        if buffer and len(buffer) + 2 + len(para) > max_chars:
            chunks.append(Chunk(ordinal=len(chunks), text=buffer))
            buffer = para
        elif buffer:
            buffer = f"{buffer}\n\n{para}"
        else:
            buffer = para
        # A single paragraph longer than the window is hard-split.
        while len(buffer) > max_chars:
            chunks.append(Chunk(ordinal=len(chunks), text=buffer[:max_chars]))
            buffer = buffer[max_chars:]
    if buffer:
        chunks.append(Chunk(ordinal=len(chunks), text=buffer))
    return chunks
