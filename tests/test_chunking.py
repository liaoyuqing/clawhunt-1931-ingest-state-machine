"""Chunk splitting stays deterministic so a retry rewrites the same ordinals."""

from __future__ import annotations

import pytest

from app.chunking import split_text


def test_empty_text_yields_no_chunks() -> None:
    assert split_text("", 100) == []
    assert split_text("   \n\n  ", 100) == []


def test_paragraphs_are_packed_up_to_the_window() -> None:
    raw = "a" * 60 + "\n\n" + "b" * 60 + "\n\n" + "c" * 60
    chunks = split_text(raw, 130)
    assert [c.ordinal for c in chunks] == [0, 1]
    assert chunks[0].text == "a" * 60 + "\n\n" + "b" * 60
    assert chunks[1].text == "c" * 60


def test_long_paragraph_is_hard_split() -> None:
    chunks = split_text("x" * 250, 100)
    assert [len(c.text) for c in chunks] == [100, 100, 50]


def test_ordinals_are_contiguous_from_zero() -> None:
    raw = "\n\n".join(f"段落{i}" for i in range(12))
    chunks = split_text(raw, 12)
    assert [c.ordinal for c in chunks] == list(range(len(chunks)))


def test_splitting_is_repeatable() -> None:
    raw = "第一段内容。\n\n第二段内容。\n\n第三段内容。"
    assert split_text(raw, 10) == split_text(raw, 10)


def test_window_must_be_positive() -> None:
    with pytest.raises(ValueError):
        split_text("abc", 0)
