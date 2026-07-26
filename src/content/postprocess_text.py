"""Lightweight text cleanup helpers shared by content postprocessing."""

from __future__ import annotations

import re
from typing import Tuple


BLOCK_SPLIT_RE = re.compile(r"(\n\s*\n)")
FOOTNOTE_DEF_START_RE = re.compile(r"^\[\^[^\]]+\]:")
FOOTNOTE_DEF_RE = re.compile(r"(?m)^[ \t]{0,3}\[\^(?P<id>\d+)\]:")
FOOTNOTE_REF_RE = re.compile(r"(?<!\\)\[\^(?P<id>\d+)\]")
INLINE_ESCAPED_FOOTNOTE_AT_BLOCK_END_RE = re.compile(
    r"(?s)^(?P<body>.*?)-\\\[\^(?P<id>\d+)\\?\]:\s*(?P<note>.+?)\s*$"
)
FENCE_MARKERS = ("```", "~~~")


def repair_inline_escaped_footnote_defs(text: str) -> Tuple[str, int]:
    """Repair escaped inline footnote definitions injected into hyphenated words.

    Target pattern for the first iteration:
    - paragraph ends with ``-\\[^N]: footnote text``
    - next paragraph is the continuation of the hyphenated word

    The fixer:
    - removes the inline escaped definition from the first paragraph
    - joins the next paragraph back into the broken word
    - emits a normal ``[^N]: ...`` footnote definition as its own block
    """
    parts = BLOCK_SPLIT_RE.split(text)
    had_trailing_newline = text.endswith("\n")
    repaired = 0
    definition_ids = {match.group("id") for match in FOOTNOTE_DEF_RE.finditer(text)}
    reference_ids = {match.group("id") for match in FOOTNOTE_REF_RE.finditer(text)}

    for i in range(0, len(parts), 2):
        block = parts[i]
        if not block.strip():
            continue

        match = INLINE_ESCAPED_FOOTNOTE_AT_BLOCK_END_RE.match(block)
        if not match or i + 2 >= len(parts):
            continue

        next_block = parts[i + 2]
        if not next_block.strip():
            continue

        if FOOTNOTE_DEF_START_RE.match(next_block.lstrip()):
            continue

        body = match.group("body").rstrip()
        footnote_id = match.group("id").strip()
        footnote_text = match.group("note").strip()
        continuation = next_block.lstrip()
        if (
            footnote_id in definition_ids
            or footnote_id not in reference_ids
            or not body
            or not body[-1].isalpha()
            or not continuation
            or not continuation[0].isalpha()
            or not continuation[0].islower()
            or any(marker in block or marker in next_block for marker in FENCE_MARKERS)
        ):
            continue

        merged_block = body + next_block.lstrip().rstrip()

        parts[i] = merged_block
        parts[i + 1] = "\n\n"
        parts[i + 2] = f"[^{footnote_id}]: {footnote_text}"
        definition_ids.add(footnote_id)
        repaired += 1

    repaired_text = "".join(parts)
    if had_trailing_newline and not repaired_text.endswith("\n"):
        repaired_text += "\n"
    return repaired_text, repaired
