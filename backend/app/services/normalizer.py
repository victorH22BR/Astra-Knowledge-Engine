from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass


@dataclass(frozen=True)
class NormalizedContent:
    text: str
    content_truncated: bool


def _remove_controls(text: str) -> str:
    return "".join(
        char
        for char in text
        if char in "\n\t" or unicodedata.category(char) not in {"Cc", "Cf", "Cs"}
    )


def _normalize_whitespace(text: str) -> str:
    normalized_lines: list[str] = []
    pending_blank = False
    in_code = False
    for line in text.split("\n"):
        is_fence = line.lstrip().startswith("```")
        if in_code:
            normalized_lines.append(line)
            if is_fence:
                in_code = False
            continue
        if is_fence:
            if normalized_lines and pending_blank:
                normalized_lines.append("")
            normalized_lines.append(line)
            in_code = True
            pending_blank = False
            continue
        if not line.strip():
            pending_blank = True
            continue
        cleaned = re.sub(r"[^\S\n]+", " ", line).strip()
        if normalized_lines and pending_blank:
            normalized_lines.append("")
        normalized_lines.append(cleaned)
        pending_blank = False

    while normalized_lines and normalized_lines[0] == "":
        normalized_lines.pop(0)
    if not in_code:
        while normalized_lines and normalized_lines[-1] == "":
            normalized_lines.pop()
    return "\n".join(normalized_lines)


def normalize_content(text: str, max_chars: int = 2_000_000) -> NormalizedContent:
    if max_chars <= 0:
        raise ValueError("max_chars must be greater than zero")
    normalized = unicodedata.normalize("NFC", text)
    normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
    normalized = _normalize_whitespace(_remove_controls(normalized))
    if len(normalized) <= max_chars:
        return NormalizedContent(normalized, False)

    boundary = normalized.rfind("\n\n", 0, max_chars + 1)
    if boundary < 0:
        return NormalizedContent("", True)
    return NormalizedContent(normalized[:boundary].rstrip(), True)
