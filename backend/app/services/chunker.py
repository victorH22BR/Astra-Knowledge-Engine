from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass

HEADING = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
SENTENCE_BOUNDARY = re.compile(r"(?<=[.!?])\s+")
FENCED_BLOCK = re.compile(r"(?s)^```[^\n]*\n.*\n```$")


@dataclass(frozen=True)
class ChunkResult:
    chunk_index: int
    text: str
    char_count: int
    token_estimate: int
    heading_path: str
    start_offset: int
    end_offset: int
    content_hash: str


@dataclass(frozen=True)
class _Unit:
    start: int
    end: int
    section: int
    heading_path: str


class Chunker:
    def __init__(self, chunk_size: int = 1200, chunk_overlap: int = 150) -> None:
        if chunk_size <= 0 or chunk_overlap < 0 or chunk_overlap >= chunk_size:
            raise ValueError("chunk settings must satisfy 0 <= overlap < size")
        self.chunk_size = chunk_size
        self.chunk_overlap = chunk_overlap

    def chunk(self, content: str) -> list[ChunkResult]:
        if not content.strip():
            return []
        units = self._units(content)
        sections: dict[int, list[_Unit]] = {}
        for unit in units:
            sections.setdefault(unit.section, []).append(unit)

        ranges: list[tuple[int, int, str]] = []
        for section_units in sections.values():
            ranges.extend(self._section_ranges(section_units))

        chunks: list[ChunkResult] = []
        for start, end, heading_path in ranges:
            text = content[start:end]
            if not text.strip():
                continue
            chunks.append(
                ChunkResult(
                    chunk_index=len(chunks),
                    text=text,
                    char_count=len(text),
                    token_estimate=max(1, math.ceil(len(text) / 4)),
                    heading_path=heading_path,
                    start_offset=start,
                    end_offset=end,
                    content_hash=hashlib.sha256(text.encode("utf-8")).hexdigest(),
                )
            )
        return chunks

    def _units(self, content: str) -> list[_Unit]:
        blocks: list[tuple[int, int]] = []
        start = 0
        for match in re.finditer(r"\n\n+", content):
            if content[start : match.start()].strip():
                blocks.append((start, match.start()))
            start = match.end()
        if content[start:].strip():
            blocks.append((start, len(content)))

        heading_levels: list[str] = []
        section = 0
        units: list[_Unit] = []
        for block_start, block_end in blocks:
            block_text = content[block_start:block_end]
            heading_match = HEADING.fullmatch(block_text)
            if heading_match:
                level = len(heading_match.group(1))
                heading_levels = heading_levels[: level - 1]
                heading_levels.append(heading_match.group(2).strip())
                section += 1
            heading_path = " > ".join(heading_levels)
            units.extend(
                self._split_block(
                    block_start, block_end, section, heading_path, content, block_text
                )
            )
        return units

    def _split_block(
        self,
        start: int,
        end: int,
        section: int,
        heading_path: str,
        content: str,
        text: str,
    ) -> list[_Unit]:
        if len(text) <= self.chunk_size:
            return [_Unit(start, end, section, heading_path)]

        if FENCED_BLOCK.fullmatch(text):
            return self._hard_split(start, end, section, heading_path, content, prefer_newline=True)

        spans = self._sentence_spans(text)
        units: list[_Unit] = []
        for span_start, span_end in spans:
            if span_end - span_start <= self.chunk_size:
                units.append(_Unit(start + span_start, start + span_end, section, heading_path))
            else:
                units.extend(
                    self._hard_split(
                        start + span_start,
                        start + span_end,
                        section,
                        heading_path,
                        content,
                        prefer_newline=False,
                    )
                )
        return units

    def _sentence_spans(self, text: str) -> list[tuple[int, int]]:
        spans: list[tuple[int, int]] = []
        start = 0
        for boundary in SENTENCE_BOUNDARY.finditer(text):
            end = boundary.start()
            if end > start:
                spans.append((start, end))
            start = boundary.end()
        if start < len(text):
            spans.append((start, len(text)))
        return spans or [(0, len(text))]

    def _hard_split(
        self,
        start: int,
        end: int,
        section: int,
        heading_path: str,
        content: str,
        *,
        prefer_newline: bool,
    ) -> list[_Unit]:
        units: list[_Unit] = []
        cursor = start
        while cursor < end:
            next_end = min(cursor + self.chunk_size, end)
            if prefer_newline and next_end < end:
                newline = content.rfind("\n", cursor + 1, next_end + 1)
                if newline > cursor:
                    next_end = newline + 1
            units.append(_Unit(cursor, next_end, section, heading_path))
            cursor = next_end
        return units

    def _section_ranges(self, units: list[_Unit]) -> list[tuple[int, int, str]]:
        ranges: list[tuple[int, int, str]] = []
        current: list[_Unit] = []
        for unit in units:
            if not current:
                current = [unit]
            elif unit.end - current[0].start <= self.chunk_size:
                current.append(unit)
            else:
                ranges.append((current[0].start, current[-1].end, current[0].heading_path))
                overlap_units: list[_Unit] = []
                for previous in reversed(current):
                    if current[-1].end - previous.start > self.chunk_overlap:
                        break
                    overlap_units.insert(0, previous)
                if overlap_units and unit.end - overlap_units[0].start <= self.chunk_size:
                    current = [*overlap_units, unit]
                else:
                    current = [unit]
        if current:
            ranges.append((current[0].start, current[-1].end, current[0].heading_path))
        return ranges
