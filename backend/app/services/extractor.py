from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag
from charset_normalizer import from_bytes

from app.services.fetcher import FetchedPage, FetchError

BLOCK_TAGS = {"blockquote", "h1", "h2", "h3", "h4", "h5", "h6", "li", "p", "pre", "tr"}
BOILERPLATE_TAGS = (
    "script",
    "style",
    "nav",
    "header",
    "footer",
    "aside",
    "form",
    "noscript",
    "iframe",
    "svg",
    "canvas",
)
META_CHARSET = re.compile(
    rb"""<meta\b[^>]*(?:charset\s*=\s*['"]?\s*([a-zA-Z0-9._:-]+)|"""
    rb"""content\s*=\s*['"][^'"]*?charset\s*=\s*([a-zA-Z0-9._:-]+))""",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class ExtractedContent:
    title: str
    description: str | None
    canonical_url: str | None
    published_at: datetime | None
    text: str


def _decode_body(body: bytes, charset: str | None) -> str:
    if charset:
        try:
            return body.decode(charset, errors="replace")
        except LookupError:
            pass

    match = META_CHARSET.search(body[:8192])
    if match:
        charset = (match.group(1) or match.group(2)).decode("ascii", errors="ignore")
        try:
            return body.decode(charset, errors="replace")
        except LookupError:
            pass

    detected = from_bytes(body).best()
    if detected is not None and detected.encoding:
        return str(detected)
    return body.decode("utf-8", errors="replace")


def _parse_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    candidate = value.strip()
    try:
        parsed = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
    except ValueError:
        for date_format in ("%Y-%m-%d", "%Y/%m/%d"):
            try:
                parsed = datetime.strptime(candidate, date_format)
                break
            except ValueError:
                continue
        else:
            return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _jsonld_published_at(value: object) -> datetime | None:
    if isinstance(value, dict):
        date = _parse_datetime(value.get("datePublished"))
        if date:
            return date
        for child in value.values():
            date = _jsonld_published_at(child)
            if date:
                return date
    elif isinstance(value, list):
        for child in value:
            date = _jsonld_published_at(child)
            if date:
                return date
    return None


def _published_date(soup: BeautifulSoup) -> datetime | None:
    published = soup.find("meta", attrs={"property": "article:published_time"})
    if isinstance(published, Tag):
        parsed = _parse_datetime(published.get("content"))
        if parsed:
            return parsed

    for script in soup.find_all("script", attrs={"type": re.compile("ld\\+json", re.I)}):
        try:
            data = json.loads(script.string or script.get_text())
        except (json.JSONDecodeError, TypeError):
            continue
        parsed = _jsonld_published_at(data)
        if parsed:
            return parsed

    time_tag = soup.find("time", attrs={"datetime": True})
    if isinstance(time_tag, Tag):
        return _parse_datetime(time_tag.get("datetime"))
    return None


def _remove_boilerplate(soup: BeautifulSoup) -> None:
    for tag in soup.find_all(BOILERPLATE_TAGS):
        tag.decompose()
    for tag in soup.find_all(True):
        class_id = " ".join(tag.get("class", [])) + " " + str(tag.get("id", ""))
        if re.search(r"cookie|consent|newsletter|advert|banner|popup|modal", class_id, re.I):
            tag.decompose()
        elif tag.get("role") in {"navigation", "contentinfo", "dialog"}:
            tag.decompose()


def _block_text(tag: Tag) -> str:
    if tag.name == "pre":
        code = tag.get_text()
        closing_newline = "" if code.endswith("\n") else "\n"
        return f"```\n{code}{closing_newline}```"
    if tag.name in {"h1", "h2", "h3", "h4", "h5", "h6"}:
        level = int(tag.name[1])
        text = tag.get_text(" ", strip=True)
        return f"{'#' * level} {text}" if text else ""
    if tag.name == "li":
        parent = tag.parent
        items = parent.find_all("li", recursive=False) if isinstance(parent, Tag) else []
        number = items.index(tag) + 1 if tag in items else 1
        marker = f"{number}." if isinstance(parent, Tag) and parent.name == "ol" else "-"
        text = tag.get_text(" ", strip=True)
        return f"{marker} {text}" if text else ""
    if tag.name == "tr":
        cells = tag.find_all(["th", "td"], recursive=False)
        return " | ".join(cell.get_text(" ", strip=True) for cell in cells).strip(" |")
    text = tag.get_text(" ", strip=True)
    if tag.name == "blockquote":
        return f"> {text}" if text else ""
    return text


def _extract_blocks(root: Tag) -> str:
    blocks: list[str] = []
    for tag in root.find_all(BLOCK_TAGS):
        if any(isinstance(parent, Tag) and parent.name in BLOCK_TAGS for parent in tag.parents):
            continue
        text = _block_text(tag)
        if text.strip():
            blocks.append(text)
    if not blocks:
        fallback = root.get_text(" ", strip=True)
        if fallback:
            blocks.append(fallback)
    return "\n\n".join(blocks)


class ContentExtractor:
    def extract(self, page: FetchedPage) -> ExtractedContent:
        decoded = _decode_body(page.body, page.charset)
        if page.content_type == "text/plain":
            content = decoded.strip()
            if not content:
                raise FetchError("extraction_empty", "The page did not contain readable text")
            return ExtractedContent(
                title=page.final_url,
                description=None,
                canonical_url=None,
                published_at=None,
                text=content,
            )

        soup = BeautifulSoup(decoded, "lxml")
        description_tag = soup.find("meta", attrs={"name": re.compile(r"^description$", re.I)})
        if description_tag is None:
            description_tag = soup.find("meta", attrs={"property": "og:description"})
        description = (
            description_tag.get("content", "").strip() if isinstance(description_tag, Tag) else None
        )
        canonical_tag = soup.find("link", attrs={"rel": re.compile(r"\bcanonical\b", re.I)})
        canonical_url = None
        if isinstance(canonical_tag, Tag) and canonical_tag.get("href"):
            canonical_url = urljoin(page.final_url, canonical_tag["href"])
        published_at = _published_date(soup)

        title_tag = soup.find("title")
        title = title_tag.get_text(" ", strip=True) if isinstance(title_tag, Tag) else ""
        h1_tag = soup.find("h1")
        if not title and isinstance(h1_tag, Tag):
            title = h1_tag.get_text(" ", strip=True)
        if not title:
            title = page.final_url

        _remove_boilerplate(soup)
        candidates = soup.select("main, article, [role='main']")
        root = candidates[0] if candidates else soup.body or soup
        content = _extract_blocks(root).strip()
        if not content:
            raise FetchError("extraction_empty", "The page did not contain readable text")

        return ExtractedContent(
            title=title[:500],
            description=description[:2000] if description else None,
            canonical_url=canonical_url,
            published_at=published_at,
            text=content,
        )
