from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.services.extractor import ContentExtractor
from app.services.fetcher import FetchedPage, FetchError

FIXTURES = Path(__file__).parent / "fixtures"


def page(body: bytes, *, content_type="text/html", charset=None):
    return FetchedPage(
        requested_url="https://example.com/start",
        final_url="https://example.com/final",
        content_type=content_type,
        charset=charset,
        body=body,
        retrieved_at=datetime(2025, 1, 1, tzinfo=UTC),
    )


def test_extracts_clean_article_metadata_and_useful_structure():
    extracted = ContentExtractor().extract(page((FIXTURES / "article_clean.html").read_bytes()))

    assert extracted.title == "Systems Guide"
    assert extracted.description == "A concise guide"
    assert extracted.canonical_url == "https://example.com/guides/systems"
    assert extracted.published_at == datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert "Navigation that must be removed" not in extracted.text
    assert "Footer that must be removed" not in extracted.text
    assert "window.secret" not in extracted.text
    assert "display: none" not in extracted.text
    assert (
        """```
printf "hello"
  keep spacing
```"""
        in extracted.text
    )
    assert "Tool | Purpose" in extracted.text
    assert "SQLite | Storage" in extracted.text


def test_extracts_malformed_html_and_falls_back_to_heading_title():
    extracted = ContentExtractor().extract(page((FIXTURES / "malformed.html").read_bytes()))

    assert extracted.title == "Malformed page"
    assert "Broken but readable" in extracted.text
    assert "Useful text" in extracted.text


def test_uses_h1_when_document_title_is_missing():
    extracted = ContentExtractor().extract(
        page(b"<html><body><main><h1>Heading title</h1><p>Text</p></main></body></html>")
    )

    assert extracted.title == "Heading title"


def test_extracts_jsonld_publication_date():
    extracted = ContentExtractor().extract(page((FIXTURES / "jsonld.html").read_bytes()))

    assert extracted.published_at == datetime(2024, 6, 7, tzinfo=UTC)


def test_uses_header_charset_before_meta_charset():
    content = '<html><head><meta charset="iso-8859-1"></head><body><p>café</p></body></html>'
    extracted = ContentExtractor().extract(page(content.encode("utf-8"), charset="utf-8"))

    assert "café" in extracted.text


def test_falls_back_to_meta_charset_and_decodes_non_utf8_text():
    content = '<html><head><meta charset="iso-8859-1"></head><body><p>café</p></body></html>'
    extracted = ContentExtractor().extract(page(content.encode("iso-8859-1")))

    assert "café" in extracted.text


def test_extracts_plain_text_and_uses_url_as_title():
    extracted = ContentExtractor().extract(page(b"Plain text body", content_type="text/plain"))

    assert extracted.title == "https://example.com/final"
    assert extracted.text == "Plain text body"


def test_empty_page_fails_with_stable_error():
    with pytest.raises(FetchError) as error:
        ContentExtractor().extract(page((FIXTURES / "empty.html").read_bytes()))

    assert error.value.code == "extraction_empty"
