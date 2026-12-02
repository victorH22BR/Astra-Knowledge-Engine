from app.services.normalizer import normalize_content


def test_normalizes_unicode_line_endings_whitespace_and_controls():
    result = normalize_content("Cafe\u0301  \r\n\r\n  details\x00\x01\t end")

    assert result.text == "Café\n\ndetails end"
    assert result.content_truncated is False


def test_preserves_fenced_code_whitespace():
    source = "Before   text\n\n```\n  keep  spaces\n\tkeep tab\n```\n\nAfter   text"

    result = normalize_content(source)

    assert result.text == "Before text\n\n```\n  keep  spaces\n\tkeep tab\n```\n\nAfter text"


def test_truncates_at_a_paragraph_boundary_and_sets_flag():
    source = "First paragraph\n\nSecond paragraph is longer"

    result = normalize_content(source, max_chars=25)

    assert result.text == "First paragraph"
    assert result.content_truncated is True


def test_long_single_paragraph_is_not_cut_mid_paragraph():
    result = normalize_content("x" * 20, max_chars=10)

    assert result.text == ""
    assert result.content_truncated is True
