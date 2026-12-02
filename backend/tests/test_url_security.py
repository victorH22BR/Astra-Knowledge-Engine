import pytest

from app.services.url_security import (
    URLSecurityError,
    normalize_url,
    validate_resolved_addresses,
    validate_url_syntax,
)


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1/",
        "http://2130706433/",
        "http://0x7f.1/",
        "http://0177.0.0.1/",
        "http://127.1/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[::127.0.0.1]/",
        "http://localhost/",
        "http://api.localhost/",
        "http://printer.local/",
        "http://db.internal/",
        "http://nas.lan/",
        "http://router.home.arpa/",
        "http://qdrant/",
        "http://backend/",
        "http://host.docker.internal/",
        "http://gateway.docker.internal/",
        "http://example.com:8080/",
        "file:///etc/passwd",
        "https://user:secret@example.com/",
    ],
)
def test_submission_rejects_forbidden_urls(url, settings):
    with pytest.raises(URLSecurityError) as error:
        validate_url_syntax(url, settings)
    assert error.value.code == "blocked_url"
    assert "secret" not in str(error.value)


@pytest.mark.parametrize(
    ("url", "code"),
    [
        ("not a url", "invalid_url"),
        ("https://", "blocked_url"),
        ("https://example.com:invalid/", "invalid_url"),
        ("https://example.com/\n", "invalid_url"),
    ],
)
def test_submission_rejects_malformed_urls(url, code, settings):
    with pytest.raises(URLSecurityError) as error:
        validate_url_syntax(url, settings)
    assert error.value.code == code


def test_url_normalization_applies_identity_rules(settings):
    url = "HTTP://EXAMPLE.COM:80/?utm_source=news&z=2&a=1&fbclid=token#section"

    assert normalize_url(url, settings) == "http://example.com?a=1&z=2"
    assert normalize_url("https://example.com:443/a/?gclid=x&b=2", settings) == (
        "https://example.com/a/?b=2"
    )


def test_allowed_ports_can_be_configured(settings):
    settings.allowed_ports = [80, 443, 8443]

    parsed = validate_url_syntax("https://example.com:8443/path", settings)

    assert parsed.port == 8443


@pytest.mark.parametrize(
    "addresses",
    [
        ["127.0.0.1"],
        ["10.0.0.1"],
        ["169.254.169.254"],
        ["100.64.0.1"],
        ["224.0.0.1"],
        ["::1"],
        ["fd00::1"],
        ["8.8.8.8", "192.168.1.1"],
    ],
)
def test_all_resolved_addresses_must_be_global(addresses):
    with pytest.raises(URLSecurityError) as error:
        validate_resolved_addresses(addresses)
    assert error.value.code == "blocked_url"


def test_public_resolved_addresses_are_canonicalized():
    assert validate_resolved_addresses(["8.8.8.8", "1.1.1.1"]) == ["8.8.8.8", "1.1.1.1"]
