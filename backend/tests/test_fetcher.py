import gzip

import httpcore
import httpx
import pytest

from app.services.fetcher import FetchError, URLFetcher
from app.services.url_security import URLSecurityError, validate_resolved_addresses


class AsyncBytesStream(httpx.AsyncByteStream):
    def __init__(self, content: bytes, chunk_size: int = 1024) -> None:
        self.content = content
        self.chunk_size = chunk_size

    async def __aiter__(self):
        for offset in range(0, len(self.content), self.chunk_size):
            yield self.content[offset : offset + self.chunk_size]

    async def aclose(self) -> None:
        return None


def streaming_response(status_code: int, headers: dict[str, str], content: bytes):
    return httpx.Response(status_code, headers=headers, stream=AsyncBytesStream(content))


def build_fetcher(settings, handler, *, addresses=None, calls=None):
    seen_requests = calls if calls is not None else []

    def request_handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return handler(request)

    async def resolver(host: str) -> list[str]:
        return addresses if addresses is not None else ["8.8.8.8"]

    return URLFetcher(
        settings,
        resolver=resolver,
        transport_factory=lambda: httpx.MockTransport(request_handler),
    )


@pytest.mark.asyncio
async def test_fetch_pins_validated_ip_and_returns_text_response(settings):
    fetcher = build_fetcher(
        settings,
        lambda request: streaming_response(
            200,
            {"content-type": "text/html; charset=utf-8"},
            b"<main>hello</main>",
        ),
    )

    page = await fetcher.fetch("https://example.com/article")

    assert page.body == b"<main>hello</main>"
    assert page.final_url == "https://example.com/article"


@pytest.mark.asyncio
async def test_fetch_rejects_mixed_public_and_private_dns_answers(settings):
    fetcher = build_fetcher(
        settings,
        lambda request: httpx.Response(200, content=b"should not be requested"),
        addresses=["8.8.8.8", "10.0.0.1"],
    )

    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")

    assert error.value.code == "blocked_url"


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["http://127.0.0.1/admin", "file:///etc/passwd"])
async def test_fetch_revalidates_redirect_targets(settings, location):
    requested = []

    def handler(request):
        requested.append(request)
        return httpx.Response(302, headers={"location": location})

    fetcher = build_fetcher(settings, handler)

    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")

    assert error.value.code == "blocked_url"
    assert len(requested) == 1


@pytest.mark.asyncio
async def test_fetch_rejects_redirect_loops_and_enforces_limit(settings):
    fetcher = build_fetcher(
        settings, lambda request: httpx.Response(302, headers={"location": "/again"})
    )

    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")
    assert error.value.code == "too_many_redirects"

    settings.max_redirects = 0
    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")
    assert error.value.code == "too_many_redirects"


@pytest.mark.asyncio
async def test_fetch_maps_http_failures_and_unsupported_content_types(settings):
    for status in (404, 500):
        fetcher = build_fetcher(
            settings, lambda request, status=status: httpx.Response(status, content=b"error")
        )
        with pytest.raises(FetchError) as error:
            await fetcher.fetch("https://example.com/")
        assert error.value.code == "http_error"
        assert error.value.upstream_status == status

    fetcher = build_fetcher(
        settings,
        lambda request: httpx.Response(
            200, headers={"content-type": "application/pdf"}, content=b"%PDF"
        ),
    )
    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")
    assert error.value.code == "unsupported_content_type"


@pytest.mark.asyncio
@pytest.mark.parametrize("declared", [True, False])
async def test_fetch_enforces_streamed_response_size(settings, declared):
    settings.max_response_bytes = 16
    headers = {"content-type": "text/plain"}
    if declared:
        headers["content-length"] = "100"
    fetcher = build_fetcher(
        settings,
        lambda request: streaming_response(200, headers, b"x" * 100),
    )

    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")

    assert error.value.code == "too_large"


@pytest.mark.asyncio
async def test_fetch_limits_decompressed_body_size(settings):
    settings.max_response_bytes = 100
    compressed = gzip.compress(b"x" * 10_000)
    fetcher = build_fetcher(
        settings,
        lambda request: streaming_response(
            200,
            {"content-type": "text/plain", "content-encoding": "gzip"},
            compressed,
        ),
    )

    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")

    assert error.value.code == "too_large"


@pytest.mark.asyncio
async def test_fetch_maps_transport_timeout_and_connection_failures(settings):
    async def timeout_handler(request):
        raise httpx.ReadTimeout("secret network details", request=request)

    fetcher = build_fetcher(settings, timeout_handler)
    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")
    assert error.value.code == "timeout"
    assert "secret" not in str(error.value)

    async def connect_error_handler(request):
        raise httpx.ConnectError("sensitive exception", request=request)

    fetcher = build_fetcher(settings, connect_error_handler)
    with pytest.raises(FetchError) as error:
        await fetcher.fetch("https://example.com/")
    assert error.value.code == "connect_failed"
    assert "sensitive" not in str(error.value)


@pytest.mark.asyncio
async def test_ip_pin_backend_connects_to_the_validated_address():
    class RecordingBackend(httpcore.AsyncNetworkBackend):
        def __init__(self):
            self.host = None

        async def connect_tcp(
            self, host, port, timeout=None, local_address=None, socket_options=None
        ):
            self.host = host
            raise httpcore.ConnectError("stop after recording")

        async def connect_unix_socket(self, path, timeout=None, socket_options=None):
            raise AssertionError("Unix sockets must not be used")

        async def sleep(self, seconds):
            return None

    from app.services.fetcher import PinnedNetworkBackend, _active_pin

    backend = RecordingBackend()
    pinned = PinnedNetworkBackend(backend)
    token = _active_pin.set(("example.com", "8.8.8.8"))
    try:
        with pytest.raises(httpcore.ConnectError):
            await pinned.connect_tcp("example.com", 443)
    finally:
        _active_pin.reset(token)
    assert backend.host == "8.8.8.8"


def test_non_ip_dns_answers_are_blocked():
    with pytest.raises(URLSecurityError) as error:
        validate_resolved_addresses(["not-an-ip"])
    assert error.value.code == "blocked_url"
