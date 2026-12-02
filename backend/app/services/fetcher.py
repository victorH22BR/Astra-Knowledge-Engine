from __future__ import annotations

import asyncio
import contextvars
import socket
import ssl
import zlib
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from email.message import Message
from typing import Any
from urllib.parse import urljoin

import httpcore
import httpx
from httpcore._backends.auto import AutoBackend

from app.core.config import Settings
from app.db.models import utc_now
from app.services.url_security import (
    URLSecurityError,
    ValidatedURL,
    resolve_host,
    validate_resolved_addresses,
    validate_url_syntax,
)

_active_pin: contextvars.ContextVar[tuple[str, str] | None] = contextvars.ContextVar(
    "astra_active_fetch_pin", default=None
)


class FetchError(Exception):
    def __init__(self, code: str, message: str, *, upstream_status: int | None = None) -> None:
        self.code = code
        self.message = message
        self.upstream_status = upstream_status
        super().__init__(message)


@dataclass(frozen=True)
class FetchedPage:
    requested_url: str
    final_url: str
    content_type: str
    charset: str | None
    body: bytes
    retrieved_at: datetime


class PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, backend: httpcore.AsyncNetworkBackend | None = None) -> None:
        self.backend = backend or AutoBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Sequence[tuple[int, int, int | bytes]] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        pin = _active_pin.get()
        if pin is None or host.rstrip(".").lower() != pin[0]:
            raise httpcore.ConnectError("No validated address is available for this host")
        return await self.backend.connect_tcp(
            host=pin[1],
            port=port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Sequence[tuple[int, int, int | bytes]] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        return await self.backend.connect_unix_socket(
            path=path, timeout=timeout, socket_options=socket_options
        )

    async def sleep(self, seconds: float) -> None:
        await self.backend.sleep(seconds)


class _CoreResponseStream(httpx.AsyncByteStream):
    def __init__(self, stream: Any) -> None:
        self.stream = stream

    async def __aiter__(self):
        async for part in self.stream:
            yield part

    async def aclose(self) -> None:
        await self.stream.aclose()


class PinnedAsyncHTTPTransport(httpx.AsyncBaseTransport):
    def __init__(self, backend: httpcore.AsyncNetworkBackend | None = None) -> None:
        self.pool = httpcore.AsyncConnectionPool(
            ssl_context=ssl.create_default_context(),
            max_connections=2,
            max_keepalive_connections=0,
            http1=True,
            http2=False,
            retries=0,
            network_backend=PinnedNetworkBackend(backend),
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        response = await self.pool.handle_async_request(core_request)
        return httpx.Response(
            status_code=response.status,
            headers=response.headers,
            stream=_CoreResponseStream(response.stream),
            extensions=response.extensions,
        )

    async def aclose(self) -> None:
        await self.pool.aclose()


Resolver = Callable[[str], Sequence[str] | Awaitable[Sequence[str]]]
ClientFactory = Callable[..., httpx.AsyncClient]
Clock = Callable[[], datetime]


class URLFetcher:
    def __init__(
        self,
        settings: Settings,
        *,
        resolver: Resolver = resolve_host,
        client_factory: ClientFactory = httpx.AsyncClient,
        transport_factory: Callable[[], httpx.AsyncBaseTransport] = PinnedAsyncHTTPTransport,
        clock: Clock = utc_now,
    ) -> None:
        self.settings = settings
        self.resolver = resolver
        self.client_factory = client_factory
        self.transport_factory = transport_factory
        self.clock = clock

    async def fetch(self, url: str) -> FetchedPage:
        try:
            requested = validate_url_syntax(url, self.settings)
        except URLSecurityError as exc:
            raise FetchError(exc.code, str(exc)) from None

        headers = {
            "Accept": "text/html, application/xhtml+xml, text/plain;q=0.9",
            "Accept-Encoding": "identity",
            "User-Agent": self.settings.ingestion_user_agent,
        }
        timeout = httpx.Timeout(
            self.settings.fetch_total_timeout_seconds,
            connect=self.settings.fetch_connect_timeout_seconds,
        )
        try:
            async with asyncio.timeout(self.settings.fetch_total_timeout_seconds):
                async with self.client_factory(
                    transport=self.transport_factory(),
                    headers=headers,
                    timeout=timeout,
                    follow_redirects=False,
                    trust_env=False,
                ) as client:
                    return await self._fetch_redirects(client, requested)
        except (TimeoutError, httpx.TimeoutException, httpcore.TimeoutException):
            raise FetchError("timeout", "The upstream request timed out") from None
        except (socket.gaierror, OSError):
            raise FetchError("connect_failed", "The upstream connection failed") from None
        except (httpx.NetworkError, httpcore.NetworkError):
            raise FetchError("connect_failed", "The upstream connection failed") from None

    async def _fetch_redirects(
        self, client: httpx.AsyncClient, requested: ValidatedURL
    ) -> FetchedPage:
        current = requested
        visited: set[str] = set()
        redirects = 0

        while True:
            if current.value in visited:
                raise FetchError("too_many_redirects", "The page redirected too many times")
            visited.add(current.value)
            addresses = await self._resolve(current.host)
            pin = addresses[0]
            token = _active_pin.set((current.host, pin))
            try:
                client.cookies.clear()
                request = client.build_request(
                    "GET",
                    current.value,
                    extensions={"astra_pinned_host": current.host, "astra_pinned_ip": pin},
                )
                response = await client.send(request, stream=True)
            finally:
                _active_pin.reset(token)

            if response.status_code in {301, 302, 303, 307, 308}:
                location = response.headers.get("location")
                await response.aclose()
                if not location or redirects >= self.settings.max_redirects:
                    raise FetchError("too_many_redirects", "The page redirected too many times")
                try:
                    current = validate_url_syntax(urljoin(current.value, location), self.settings)
                except URLSecurityError as exc:
                    raise FetchError(exc.code, str(exc)) from None
                redirects += 1
                continue

            if response.status_code != 200:
                status = response.status_code
                await response.aclose()
                raise FetchError(
                    "http_error",
                    f"The upstream server returned HTTP {status}",
                    upstream_status=status,
                )

            content_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type not in {"text/html", "application/xhtml+xml", "text/plain"}:
                await response.aclose()
                raise FetchError("unsupported_content_type", "The response is not supported")
            try:
                body = await self._read_limited(response)
            finally:
                await response.aclose()
            content_header = response.headers.get("content-type", "")
            content_message = Message()
            content_message["content-type"] = content_header
            return FetchedPage(
                requested_url=requested.value,
                final_url=current.value,
                content_type=content_type,
                charset=content_message.get_content_charset(),
                body=body,
                retrieved_at=self.clock(),
            )

    async def _resolve(self, host: str) -> list[str]:
        try:
            result = self.resolver(host)
            if asyncio.iscoroutine(result):
                result = await result
            return validate_resolved_addresses(list(result))
        except URLSecurityError as exc:
            raise FetchError(exc.code, str(exc)) from None
        except (socket.gaierror, OSError):
            raise FetchError("dns_failure", "The upstream host could not be resolved") from None

    async def _read_limited(self, response: httpx.Response) -> bytes:
        declared_size = response.headers.get("content-length")
        if declared_size:
            try:
                if int(declared_size) > self.settings.max_response_bytes:
                    raise FetchError("too_large", "The response exceeds the configured size limit")
            except ValueError:
                pass

        encoding = response.headers.get("content-encoding", "identity").strip().lower()
        decompressor: zlib.Decompress | None = None
        if encoding in {"", "identity"}:
            pass
        elif encoding == "gzip":
            decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        elif encoding == "deflate":
            decompressor = zlib.decompressobj()
        else:
            raise FetchError("unsupported_content_type", "The response encoding is not supported")

        output = bytearray()
        raw_size = 0
        try:
            async for raw_part in response.aiter_raw():
                raw_size += len(raw_part)
                if raw_size > self.settings.max_response_bytes:
                    raise FetchError("too_large", "The response exceeds the configured size limit")
                part = (
                    decompressor.decompress(
                        raw_part, self.settings.max_response_bytes - len(output) + 1
                    )
                    if decompressor
                    else raw_part
                )
                output.extend(part)
                if len(output) > self.settings.max_response_bytes:
                    raise FetchError(
                        "too_large", "The decompressed response exceeds the configured size limit"
                    )
                if decompressor and decompressor.unconsumed_tail:
                    raise FetchError(
                        "too_large", "The decompressed response exceeds the configured size limit"
                    )
            if decompressor:
                output.extend(
                    decompressor.flush(self.settings.max_response_bytes - len(output) + 1)
                )
                if len(output) > self.settings.max_response_bytes:
                    raise FetchError(
                        "too_large", "The decompressed response exceeds the configured size limit"
                    )
        except zlib.error:
            raise FetchError("http_error", "The upstream response could not be decoded") from None
        return bytes(output)
