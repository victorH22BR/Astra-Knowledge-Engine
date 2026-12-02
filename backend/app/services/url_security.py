from __future__ import annotations

import asyncio
import ipaddress
import re
import socket
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from app.core.config import Settings

BLOCKED_HOSTS = {
    "backend",
    "gateway.docker.internal",
    "host.docker.internal",
    "qdrant",
}
BLOCKED_SUFFIXES = (".localhost", ".local", ".internal", ".lan", ".home.arpa")
TRACKING_PARAMETERS = {"fbclid", "gclid"}


class URLSecurityError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        message = "URL is not allowed" if code == "blocked_url" else "URL is invalid"
        super().__init__(message)


@dataclass(frozen=True)
class ValidatedURL:
    value: str
    scheme: str
    host: str
    port: int


def _is_ip_literal(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        pass
    try:
        socket.inet_aton(host)
        return True
    except OSError:
        return False


def validate_url_syntax(url: str, settings: Settings) -> ValidatedURL:
    if (
        not isinstance(url, str)
        or not url
        or len(url) > settings.max_url_length
        or any(ord(char) <= 0x20 or ord(char) == 0x7F for char in url)
    ):
        raise URLSecurityError("invalid_url")
    try:
        parts = urlsplit(url)
        scheme = parts.scheme.lower()
        host_value = parts.hostname
        port_value = parts.port
    except (ValueError, UnicodeError):
        raise URLSecurityError("invalid_url") from None

    if scheme not in {"http", "https"} or not parts.netloc or not host_value:
        raise URLSecurityError("blocked_url")
    if "@" in parts.netloc or parts.username is not None or parts.password is not None:
        raise URLSecurityError("blocked_url")

    try:
        host = host_value.rstrip(".").encode("idna").decode("ascii").lower()
    except UnicodeError:
        raise URLSecurityError("invalid_url") from None
    if not host or _is_ip_literal(host):
        raise URLSecurityError("blocked_url")
    if len(host) > 253 or any(
        not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
        for label in host.split(".")
    ):
        raise URLSecurityError("invalid_url")
    if (
        "." not in host
        or host in BLOCKED_HOSTS
        or any(host.endswith(suffix) for suffix in BLOCKED_SUFFIXES)
    ):
        raise URLSecurityError("blocked_url")

    port = port_value if port_value is not None else (443 if scheme == "https" else 80)
    if port not in settings.allowed_ports:
        raise URLSecurityError("blocked_url")

    netloc = host
    if port_value is not None and not (
        (scheme == "http" and port == 80) or (scheme == "https" and port == 443)
    ):
        netloc = f"{netloc}:{port}"
    value = urlunsplit((scheme, netloc, parts.path or "/", parts.query, ""))
    return ValidatedURL(value=value, scheme=scheme, host=host, port=port)


def normalize_url(url: str, settings: Settings) -> str:
    validated = validate_url_syntax(url, settings)
    parts = urlsplit(validated.value)
    path = "" if parts.path == "/" else parts.path
    query = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if not key.lower().startswith("utm_") and key.lower() not in TRACKING_PARAMETERS
    ]
    query.sort(key=lambda item: (item[0], item[1]))
    return urlunsplit(
        (
            validated.scheme,
            urlsplit(validated.value).netloc,
            path,
            urlencode(query, doseq=True),
            "",
        )
    )


def validate_canonical_url(
    canonical_url: str | None, final_url: str, settings: Settings
) -> str | None:
    if not canonical_url:
        return None
    try:
        canonical = validate_url_syntax(canonical_url, settings)
        final = validate_url_syntax(final_url, settings)
    except URLSecurityError:
        return None
    if canonical.host != final.host:
        return None
    return canonical.value


async def resolve_host(host: str) -> list[str]:
    records = await asyncio.to_thread(socket.getaddrinfo, host, None, 0, socket.SOCK_STREAM)
    return list(dict.fromkeys(record[4][0] for record in records))


def validate_resolved_addresses(addresses: list[str]) -> list[str]:
    if not addresses:
        raise URLSecurityError("dns_failure")
    parsed: list[str] = []
    try:
        for address in addresses:
            ip = ipaddress.ip_address(address)
            if (
                not ip.is_global
                or ip.is_multicast
                or ip.is_unspecified
                or ip.is_loopback
                or ip.is_link_local
                or ip.is_private
                or ip.is_reserved
            ):
                raise URLSecurityError("blocked_url")
            if ip.compressed not in parsed:
                parsed.append(ip.compressed)
    except ValueError:
        raise URLSecurityError("blocked_url") from None
    return parsed
