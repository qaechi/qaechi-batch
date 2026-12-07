"""Fetching with guard rails: http(s) only, no private or metadata addresses, per-host pacing.

Every request, and every redirect, resolves the host first and refuses loopback, private,
link-local, multicast and reserved addresses (allowPrivateNetworks allows private and loopback
for intranet crawls; link-local, which holds cloud metadata endpoints, stays refused). The
connection then goes to the address that was checked, with the host name kept for the Host
header and TLS, so a DNS answer that changes between the check and the connect cannot steer
the request elsewhere. Proxy settings from the environment are not used.
"""

from __future__ import annotations

import email.utils
import ipaddress
import logging
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

log = logging.getLogger("qaechi.batch.crawl")

# Cloud metadata endpoints that are not link-local (AWS IPv6, Alibaba).
ALWAYS_BLOCKED = (ipaddress.ip_network("fd00:ec2::254/128"),
                  ipaddress.ip_network("100.100.100.200/32"))
MAX_RETRY_AFTER = 300.0


class FetchError(Exception):
    """A URL that was not fetched: blocked, too large, too many redirects, network error."""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason


def address_allowed(ip: ipaddress.IPv4Address | ipaddress.IPv6Address, allow_private: bool) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if any(ip in net for net in ALWAYS_BLOCKED):
        return False
    if ip.is_link_local or ip.is_multicast or ip.is_unspecified or ip.is_reserved:
        return False
    if ip.is_global:
        return True
    return allow_private and (ip.is_private or ip.is_loopback)


def resolve(host: str, port: int, allow_private: bool) -> str:
    """The address to connect to. Every address the name resolves to must be allowed."""
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise FetchError("dns", f"cannot resolve {host}: {exc}") from None
    addresses = list(dict.fromkeys(info[4][0] for info in infos))
    if not addresses:
        raise FetchError("dns", f"cannot resolve {host}")
    for address in addresses:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
        if not address_allowed(ip, allow_private):
            raise FetchError("blocked", f"{host} resolves to {ip}, a non-public address")
    return addresses[0]


@dataclass
class Fetched:
    url: str                 # the URL asked for
    final_url: str           # after redirects
    status: int
    headers: httpx.Headers
    body: bytes


def retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        seconds = float(value)
    except ValueError:
        parsed = email.utils.parsedate_to_datetime(value) if value else None
        if parsed is None:
            return None
        seconds = parsed.timestamp() - time.time()
    return max(0.0, min(seconds, MAX_RETRY_AFTER))


class Fetcher:
    def __init__(self, *, user_agent: str, timeout: float, allow_private: bool, max_bytes: int,
                 max_redirects: int, min_interval: float,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.allow_private, self.max_bytes, self.max_redirects = allow_private, max_bytes, max_redirects
        self.min_interval = min_interval
        self.delay: dict[str, float] = {}        # host -> seconds between requests (Crawl-delay)
        self._next: dict[str, float] = {}        # host -> earliest next request
        self._clock, self._sleep = clock, sleep
        self.requests = 0
        self.client = httpx.Client(timeout=timeout, follow_redirects=False, trust_env=False,
                                   headers={"User-Agent": user_agent})

    def close(self) -> None:
        self.client.close()

    def pause(self, host: str, seconds: float) -> None:
        self._next[host] = max(self._next.get(host, 0.0), self._clock() + seconds)

    def _wait(self, host: str) -> None:
        now = self._clock()
        at = self._next.get(host, now)
        if at > now:
            self._sleep(at - now)
        self._next[host] = max(at, now) + max(self.min_interval, self.delay.get(host, 0.0))

    def get(self, url: str, headers: dict[str, str] | None = None,
            allow_host: Callable[[str], bool] | None = None) -> Fetched:
        current = url
        for _ in range(self.max_redirects + 1):
            parts = urlsplit(current)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise FetchError("scheme", f"not an http(s) URL: {current}")
            host = parts.hostname.lower()
            if allow_host is not None and not allow_host(host):
                raise FetchError("scope", f"redirect leaves the crawl scope: {current}")
            port = parts.port or (443 if parts.scheme == "https" else 80)
            address = resolve(host, port, self.allow_private)
            netloc = f"[{address}]" if ":" in address else address
            if parts.port:
                netloc += f":{parts.port}"
            pinned = urlunsplit((parts.scheme, netloc, parts.path or "/", parts.query, ""))
            send = {"Host": parts.netloc.rsplit("@", 1)[-1], **(headers or {})}
            extensions: dict[str, Any] = {"sni_hostname": host} if parts.scheme == "https" else {}
            self._wait(host)
            self.requests += 1
            try:
                with self.client.stream("GET", pinned, headers=send, extensions=extensions) as resp:
                    if resp.is_redirect and "location" in resp.headers:
                        current = urljoin(current, resp.headers["location"])
                        continue
                    size = int(resp.headers.get("content-length") or 0)
                    if size > self.max_bytes:
                        raise FetchError("too_large", f"{current}: {size} bytes")
                    body = bytearray()
                    for chunk in resp.iter_bytes():
                        body += chunk
                        if len(body) > self.max_bytes:
                            raise FetchError("too_large", f"{current}: over {self.max_bytes} bytes")
                    return Fetched(url, current, resp.status_code, resp.headers, bytes(body))
            except httpx.HTTPError as exc:
                raise FetchError("network", f"{current}: {type(exc).__name__}: {exc}") from None
        raise FetchError("redirects", f"{url}: more than {self.max_redirects} redirects")
