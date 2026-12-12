"""crawl.yaml: where to start, what stays in scope, and how politely to fetch.

    seeds: [https://www.example.go.kr/notice/list]
    sitemaps: [https://www.example.go.kr/sitemap.xml]
    scope:
      hosts: [www.example.go.kr]          # never leaves these hosts (default: the seeds' hosts)
      include: ["^/notice/"]              # regular expressions on path?query; empty = everything
      exclude: ["/print/"]
      maxDepth: 3
      maxPages: 5000
    attachments: [.pdf, .xlsx, .pptx, .docx, .hwpx]   # the default
    downloads: ["(?i)file_?down", "(?i)download\\.(do|php|jsp|aspx?)"]   # the default
    links:
      - match: "fn_view\\('(\\d+)'\\)"           # in href="javascript:..." and onclick
        url: "/notice/view?id={1}"
    defaults: {docType: page}
    rules:
      - match: "^/notice/view"
        docType: notice
    fetch:
      perHostRps: 1
      timeoutSeconds: 30
      userAgent: "qaechi-batch/{version} (+https://intranet.example.com/contact)"
      respectRobots: true                 # may be false only with allowPrivateNetworks
      allowPrivateNetworks: false
"""

from __future__ import annotations

import os
import re
from functools import cached_property
from typing import Any
from urllib.parse import quote, urlsplit

from pydantic import Field, field_validator, model_validator

from ..models import Defaults, Strict, read_spec_file

# .hwpx needs qaechi-parser 2.10.0 or later on the workers.
DEFAULT_ATTACHMENTS = (".pdf", ".xlsx", ".pptx", ".docx", ".hwpx")
# Links that download a file without its extension in the URL (eGovFramework FileDown.do and
# the like). The kind comes from the response (kinds.py); only kinds in `attachments` are kept.
DEFAULT_DOWNLOADS = (r"(?i)file_?down", r"(?i)download\.(do|php|jsp|aspx?)")
_PLACEHOLDER = re.compile(r"\{(\w+)\}")


def _regex(pattern: str) -> str:
    try:
        re.compile(pattern)
    except re.error as exc:
        raise ValueError(f"not a regular expression: {pattern!r} ({exc})") from exc
    return pattern


class Scope(Strict):
    hosts: list[str] = Field(default_factory=list)
    include: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    max_depth: int = Field(default=3, ge=0, le=50)
    max_pages: int = Field(default=5000, ge=1, le=1_000_000)

    @field_validator("include", "exclude")
    @classmethod
    def _compiles(cls, patterns: list[str]) -> list[str]:
        for p in patterns:
            try:
                re.compile(p)
            except re.error as exc:
                raise ValueError(f"not a regular expression: {p!r} ({exc})") from exc
        return patterns

    @field_validator("hosts")
    @classmethod
    def _lower(cls, hosts: list[str]) -> list[str]:
        return [h.strip().lower().rstrip(".") for h in hosts if h.strip()]


class CrawlRule(Defaults):
    """Pages whose path?query matches `match` (a regular expression) get these fields.
    The first matching rule wins; `skip: true` keeps matching pages out of the manifest
    (they are still followed for links)."""

    match: str = Field(min_length=1)
    skip: bool = False

    @field_validator("match")
    @classmethod
    def _compiles(cls, pattern: str) -> str:
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError(f"not a regular expression: {pattern!r} ({exc})") from exc
        return pattern

    def values(self) -> dict[str, Any]:
        return {k: v for k, v in super().values().items() if k not in ("match", "skip")}


class LinkRule(Strict):
    """A link written as a script call: `href="javascript:fn_view('123')"` or
    `onclick="goView(123)"`. Where `match` (a regular expression) is found in such an attribute,
    `url` with its {1}, {2} or {name} groups filled in is followed like an ordinary link. The
    script itself is never run."""

    match: str = Field(min_length=1)
    url: str = Field(min_length=1, max_length=2000)

    @model_validator(mode="after")
    def _groups(self) -> LinkRule:
        rx = re.compile(_regex(self.match))
        for name in _PLACEHOLDER.findall(self.url):
            ok = int(name) <= rx.groups if name.isdigit() else name in rx.groupindex
            if not ok or name == "0":
                raise ValueError(f"url {self.url!r}: {{{name}}} is not a group of {self.match!r}")
        return self

    @cached_property
    def rx(self) -> re.Pattern[str]:
        return re.compile(self.match)

    def expand(self, found: re.Match[str]) -> str:
        def fill(m: re.Match[str]) -> str:
            key = m.group(1)
            value = found.group(int(key) if key.isdigit() else key) or ""
            return quote(value, safe="-_.~")
        return _PLACEHOLDER.sub(fill, self.url)


class FetchSpec(Strict):
    per_host_rps: float = Field(default=1.0, gt=0, le=10)
    timeout_seconds: float = Field(default=30.0, gt=0, le=300)
    user_agent: str = Field(default="qaechi-batch/{version}", min_length=1, max_length=300)
    respect_robots: bool = True
    allow_private_networks: bool = False
    max_bytes: int = Field(default=50 * 1024 * 1024, ge=1024, le=1024 * 1024 * 1024)
    max_redirects: int = Field(default=5, ge=0, le=10)

    @model_validator(mode="after")
    def _robots_only_off_inside(self) -> FetchSpec:
        if not self.respect_robots and not self.allow_private_networks:
            raise ValueError("respectRobots: false is allowed only with allowPrivateNetworks: true "
                             "(an intranet crawl)")
        return self


class CrawlSpec(Strict):
    seeds: list[str] = Field(default_factory=list)
    sitemaps: list[str] = Field(default_factory=list)
    scope: Scope = Field(default_factory=Scope)
    attachments: list[str] = Field(default_factory=lambda: list(DEFAULT_ATTACHMENTS))
    downloads: list[str] = Field(default_factory=lambda: list(DEFAULT_DOWNLOADS))
    links: list[LinkRule] = Field(default_factory=list, max_length=100)
    defaults: Defaults = Field(default_factory=Defaults)
    rules: list[CrawlRule] = Field(default_factory=list)
    fetch: FetchSpec = Field(default_factory=FetchSpec)

    @field_validator("seeds", "sitemaps")
    @classmethod
    def _http(cls, urls: list[str]) -> list[str]:
        for url in urls:
            parts = urlsplit(url)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise ValueError(f"not an http(s) URL: {url}")
        return urls

    @field_validator("downloads")
    @classmethod
    def _download_patterns(cls, patterns: list[str]) -> list[str]:
        return [_regex(p) for p in patterns]

    @field_validator("attachments")
    @classmethod
    def _extensions(cls, exts: list[str]) -> list[str]:
        out = []
        for ext in exts:
            ext = ext.strip().lower()
            ext = ext if ext.startswith(".") else f".{ext}"
            if ext in (".html", ".htm") or not re.fullmatch(r"\.[a-z0-9]{1,10}", ext):
                raise ValueError(f"not an attachment extension: {ext}")
            out.append(ext)
        return out

    @model_validator(mode="after")
    def _hosts(self) -> CrawlSpec:
        # Without hosts the crawl stays on the seeds' hosts. (import-crawl: empty = every host.)
        if not self.scope.hosts:
            self.scope.hosts = sorted({(urlsplit(u).hostname or "").lower()
                                       for u in self.seeds + self.sitemaps})
        return self


def load_crawl_spec(path: str | os.PathLike[str]) -> CrawlSpec:
    """Read crawl.yaml (or .json)."""
    return CrawlSpec.model_validate(read_spec_file(path) or {})
