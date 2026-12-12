"""`qaechi-batch crawl`: fetch a site into the source store and write a manifest for `run`.

The crawler is only the step before a run. It saves each page as it was received
({out}/{host}/{sha1(url)}.html next to a .meta.json with the response headers), saves linked
attachments the same way, and writes one manifest row per document:

    {"documentId": <sha1 of the URL>, "source": <snapshot>, "sourceUrl": <URL>,
     "sourceKind": <host>, "docType": <rule>, "sha256": <fingerprint>}

The fingerprint is the hash of the visible text for pages and of the bytes for attachments, so
an incremental run sends again only the documents whose content changed. A crawl over the same
--out asks with If-None-Match / If-Modified-Since and keeps the stored copy on 304.

Links written as script calls are followed through the spec's `links` rules, and links that
download a file without its extension in the URL (`downloads`) are kept when the response turns
out to be one of the `attachments` kinds (kinds.py).

Each crawl compares its documents with the previous crawl over the same --out
(`_crawl/state.json`) and reports what is new, changed and gone (changes.py).

Politeness: robots.txt (with Crawl-delay), one request per second per host by default,
Retry-After on 429 and 503, a host is given up after repeated failures, and `noindex` /
`nofollow` in a page's robots meta or X-Robots-Tag are honoured. Logs carry the URL, status,
size and time, never page content.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import re
import time
import urllib.robotparser
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

from qaechi.contracts.models import to_camel

from .. import __version__
from ..manifest import relative_source
from .changes import ChangeLog
from .kinds import file_extension
from .net import Fetched, Fetcher, FetchError, retry_after
from .output import Output, write_text
from .pages import normalize, path_query, read_page, url_key
from .spec import CrawlSpec

log = logging.getLogger("qaechi.batch.crawl")

HTML_TYPES = ("text/html", "application/xhtml+xml")
HOST_FAILURE_LIMIT = 5
RETRIES = 2
MAX_SITEMAPS = 50
MAX_SITEMAP_BYTES = 50 * 1024 * 1024


@dataclass
class CrawlStats:
    pages: int = 0                # pages in the manifest
    attachments: int = 0          # attachments in the manifest
    not_modified: int = 0         # 304: stored copy kept
    fetched: int = 0              # requests made
    noindex: int = 0
    skipped: dict[str, int] = field(default_factory=dict)   # reason -> count
    failed_hosts: list[str] = field(default_factory=list)
    new: int = 0                  # compared with the previous crawl over the same --out
    changed: int = 0
    unchanged: int = 0
    gone: int = 0
    complete: bool = True         # False: not-found documents are not reported as gone

    def skip(self, reason: str) -> None:
        self.skipped[reason] = self.skipped.get(reason, 0) + 1

    def to_json(self) -> dict[str, Any]:
        return {to_camel(k): v for k, v in asdict(self).items()}


@dataclass
class Snapshot:
    url: str
    final_url: str
    body: bytes
    content_type: str
    meta: dict[str, Any]
    changed: bool
    ext: str | None = None        # the stored kind, for a download answered with 304


class Crawler:
    def __init__(self, spec: CrawlSpec, out: str, *, source_root: str | None = None,
                 fetcher: Fetcher | None = None) -> None:
        self.spec = spec
        self.out = Output(out)
        self.source_root = source_root
        f = spec.fetch
        self.user_agent = f.user_agent.replace("{version}", __version__)
        self.fetcher = fetcher or Fetcher(
            user_agent=self.user_agent, timeout=f.timeout_seconds, allow_private=f.allow_private_networks,
            max_bytes=f.max_bytes, max_redirects=f.max_redirects, min_interval=1.0 / f.per_host_rps)
        self.hosts = set(spec.scope.hosts)
        self.include = [re.compile(p) for p in spec.scope.include]
        self.exclude = [re.compile(p) for p in spec.scope.exclude]
        self.rules = [(re.compile(r.match), r) for r in spec.rules]
        self.downloads = [re.compile(p) for p in spec.downloads]
        self.robots: dict[str, urllib.robotparser.RobotFileParser | None] = {}
        self.unreachable: dict[str, str] = {}   # origin -> why its robots.txt could not be read
        self.failures: dict[str, int] = {}
        self.stats = CrawlStats()
        self.rows: list[dict[str, Any]] = []
        self.gone_status: dict[str, int] = {}   # URL -> 404 or 410 on this crawl

    # -- scope ---------------------------------------------------------------------------------
    def in_scope(self, url: str) -> bool:
        host = (urlsplit(url).hostname or "").lower()
        if self.hosts and host not in self.hosts:
            return False
        pq = path_query(url)
        if self.include and not any(p.search(pq) for p in self.include):
            return False
        return not any(p.search(pq) for p in self.exclude)

    def attachment_ext(self, url: str) -> str | None:
        path = urlsplit(url).path.lower()
        return next((ext for ext in self.spec.attachments if path.endswith(ext)), None)

    def is_download(self, url: str) -> bool:
        """A link to a file whose kind only the response tells (no extension in the URL)."""
        pq = path_query(url)
        return any(p.search(pq) for p in self.downloads)

    def is_file(self, url: str) -> bool:
        return self.attachment_ext(url) is not None or self.is_download(url)

    # -- robots.txt ----------------------------------------------------------------------------
    def allowed(self, url: str) -> bool:
        if not self.spec.fetch.respect_robots:
            return True
        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        if origin not in self.robots:
            self.robots[origin] = self._load_robots(origin)
        rp = self.robots[origin]
        return True if rp is None else rp.can_fetch(self.user_agent, url)

    def _load_robots(self, origin: str) -> urllib.robotparser.RobotFileParser | None:
        rp = urllib.robotparser.RobotFileParser(origin + "/robots.txt")
        try:
            got = self.fetcher.get(origin + "/robots.txt", allow_host=self.hosts.__contains__)
        except FetchError as exc:
            log.warning("robots.txt of %s not read (%s): not crawling it", origin, exc.reason)
            self.unreachable[origin] = exc.reason
            rp.disallow_all = True
            return rp
        self.stats.fetched += 1
        if got.status >= 500:
            rp.disallow_all = True  # RFC 9309: an unreachable robots.txt means no crawling
        elif got.status >= 400:
            return None  # no robots.txt: everything allowed
        else:
            rp.parse(got.body.decode("utf-8", errors="replace").splitlines())
            delay = rp.crawl_delay(self.user_agent)
            if delay:
                host = (urlsplit(origin).hostname or "").lower()
                self.fetcher.delay[host] = min(float(delay), 60.0)
        return rp

    # -- fetching ------------------------------------------------------------------------------
    def _fetch(self, url: str, headers: dict[str, str] | None = None) -> Fetched | None:
        host = (urlsplit(url).hostname or "").lower()
        if self.failures.get(host, 0) >= HOST_FAILURE_LIMIT:
            self.stats.skip("host_given_up")
            return None
        for attempt in range(RETRIES + 1):
            started = time.monotonic()
            try:
                got = self.fetcher.get(url, headers, allow_host=self.hosts.__contains__)
            except FetchError as exc:
                log.warning("crawl %s: %s", url, exc)
                self.stats.skip(exc.reason)
                if exc.reason in ("network", "dns"):
                    self._failed(host)
                return None
            self.stats.fetched += 1
            log.info("crawl %s %d %d bytes %.2fs", got.final_url, got.status, len(got.body),
                     time.monotonic() - started)
            if got.status in (429, 503) and attempt < RETRIES:
                wait = retry_after(got.headers.get("retry-after")) or 30.0
                self.fetcher.pause(host, wait)
                continue
            if got.status >= 500:
                self._failed(host)
            else:
                self.failures[host] = 0
            return got
        return None

    def _failed(self, host: str) -> None:
        self.failures[host] = self.failures.get(host, 0) + 1
        if self.failures[host] == HOST_FAILURE_LIMIT:
            log.warning("crawl: giving up on %s after %d failures in a row", host, HOST_FAILURE_LIMIT)
            self.stats.failed_hosts.append(host)

    def snapshot(self, url: str, ext: str | None) -> Snapshot | None:
        """Fetch a URL, asking with the stored copy's validators. ext None: a download whose
        kind an earlier crawl recorded in {host}/{key}.meta.json, if any."""
        host = (urlsplit(url).hostname or "").lower()
        if ext is None:
            pointer = self.out.get_json(f"{host}/{url_key(url)}.meta.json") or {}
            ext = pointer.get("ext") if isinstance(pointer.get("ext"), str) else None
            old = pointer if ext else None
        else:
            old = self.out.get_json(f"{host}/{url_key(url)}{ext}.meta.json")
        rel = f"{host}/{url_key(url)}{ext or ''}"
        headers = {}
        if old and old.get("etag"):
            headers["If-None-Match"] = old["etag"]
        if old and old.get("lastModified"):
            headers["If-Modified-Since"] = old["lastModified"]
        got = self._fetch(url, headers)
        if got is None:
            return None
        if got.status == 304 and old is not None:
            body = self.out.get(rel)
            if body is not None:
                self.stats.not_modified += 1
                return Snapshot(url, old.get("finalUrl", url), body, old.get("contentType", ""), old,
                                False, ext)
        if got.status != 200:
            self.stats.skip(f"status_{got.status}")
            if got.status in (404, 410):
                self.gone_status[url] = got.status
            return None
        meta = {"url": url, "finalUrl": got.final_url, "status": got.status,
                "fetchedAt": datetime.now(timezone.utc).isoformat(),
                "etag": got.headers.get("etag"), "lastModified": got.headers.get("last-modified"),
                "contentType": got.headers.get("content-type", ""),
                "contentDisposition": got.headers.get("content-disposition"),
                "robots": got.headers.get("x-robots-tag"),
                "bodySha256": hashlib.sha256(got.body).hexdigest()}
        return Snapshot(url, got.final_url, got.body, meta["contentType"], meta, True)

    def _save(self, snap: Snapshot, rel: str, fingerprint: str) -> None:
        if snap.changed:
            snap.meta["fingerprint"] = fingerprint
            self.out.put(rel, snap.body, snap.content_type or "application/octet-stream")
            self.out.put(rel + ".meta.json", json.dumps(snap.meta, ensure_ascii=False, indent=1).encode(),
                         "application/json")

    # -- manifest ------------------------------------------------------------------------------
    def _row(self, url: str, rel: str, fingerprint: str) -> bool:
        rule = next((r for rx, r in self.rules if rx.search(path_query(url))), None)
        if rule is not None and rule.skip:
            self.stats.skip("rule")
            return False
        values: dict[str, Any] = {**self.spec.defaults.values(), **(rule.values() if rule else {})}
        location = self.out.location(rel)
        source = relative_source(location, self.source_root) if self.source_root else location
        row: dict[str, Any] = {"documentId": url_key(url), "source": source, "sourceUrl": url,
                               "sourceKind": (urlsplit(url).hostname or "").lower()}
        for key, value in values.items():
            row[to_camel(key)] = ([f.model_dump(mode="json", by_alias=True) for f in value]
                                  if key == "fields" else value)
        row["sha256"] = fingerprint
        self.rows.append(row)
        return True

    # -- the crawl -----------------------------------------------------------------------------
    def run(self) -> CrawlStats:
        queue: deque[tuple[str, int, bool]] = deque()
        seen: set[str] = set()

        def add(raw: str, depth: int) -> None:
            url = normalize(raw)
            if url is None or url in seen:
                return
            attachment = self.is_file(url)
            if not (self.in_scope(url) or (attachment and urlsplit(url).hostname in self.hosts)):
                return
            seen.add(url)
            queue.append((url, depth, attachment))

        for seed in self.spec.seeds:
            add(seed, 0)
        for url in self._sitemap_urls():
            add(url, 0)

        limit = self.spec.scope.max_pages
        while queue and self.stats.pages + self.stats.attachments < limit:
            url, depth, attachment = queue.popleft()
            if not self.allowed(url):
                parts = urlsplit(url)
                self.stats.skip(self.unreachable.get(f"{parts.scheme}://{parts.netloc}", "robots"))
                continue
            if attachment:
                self._attachment(url)
                continue
            links = self._page(url)
            if depth < self.spec.scope.max_depth:
                for link in links:
                    add(link, depth + 1)
        if queue:
            self.stats.skip("max_pages")
        return self.stats

    def _page(self, url: str) -> list[str]:
        snap = self.snapshot(url, ".html")
        if snap is None:
            return []
        mime = snap.content_type.split(";", 1)[0].strip().lower()
        if mime not in HTML_TYPES:
            self._keep_file(url, snap, None)
            return []
        info = read_page(snap.body, snap.final_url, snap.content_type, self.spec.links)
        tag = (snap.meta.get("robots") or "").lower()
        noindex = info.noindex or "noindex" in tag or "none" in tag
        nofollow = info.nofollow or "nofollow" in tag or "none" in tag
        rel = f"{(urlsplit(url).hostname or '').lower()}/{url_key(url)}.html"
        self._save(snap, rel, info.text_sha256)
        if noindex:
            self.stats.noindex += 1
        elif self._row(url, rel, info.text_sha256):
            self.stats.pages += 1
        return [] if nofollow else info.links

    def _attachment(self, url: str) -> None:
        ext = self.attachment_ext(url)
        snap = self.snapshot(url, ext)
        if snap is None:
            return
        if snap.content_type.split(";", 1)[0].strip().lower() in HTML_TYPES:
            self.stats.skip("content_type")  # an error page served for a missing file
            return
        self._keep_file(url, snap, ext)

    def _keep_file(self, url: str, snap: Snapshot, ext: str | None) -> None:
        """Keep a downloaded file if its kind is one of the spec's attachments."""
        ext = ext or snap.ext or file_extension(snap.final_url, snap.content_type,
                                                snap.meta.get("contentDisposition"), snap.body)
        if ext not in self.spec.attachments:
            self.stats.skip("content_type")
            return
        self._keep_attachment(url, snap, ext)

    def _keep_attachment(self, url: str, snap: Snapshot, ext: str) -> None:
        key = f"{(urlsplit(url).hostname or '').lower()}/{url_key(url)}"
        rel = key + ext
        fingerprint = hashlib.sha256(snap.body).hexdigest()
        self._save(snap, rel, fingerprint)
        if snap.changed and self.attachment_ext(url) != ext:
            # The URL does not name the kind: remember it so the next crawl can ask with
            # If-None-Match and find the stored copy.
            self.out.put(key + ".meta.json",
                         json.dumps({**snap.meta, "ext": ext}, ensure_ascii=False, indent=1).encode(),
                         "application/json")
        if self._row(url, rel, fingerprint):
            self.stats.attachments += 1

    # -- sitemaps ------------------------------------------------------------------------------
    def _sitemap_urls(self) -> list[str]:
        try:
            from defusedxml import ElementTree
        except ImportError:
            if self.spec.sitemaps:
                raise RuntimeError("sitemaps need: pip install 'qaechi-batch[crawl]'") from None
            return []
        found: list[str] = []
        todo = deque(self.spec.sitemaps)
        done = 0
        while todo and done < MAX_SITEMAPS:
            url = normalize(todo.popleft())
            done += 1
            if url is None or urlsplit(url).hostname not in self.hosts or not self.allowed(url):
                self.stats.skip("sitemap_scope")
                continue
            got = self._fetch(url)
            if got is None or got.status != 200:
                continue
            body = got.body
            if body[:2] == b"\x1f\x8b":
                body = gzip.GzipFile(fileobj=io.BytesIO(body)).read(MAX_SITEMAP_BYTES + 1)
                if len(body) > MAX_SITEMAP_BYTES:
                    self.stats.skip("too_large")
                    continue
            try:
                root = ElementTree.fromstring(body)
            except Exception:  # noqa: BLE001 - defusedxml refusals and broken XML alike
                self.stats.skip("sitemap_invalid")
                continue
            locs = [el.text.strip() for el in root.iter() if el.tag.endswith("loc") and el.text]
            if root.tag.endswith("sitemapindex"):
                todo.extend(locs)
            else:
                found.extend(locs)
        return found

    # -- results -------------------------------------------------------------------------------
    def write_manifest(self, uri: str) -> None:
        text = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in self.rows)
        write_text(uri, text, "application/x-ndjson")

    def compare(self, changes: str | None = None) -> list[dict[str, Any]]:
        """Compare with the previous crawl over the same --out, save the new state, and write
        the changes (new, changed, gone) as JSONL when a URI is given."""
        log_ = ChangeLog(self.out)
        found = log_.compare(self.rows, self.gone_status, self.stats)
        log_.save()
        if changes:
            write_text(changes, "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in found),
                       "application/x-ndjson")
        return found

    def close(self) -> None:
        self.fetcher.close()


def crawl(spec: CrawlSpec, out: str, manifest: str, *, source_root: str | None = None,
          changes: str | None = None) -> CrawlStats:
    if not spec.seeds and not spec.sitemaps:
        raise ValueError("crawl spec: give at least one seed or sitemap")
    crawler = Crawler(spec, out, source_root=source_root)
    try:
        stats = crawler.run()
        crawler.write_manifest(manifest)
        crawler.compare(changes)
        return stats
    finally:
        crawler.close()
