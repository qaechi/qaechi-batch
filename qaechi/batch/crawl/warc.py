"""`qaechi-batch import-crawl`: turn a WARC file from another crawler into snapshots and a manifest.

Only `response` records with status 200 are kept: HTML pages, and files whose kind (by URL,
Content-Disposition, Content-Type or content, as in `crawl`) is in the spec's `attachments`. The same scope, rules and defaults as `crawl` apply; without a spec
every host is kept. When a URL appears more than once, the last capture wins.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

from .crawler import HTML_TYPES, Crawler, CrawlStats, Snapshot
from .pages import normalize, read_page, url_key
from .spec import CrawlSpec


def _captures(path: str) -> dict[str, dict[str, Any]]:
    try:
        from warcio.archiveiterator import ArchiveIterator
    except ImportError:
        raise RuntimeError("WARC files need: pip install 'qaechi-batch[crawl]'") from None
    found: dict[str, dict[str, Any]] = {}
    with open(path, "rb") as stream:
        for record in ArchiveIterator(stream):
            if record.rec_type != "response" or record.http_headers is None:
                continue
            if record.http_headers.get_statuscode() != "200":
                continue
            url = normalize(record.rec_headers.get_header("WARC-Target-URI") or "")
            if url is None:
                continue
            found[url] = {
                "body": record.content_stream().read(),
                "contentType": record.http_headers.get_header("Content-Type") or "",
                "contentDisposition": record.http_headers.get_header("Content-Disposition"),
                "etag": record.http_headers.get_header("ETag"),
                "lastModified": record.http_headers.get_header("Last-Modified"),
                "robots": record.http_headers.get_header("X-Robots-Tag"),
                "fetchedAt": record.rec_headers.get_header("WARC-Date")
                or datetime.now(timezone.utc).isoformat(),
            }
    return found


def import_warc(path: str, spec: CrawlSpec, out: str, manifest: str, *,
                source_root: str | None = None, changes: str | None = None) -> CrawlStats:
    crawler = Crawler(spec, out, source_root=source_root)
    try:
        for url, cap in sorted(_captures(path).items()):
            if crawler.stats.pages + crawler.stats.attachments >= spec.scope.max_pages:
                crawler.stats.skip("max_pages")
                break
            ext = crawler.attachment_ext(url)
            host = url.split("/", 3)[2].lower()
            # As in `crawl`: files linked from the site are kept from any path of its hosts.
            on_host = not crawler.hosts or urlsplit(url).hostname in crawler.hosts
            if not (crawler.in_scope(url) or (crawler.is_file(url) and on_host)):
                crawler.stats.skip("scope")
                continue
            mime = cap["contentType"].split(";", 1)[0].strip().lower()
            meta = {"url": url, "finalUrl": url, "status": 200, "fetchedAt": cap["fetchedAt"],
                    "etag": cap["etag"], "lastModified": cap["lastModified"],
                    "contentType": cap["contentType"], "contentDisposition": cap["contentDisposition"],
                    "robots": cap["robots"],
                    "bodySha256": hashlib.sha256(cap["body"]).hexdigest(), "from": "warc"}
            snap = Snapshot(url, url, cap["body"], cap["contentType"], meta, True)
            if mime in HTML_TYPES and not crawler.in_scope(url):
                crawler.stats.skip("content_type")  # an error page served for a missing file
            elif mime in HTML_TYPES:
                info = read_page(snap.body, url, snap.content_type, spec.links)
                tag = (cap["robots"] or "").lower()
                rel = f"{host}/{url_key(url)}.html"
                crawler._save(snap, rel, info.text_sha256)
                if info.noindex or "noindex" in tag:
                    crawler.stats.noindex += 1
                elif crawler._row(url, rel, info.text_sha256):
                    crawler.stats.pages += 1
            else:
                crawler._keep_file(url, snap, ext)
        crawler.write_manifest(manifest)
        crawler.compare(changes)
        return crawler.stats
    finally:
        crawler.close()


def stats_text(stats: CrawlStats) -> str:
    skipped = ", ".join(f"{k} {v}" for k, v in sorted(stats.skipped.items())) or "none"
    lines = [f"{stats.pages} page(s) and {stats.attachments} attachment(s) in the manifest",
             f"{stats.fetched} request(s), {stats.not_modified} not modified, {stats.noindex} noindex",
             f"left out: {skipped}",
             f"since the last crawl: {stats.new} new, {stats.changed} changed, {stats.gone} gone, "
             f"{stats.unchanged} unchanged"]
    if not stats.complete:
        lines.append("the crawl stopped early: documents it did not reach are not reported as gone")
    if stats.failed_hosts:
        lines.append("hosts given up: " + ", ".join(stats.failed_hosts))
    return "\n".join(lines)


def stats_json(stats: CrawlStats) -> str:
    return json.dumps(stats.to_json(), indent=2)
