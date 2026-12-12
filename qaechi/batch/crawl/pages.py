"""What the crawler reads from a page: links, robots meta, and the text that decides "changed".

The change fingerprint is the sha256 of the page's visible text (scripts, styles and hidden
template parts left out, whitespace collapsed), so a page whose only change is a timestamp in a
script, a CSRF token or a rotating attribute is not parsed again.
"""

from __future__ import annotations

import codecs
import hashlib
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import TYPE_CHECKING
from urllib.parse import urljoin, urlsplit, urlunsplit

if TYPE_CHECKING:
    from .spec import LinkRule

SKIP_TEXT = {"script", "style", "noscript", "template", "svg", "head", "title"}
_META_CHARSET = re.compile(rb"""<meta[^>]+charset\s*=\s*["']?\s*([A-Za-z0-9_.:-]+)""", re.I)


@dataclass
class PageInfo:
    links: list[str] = field(default_factory=list)
    noindex: bool = False
    nofollow: bool = False
    text_sha256: str = ""


class _Reader(HTMLParser):
    def __init__(self, base: str, scripted: bool = False) -> None:
        super().__init__(convert_charrefs=True)
        self.base = base
        self.scripted = scripted          # keep script links for the spec's `links` rules
        self.calls: list[str] = []        # href="javascript:..." and onclick values
        self.info = PageInfo()
        self.text: list[str] = []
        self.skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        a = {k.lower(): (v or "") for k, v in attrs}
        if tag == "base" and a.get("href"):
            self.base = urljoin(self.base, a["href"])
        elif tag == "meta" and a.get("name", "").lower() in ("robots", "qaechi-batch"):
            words = {w.strip() for w in a.get("content", "").lower().split(",")}
            self.info.noindex |= bool(words & {"noindex", "none"})
            self.info.nofollow |= bool(words & {"nofollow", "none"})
        followed = "nofollow" not in a.get("rel", "").lower().split()
        href = a.get("href", "").strip() if tag in ("a", "area") else ""
        if href and followed:
            if not href.lower().startswith("javascript:"):
                self.info.links.append(urljoin(self.base, href))
            elif self.scripted:
                self.calls.append(href)
        if self.scripted and followed and a.get("onclick"):
            self.calls.append(a["onclick"])
        if tag in SKIP_TEXT:
            self.skip += 1

    def handle_endtag(self, tag: str) -> None:
        if tag in SKIP_TEXT and self.skip:
            self.skip -= 1

    def handle_data(self, data: str) -> None:
        if not self.skip:
            self.text.append(data)


def decode(body: bytes, content_type: str | None) -> str:
    for bom, name in ((codecs.BOM_UTF8, "utf-8"), (codecs.BOM_UTF16_LE, "utf-16-le"),
                      (codecs.BOM_UTF16_BE, "utf-16-be")):
        if body.startswith(bom):
            return body[len(bom):].decode(name, errors="replace")
    labels = []
    match = re.search(r"charset\s*=\s*\"?([^\s;\"]+)", content_type or "", re.I)
    if match:
        labels.append(match.group(1))
    meta = _META_CHARSET.search(body[:8192])
    if meta:
        labels.append(meta.group(1).decode("ascii", "ignore"))
    for label in labels:
        name = {"euc-kr": "cp949", "ks_c_5601-1987": "cp949", "iso-8859-1": "cp1252"}.get(
            label.lower(), label)
        try:
            return body.decode(name)
        except (LookupError, UnicodeDecodeError):
            continue
    try:
        return body.decode("utf-8")
    except UnicodeDecodeError:
        return body.decode("cp949", errors="replace")


def read_page(body: bytes, url: str, content_type: str | None,
              link_rules: Sequence[LinkRule] = ()) -> PageInfo:
    reader = _Reader(url, scripted=bool(link_rules))
    reader.feed(decode(body, content_type))
    reader.close()
    for call in reader.calls:
        for rule in link_rules:
            for found in rule.rx.finditer(call):
                reader.info.links.append(urljoin(reader.base, rule.expand(found)))
    text = " ".join(" ".join(reader.text).split())
    reader.info.text_sha256 = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return reader.info


def normalize(url: str) -> str | None:
    """One spelling per page: lower-case scheme and host, no default port, no fragment."""
    parts = urlsplit(url.strip())
    if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
        return None
    scheme = parts.scheme.lower()
    host = parts.hostname.lower().rstrip(".")
    if ":" in host:
        host = f"[{host}]"
    port = parts.port
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host += f":{port}"
    return urlunsplit((scheme, host, parts.path or "/", parts.query, ""))


def path_query(url: str) -> str:
    parts = urlsplit(url)
    return parts.path + (f"?{parts.query}" if parts.query else "")


def url_key(url: str) -> str:
    return hashlib.sha1(url.encode("utf-8")).hexdigest()
