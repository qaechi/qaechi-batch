"""What changed since the previous crawl over the same --out.

Every crawl ends by comparing its manifest rows with `_crawl/state.json` (the documents of the
previous crawl) and saving a new state. One JSONL row per difference:

    {"change": "new" | "changed" | "gone", "sourceUrl": ..., "documentId": ..., "docType": ...,
     "source": ..., "sha256": ..., "previousSha256": ..., "reason": ...}

A document is `gone` when the site answered 404 or 410 for it (`reason: status_404`), or when a
complete crawl did not reach it any more (`reason: not_in_crawl`: unlinked, now noindex, or left
out by a rule). A crawl that stopped early (page limit, hosts given up, network errors, 429 or 5xx
answers) is not complete: documents it did not reach are kept in the state unchanged instead of
being reported as gone, so one bad night does not look like a site that emptied.

Use one --out per crawl spec: two specs sharing one --out would see each other's documents as gone.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from .output import Output

if TYPE_CHECKING:
    from .crawler import CrawlStats

STATE = "_crawl/state.json"
STATE_VERSION = 1
INCOMPLETE = {"max_pages", "host_given_up", "network", "dns", "status_429"}


def complete(stats: CrawlStats) -> bool:
    if stats.failed_hosts:
        return False
    return not any(reason in INCOMPLETE or reason.startswith("status_5") for reason in stats.skipped)


class ChangeLog:
    def __init__(self, out: Output) -> None:
        self.out = out
        state = out.get_json(STATE) or {}
        docs = state.get("documents") if state.get("version") == STATE_VERSION else None
        self.previous: dict[str, dict[str, Any]] = docs if isinstance(docs, dict) else {}
        self.state: dict[str, dict[str, Any]] = {}

    def compare(self, rows: list[dict[str, Any]], gone_status: dict[str, int],
                stats: CrawlStats) -> list[dict[str, Any]]:
        now = datetime.now(timezone.utc).isoformat()
        stats.complete = complete(stats)
        found: list[dict[str, Any]] = []
        for row in rows:
            url = row["sourceUrl"]
            entry = {"documentId": row["documentId"], "sha256": row["sha256"], "source": row["source"],
                     "docType": row.get("docType"), "seenAt": now}
            before = self.previous.get(url)
            if before is None:
                stats.new += 1
                found.append(self._row("new", url, entry))
            elif before.get("sha256") != row["sha256"]:
                stats.changed += 1
                found.append(self._row("changed", url, entry, previous=before.get("sha256")))
            else:
                stats.unchanged += 1
            self.state[url] = entry
        for url, before in self.previous.items():
            if url in self.state:
                continue
            if url in gone_status:
                reason = f"status_{gone_status[url]}"
            elif stats.complete:
                reason = "not_in_crawl"
            else:
                self.state[url] = before   # not reached this time: compare again next crawl
                continue
            stats.gone += 1
            found.append(self._row("gone", url, {k: v for k, v in before.items() if k != "sha256"},
                                   previous=before.get("sha256"), reason=reason))
        return found

    @staticmethod
    def _row(change: str, url: str, entry: dict[str, Any], *, previous: str | None = None,
             reason: str | None = None) -> dict[str, Any]:
        row = {"change": change, "sourceUrl": url,
               **{k: v for k, v in entry.items() if k != "seenAt" and v is not None}}
        if previous:
            row["previousSha256"] = previous
        if reason:
            row["reason"] = reason
        return row

    def save(self) -> None:
        body = {"version": STATE_VERSION, "savedAt": datetime.now(timezone.utc).isoformat(),
                "documents": self.state}
        self.out.put(STATE, json.dumps(body, ensure_ascii=False, indent=1).encode(), "application/json")
