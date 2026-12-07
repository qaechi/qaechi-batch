"""Web pages into a run: `qaechi-batch crawl` and `qaechi-batch import-crawl`.

The parser never fetches URLs. These commands save pages and attachments to the source store
and write a manifest, then `qaechi-batch submit` runs it like any other.
"""

from .crawler import Crawler, CrawlStats, crawl
from .spec import CrawlSpec, load_crawl_spec
from .warc import import_warc, stats_json, stats_text

__all__ = ["CrawlSpec", "CrawlStats", "Crawler", "crawl", "import_warc", "load_crawl_spec",
           "stats_json", "stats_text"]
