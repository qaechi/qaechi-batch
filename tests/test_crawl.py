import ipaddress
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from qaechi.batch.cli import main
from qaechi.batch.crawl import Crawler, CrawlSpec, import_warc
from qaechi.batch.crawl.net import Fetcher, address_allowed, retry_after
from qaechi.batch.crawl.pages import normalize, read_page, url_key
from qaechi.batch.manifest import Manifest, Row
from qaechi.batch.models import RunSpec
from qaechi.batch.report import _source_cell

LIST = """<html><head><meta charset="utf-8"></head><body>
<nav><a href="/">home</a></nav>
<a href="/notice/view?id=1#top">first</a>
<a href="/notice/view?id=2">second</a>
<a href="/notice/print/1">print</a>
<a href="/private/secret">private</a>
<a href="/notice/hidden">hidden</a>
<a href="/notice/view?id=3" rel="nofollow">not followed</a>
<a href="/files/form.pdf">form</a>
<a href="http://other.example/notice/view">elsewhere</a>
<a href="mailto:x@example.com">mail</a>
</body></html>"""


def view(n, token="abc", note=""):
    return (f"<html><head><script>var csrf='{token}';</script></head><body>"
            f"<h1>공지 {n}</h1><p>신청 기간은 2027-01-{n:02d}까지입니다.{note}</p></body></html>").encode()


BOARD = """<html><body>
<a href="javascript:fn_view('4')">fourth</a>
<table><tr onclick="fn_view('5'); return false;"><td>fifth</td></tr></table>
<a href="#" onclick="fn_view('6')" rel="nofollow">not followed</a>
<a href="/cmm/fms/FileDown.do?atchFileId=A1&amp;fileSn=0">신청서</a>
<a href="/cmm/fms/FileDown.do?atchFileId=A2&amp;fileSn=0">안내</a>
<a href="/cmm/fms/FileDown.do?atchFileId=A3&amp;fileSn=0">사진 모음</a>
</body></html>"""


def hwpx_bytes(text="신청서"):
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("mimetype", "application/hwp+zip")
        z.writestr("Contents/section0.xml", f"<hp:t>{text}</hp:t>")
    return buf.getvalue()


class Site:
    """A small site on 127.0.0.1. Pages: path -> (status, headers, body)."""

    def __init__(self):
        self.token = "abc"
        self.requests = []
        self.busy = 0  # answer 429 this many times on /notice/view?id=2
        self.note2 = ""     # extra visible text on /notice/view?id=2
        self.removed = set()  # paths that answer 404
        self.unlinked = False  # /notice/list without the link to view?id=1

    def pages(self):
        return {
            "/robots.txt": (200, {"Content-Type": "text/plain"}, b"User-agent: *\nDisallow: /private/\n"),
            "/notice/list": (200, {"Content-Type": "text/html"},
                             (LIST.replace('<a href="/notice/view?id=1#top">first</a>', "")
                              if self.unlinked else LIST).encode()),
            "/notice/view?id=1": (200, {"Content-Type": "text/html; charset=utf-8", "ETag": '"v1"'},
                                  view(1, self.token)),
            "/notice/view?id=2": (200, {"Content-Type": "text/html; charset=utf-8"},
                                  view(2, self.token, self.note2)),
            "/notice/view?id=3": (200, {"Content-Type": "text/html"}, view(3)),
            "/notice/print/1": (200, {"Content-Type": "text/html"}, view(1)),
            "/private/secret": (200, {"Content-Type": "text/html"}, b"<p>secret</p>"),
            "/notice/hidden": (200, {"Content-Type": "text/html"},
                               b'<meta name="robots" content="noindex"><p>draft</p>'),
            "/files/form.pdf": (200, {"Content-Type": "application/pdf", "ETag": '"f1"'}, b"%PDF-1.7 form"),
            "/old": (301, {"Location": "/notice/list"}, b""),
            "/meta": (302, {"Location": "http://169.254.169.254/latest/meta-data/"}, b""),
            "/board/list": (200, {"Content-Type": "text/html"}, BOARD.encode()),
            "/board/view?id=4": (200, {"Content-Type": "text/html"}, view(4)),
            "/board/view?id=5": (200, {"Content-Type": "text/html"}, view(5)),
            "/board/view?id=6": (200, {"Content-Type": "text/html"}, view(6)),
            "/cmm/fms/FileDown.do?atchFileId=A1&fileSn=0": (
                200, {"Content-Type": "application/octet-stream", "ETag": '"h1"',
                      "Content-Disposition": "attachment; filename*=UTF-8''%EC%8B%A0%EC%B2%AD%EC%84%9C.hwpx"},
                hwpx_bytes()),
            "/cmm/fms/FileDown.do?atchFileId=A2&fileSn=0": (
                200, {"Content-Type": "application/octet-stream"}, b"%PDF-1.7 guide"),
            "/cmm/fms/FileDown.do?atchFileId=A3&fileSn=0": (
                200, {"Content-Type": "application/zip", "Content-Disposition": 'attachment; filename="photos.zip"'},
                b"PK\x03\x04 not a document"),
        }

    def handler(self):
        site = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                site.requests.append(self.path)
                if self.path == "/notice/view?id=2" and site.busy:
                    site.busy -= 1
                    self.send_response(429)
                    self.send_header("Retry-After", "0")
                    self.end_headers()
                    return
                missing = (404, {}, b"not found")
                status, headers, body = (missing if self.path in site.removed
                                         else site.pages().get(self.path, missing))
                if headers.get("ETag") and self.headers.get("If-None-Match") == headers["ETag"]:
                    self.send_response(304)
                    self.end_headers()
                    return
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        return Handler


@pytest.fixture
def site():
    s = Site()
    server = ThreadingHTTPServer(("127.0.0.1", 0), s.handler())
    threading.Thread(target=server.serve_forever, daemon=True).start()
    s.base = f"http://127.0.0.1:{server.server_address[1]}"
    yield s
    server.shutdown()
    server.server_close()


def spec_for(site, **fetch):
    return CrawlSpec.model_validate({
        "seeds": [f"{site.base}/notice/list"],
        "scope": {"include": ["^/notice/", "^/files/", "^/private/"], "exclude": ["/print/"],
                  "maxDepth": 2},
        "defaults": {"docType": "page"},
        "rules": [{"match": r"^/notice/view", "docType": "notice"},
                  {"match": r"^/notice/list", "skip": True}],
        "fetch": {"perHostRps": 10, "allowPrivateNetworks": True, **fetch},
    })


def fast(spec):
    f = spec.fetch
    return Fetcher(user_agent="qaechi-batch/test", timeout=5, allow_private=f.allow_private_networks,
                   max_bytes=f.max_bytes, max_redirects=f.max_redirects, min_interval=0)


def run(site, out, **fetch):
    spec = spec_for(site, **fetch)
    crawler = Crawler(spec, str(out), fetcher=fast(spec))
    try:
        stats = crawler.run()
    finally:
        crawler.close()
    return crawler, stats


def test_crawl_saves_pages_in_scope_and_writes_rows(site, tmp_path):
    crawler, stats = run(site, tmp_path / "out")
    urls = {r["sourceUrl"]: r for r in crawler.rows}
    base = site.base
    assert set(urls) == {f"{base}/notice/view?id=1", f"{base}/notice/view?id=2",
                         f"{base}/files/form.pdf"}
    assert stats.pages == 2 and stats.attachments == 1 and stats.noindex == 1
    assert stats.skipped["robots"] == 1 and stats.skipped["rule"] == 1
    first = urls[f"{base}/notice/view?id=1"]
    assert first["docType"] == "notice" and first["sourceKind"] == "127.0.0.1"
    assert first["documentId"] == url_key(f"{base}/notice/view?id=1")
    assert urls[f"{base}/files/form.pdf"]["docType"] == "page"
    assert first["source"].endswith(f"{url_key(first['sourceUrl'])}.html")
    # Not followed: nofollow link, excluded print page, other hosts, the disallowed path.
    assert "/notice/view?id=3" not in site.requests and "/notice/print/1" not in site.requests
    assert "/private/secret" not in site.requests
    meta = json.loads(open(first["source"] + ".meta.json", encoding="utf-8").read())
    assert meta["etag"] == '"v1"' and meta["finalUrl"] == first["sourceUrl"]


def test_manifest_runs_like_any_other(site, tmp_path):
    out = tmp_path / "out"
    spec = spec_for(site)
    crawler = Crawler(spec, str(out), source_root=str(tmp_path), fetcher=fast(spec))
    crawler.run()
    crawler.write_manifest(str(tmp_path / "site.jsonl"))
    crawler.close()
    rows = list(Manifest(str(tmp_path / "site.jsonl"), RunSpec(), source_root=str(tmp_path)).rows())
    assert len(rows) == 3 and all(isinstance(r, Row) for r in rows)
    first = rows[0]
    assert first.request.source.startswith("out/127.0.0.1/")
    assert first.request.source_url.startswith(site.base)
    assert first.fingerprint and len(first.fingerprint) == 64


def test_second_crawl_keeps_fingerprints_when_only_scripts_change(site, tmp_path):
    first, _ = run(site, tmp_path / "out")
    site.token = "changed-token"  # bytes differ, visible text does not
    second, stats = run(site, tmp_path / "out")
    assert stats.not_modified == 2  # view?id=1 and the pdf answered 304
    before = {r["sourceUrl"]: r["sha256"] for r in first.rows}
    after = {r["sourceUrl"]: r["sha256"] for r in second.rows}
    assert before == after


def test_private_addresses_are_refused_by_default(site, tmp_path):
    crawler, stats = run(site, tmp_path / "out", allowPrivateNetworks=False)
    assert crawler.rows == [] and stats.skipped["blocked"] >= 1 and site.requests == []


def test_redirects_are_checked_again(site, tmp_path):
    spec = spec_for(site)
    fetcher = fast(spec)
    got = fetcher.get(f"{site.base}/old")
    assert got.final_url == f"{site.base}/notice/list" and got.status == 200
    from qaechi.batch.crawl.net import FetchError

    with pytest.raises(FetchError) as err:
        fetcher.get(f"{site.base}/meta")
    assert err.value.reason == "blocked"
    with pytest.raises(FetchError) as err:
        fetcher.get(f"{site.base}/old", allow_host=lambda h: False)
    assert err.value.reason == "scope"
    fetcher.close()


def test_retry_after_is_honoured(site, tmp_path):
    site.busy = 1
    crawler, stats = run(site, tmp_path / "out")
    assert any(r["sourceUrl"].endswith("id=2") for r in crawler.rows)
    assert site.requests.count("/notice/view?id=2") == 2


@pytest.mark.parametrize("address,private,ok", [
    ("8.8.8.8", False, True), ("10.0.0.5", False, False), ("10.0.0.5", True, True),
    ("127.0.0.1", True, True), ("169.254.169.254", True, False), ("::ffff:169.254.169.254", True, False),
    ("fd00:ec2::254", True, False), ("0.0.0.0", True, False), ("224.0.0.1", True, False),
    ("100.64.0.1", False, False),
])
def test_address_rules(address, private, ok):
    assert address_allowed(ipaddress.ip_address(address), private) is ok


def test_spec_rules():
    with pytest.raises(ValueError, match="allowPrivateNetworks"):
        CrawlSpec.model_validate({"seeds": ["https://a.example/"], "fetch": {"respectRobots": False}})
    with pytest.raises(ValueError, match="http"):
        CrawlSpec.model_validate({"seeds": ["file:///etc/passwd"]})
    with pytest.raises(ValueError):
        CrawlSpec.model_validate({"seeds": ["https://a.example/"], "scope": {"include": ["("]}})
    spec = CrawlSpec.model_validate({"seeds": ["https://A.example/x"], "attachments": ["PDF"]})
    assert spec.scope.hosts == ["a.example"] and spec.attachments == [".pdf"]
    # Hancom Office files are attachments by default (qaechi-parser 2.10.0 reads .hwpx).
    assert ".hwpx" in CrawlSpec.model_validate({"seeds": ["https://a.example/"]}).attachments


def test_page_reading_and_urls():
    info = read_page('<base href="/b/"><a href="x">x</a><meta name="robots" content="noindex, nofollow">'
                     "<script>t=1</script><p>본문</p>".encode(), "https://a.example/p", "text/html")
    assert info.links == ["https://a.example/b/x"] and info.noindex and info.nofollow
    assert info.text_sha256 == read_page("x <p>본문</p>".encode(), "https://a.example/", None).text_sha256
    assert normalize("HTTPS://A.Example:443/x#y") == "https://a.example/x"
    assert normalize("http://a.example:8080") == "http://a.example:8080/"
    assert normalize("javascript:alert(1)") is None
    assert retry_after("2") == 2 and retry_after("99999") == 300 and retry_after(None) is None


def test_cli_crawl(site, tmp_path, monkeypatch, capsys):
    spec = spec_for(site).model_dump(by_alias=True)
    path = tmp_path / "crawl.json"
    path.write_text(json.dumps(spec), encoding="utf-8")
    monkeypatch.setattr("qaechi.batch.crawl.crawler.Fetcher", lambda **kw: Fetcher(**{**kw, "min_interval": 0}))
    code = main(["crawl", "--spec", str(path), "--out", str(tmp_path / "out"),
                 "--manifest", str(tmp_path / "m.jsonl"), "--json"])
    assert code == 0
    assert json.loads(capsys.readouterr().out)["pages"] == 2
    assert len((tmp_path / "m.jsonl").read_text(encoding="utf-8").splitlines()) == 3


def test_import_warc(tmp_path):
    warcio = pytest.importorskip("warcio")
    from io import BytesIO

    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter

    path = tmp_path / "crawl.warc.gz"
    with open(path, "wb") as f:
        writer = WARCWriter(f, gzip=True)
        for url, ctype, body, status in (
                ("https://wiki.example/page/A", "text/html; charset=utf-8", view(5), "200 OK"),
                ("https://wiki.example/files/b.xlsx", "application/vnd.ms-excel", b"PK\x03\x04", "200 OK"),
                ("https://wiki.example/gone", "text/html", b"<p>x</p>", "404 Not Found"),
                ("https://cdn.example/style.css", "text/css", b"a{}", "200 OK")):
            headers = StatusAndHeaders(status, [("Content-Type", ctype)], protocol="HTTP/1.1")
            writer.write_record(writer.create_warc_record(url, "response", payload=BytesIO(body),
                                                          http_headers=headers))
    assert warcio
    stats = import_warc(str(path), CrawlSpec(defaults={"docType": "wiki"}), str(tmp_path / "out"),
                        str(tmp_path / "m.jsonl"))
    rows = [json.loads(line) for line in (tmp_path / "m.jsonl").read_text(encoding="utf-8").splitlines()]
    assert {r["sourceUrl"] for r in rows} == {"https://wiki.example/page/A",
                                              "https://wiki.example/files/b.xlsx"}
    assert stats.pages == 1 and stats.attachments == 1 and stats.skipped == {"content_type": 1}
    assert all(r["docType"] == "wiki" for r in rows)


def test_report_links_only_web_sources():
    assert _source_cell({"source": "a/b.html", "sourceUrl": "https://x.example/?a=1&b=<2>"}) == (
        '<a href="https://x.example/?a=1&amp;b=&lt;2&gt;" rel="noopener noreferrer">a/b.html</a>')
    assert _source_cell({"source": "a<b", "sourceUrl": "javascript:alert(1)"}) == "a&lt;b"
    assert _source_cell({"source": "a.pdf", "sourceUrl": None}) == "a.pdf"


# A regular expression in double quotes: YAML reads the backslash as an unknown escape.
BAD_REGEX = """seeds: [https://a.example/]
rules:
  - match: "\\.csv$"
    docType: ledger
"""


def test_spec_syntax_error_is_one_line_with_a_hint(tmp_path, capsys, monkeypatch):
    spec = tmp_path / "crawl.yaml"
    spec.write_text(BAD_REGEX, encoding="utf-8")
    assert main(["crawl", "--spec", str(spec), "--out", str(tmp_path / "out"),
                 "--manifest", str(tmp_path / "m.jsonl")]) == 2
    err = capsys.readouterr().err.strip()
    assert "\n" not in err and "Traceback" not in err
    assert "YAML syntax error at line 3, column 14" in err and "single quotes" in err
    # validate and submit read their run spec the same way; submit stops before connecting.
    monkeypatch.setenv("QAECHI_BATCH_URL", "http://127.0.0.1:9")
    for argv in (["validate", str(tmp_path / "m.jsonl"), "--spec", str(spec)],
                 ["submit", str(tmp_path / "m.jsonl"), "--spec", str(spec)]):
        assert main(argv) == 2
        assert capsys.readouterr().err.strip().endswith("put regular expressions in single quotes)")


def test_spec_value_and_missing_file_errors_are_one_line(tmp_path, capsys):
    spec = tmp_path / "crawl.yaml"
    spec.write_text("seeds: [https://a.example/]\nscope: {maxDepth: -1, maxPages: 0}\n", encoding="utf-8")
    args = ["--out", str(tmp_path / "out"), "--manifest", str(tmp_path / "m.jsonl")]
    assert main(["crawl", "--spec", str(spec), *args]) == 2
    assert capsys.readouterr().err.strip().endswith(
        "scope.maxDepth: Input should be greater than or equal to 0 (and 1 more)")
    assert main(["crawl", "--spec", str(tmp_path / "nope.yaml"), *args]) == 2
    assert capsys.readouterr().err.strip().endswith("nope.yaml: file not found")


def board_spec(site, **extra):
    return CrawlSpec.model_validate({
        "seeds": [f"{site.base}/board/list"],
        "scope": {"include": ["^/board/"], "maxDepth": 2},
        "links": [{"match": r"fn_view\('(\d+)'\)", "url": "/board/view?id={1}"}],
        "fetch": {"perHostRps": 10, "allowPrivateNetworks": True},
        **extra,
    })


def crawl_with(spec, out):
    crawler = Crawler(spec, str(out), fetcher=fast(spec))
    try:
        stats = crawler.run()
        found = crawler.compare()
    finally:
        crawler.close()
    return crawler, stats, found


def test_script_links_and_downloads_without_an_extension(site, tmp_path):
    crawler, stats, _ = crawl_with(board_spec(site), tmp_path / "out")
    rows = {r["sourceUrl"].replace(site.base, ""): r for r in crawler.rows}
    assert set(rows) == {"/board/list", "/board/view?id=4", "/board/view?id=5",
                         "/cmm/fms/FileDown.do?atchFileId=A1&fileSn=0",
                         "/cmm/fms/FileDown.do?atchFileId=A2&fileSn=0"}
    # The kind comes from Content-Disposition (A1) and from the first bytes (A2).
    assert rows["/cmm/fms/FileDown.do?atchFileId=A1&fileSn=0"]["source"].endswith(".hwpx")
    assert rows["/cmm/fms/FileDown.do?atchFileId=A2&fileSn=0"]["source"].endswith(".pdf")
    assert stats.attachments == 2 and stats.skipped["content_type"] == 1  # photos.zip
    assert "/board/view?id=6" not in site.requests  # rel=nofollow
    # Downloads are kept from outside `include`, on the crawl's hosts only.
    again, stats2, _ = crawl_with(board_spec(site), tmp_path / "out")
    assert stats2.not_modified == 1  # A1 asked with If-None-Match from its stored kind
    assert {r["sha256"] for r in again.rows} == {r["sha256"] for r in crawler.rows}


def test_downloads_off_and_page_links_that_answer_with_a_file(site, tmp_path):
    crawler, stats, _ = crawl_with(board_spec(site, downloads=[], scope={"include": ["^/board/", "^/cmm/"],
                                                                         "maxDepth": 2}),
                                   tmp_path / "out")
    sources = sorted(r["source"].rsplit(".", 1)[-1] for r in crawler.rows)
    # Followed as pages, the files are still recognised by their response.
    assert sources == ["html", "html", "html", "hwpx", "pdf"]


def test_file_kinds():
    from qaechi.batch.crawl.kinds import disposition_filename, file_extension, sniff

    assert disposition_filename("attachment; filename*=UTF-8''%EA%B3%B5%EC%A7%80.HWPX") == "공지.HWPX"
    assert disposition_filename('attachment; filename="a \\"b\\".pdf"') == 'a "b".pdf'
    assert disposition_filename("attachment; filename=%B0%F8%C1%F6.hwpx") is not None
    assert disposition_filename(None) is None and disposition_filename("inline") is None
    assert sniff(hwpx_bytes()) == ".hwpx" and sniff(b"%PDF-1.4") == ".pdf" and sniff(b"PK\x03\x04x") is None
    import io
    import zipfile

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("word/document.xml", "<w/>")
    assert sniff(buf.getvalue()) == ".docx"
    assert file_extension("https://a.example/f.do?id=1", "application/pdf", None, b"") == ".pdf"
    assert file_extension("https://a.example/x/report.XLSX", None, None, b"") == ".xlsx"
    assert file_extension("https://a.example/d", "application/octet-stream",
                          'attachment; filename="r.hwpx"', b"%PDF") == ".hwpx"
    assert file_extension("https://a.example/d", "application/octet-stream", None, b"?") is None


def test_link_rule_spec():
    from qaechi.batch.crawl.spec import LinkRule

    rule = LinkRule.model_validate({"match": r"go\((?P<bbs>\w+),\s*'([^']*)'\)",
                                    "url": "/b/{bbs}/view?q={2}"})
    assert rule.expand(rule.rx.search("go(notice, 'a b&c')")) == "/b/notice/view?q=a%20b%26c"
    with pytest.raises(ValueError, match="not a group"):
        LinkRule.model_validate({"match": r"x(\d)", "url": "/v?{2}"})
    with pytest.raises(ValueError, match="not a group"):
        LinkRule.model_validate({"match": r"x(\d)", "url": "/v?{0}"})
    with pytest.raises(ValueError):
        CrawlSpec.model_validate({"seeds": ["https://a.example/"], "downloads": ["("]})
    assert CrawlSpec.model_validate({"seeds": ["https://a.example/"]}).downloads


def test_changes_since_the_last_crawl(site, tmp_path):
    out = tmp_path / "out"
    spec = spec_for(site)
    first = Crawler(spec, str(out), fetcher=fast(spec))
    first.run()
    found = first.compare(str(tmp_path / "c1.jsonl"))
    first.close()
    assert {r["change"] for r in found} == {"new"} and first.stats.new == 3
    assert len((tmp_path / "c1.jsonl").read_text(encoding="utf-8").splitlines()) == 3

    site.note2 = " 기간이 연장되었습니다."
    site.removed.add("/files/form.pdf")
    second = Crawler(spec, str(out), fetcher=fast(spec))
    second.run()
    found = {r["sourceUrl"].replace(site.base, ""): r for r in second.compare()}
    second.close()
    assert found["/notice/view?id=2"]["change"] == "changed"
    assert found["/notice/view?id=2"]["previousSha256"] != found["/notice/view?id=2"]["sha256"]
    gone = found["/files/form.pdf"]
    assert gone["change"] == "gone" and gone["reason"] == "status_404" and "sha256" not in gone
    assert second.stats.unchanged == 1 and second.stats.complete

    site.unlinked = True
    _, stats, found = crawl_with(spec, out)
    assert [(r["change"], r["reason"]) for r in found] == [("gone", "not_in_crawl")]
    assert stats.gone == 1 and stats.unchanged == 1


def test_a_partial_crawl_does_not_report_unreached_documents_as_gone(site, tmp_path):
    out = tmp_path / "out"
    crawl_with(spec_for(site), out)
    limited = spec_for(site).model_copy(update={"scope": spec_for(site).scope.model_copy(update={"max_pages": 1})})
    _, stats, found = crawl_with(limited, out)
    assert not stats.complete and stats.gone == 0 and found == []
    # The documents it did not reach are still compared next time.
    site.removed.add("/files/form.pdf")
    _, stats, found = crawl_with(spec_for(site), out)
    assert [(r["change"], r.get("reason")) for r in found] == [("gone", "status_404")]


def test_cli_writes_changes(site, tmp_path, monkeypatch, capsys):
    path = tmp_path / "crawl.json"
    path.write_text(json.dumps(spec_for(site).model_dump(by_alias=True)), encoding="utf-8")
    monkeypatch.setattr("qaechi.batch.crawl.crawler.Fetcher", lambda **kw: Fetcher(**{**kw, "min_interval": 0}))
    args = ["crawl", "--spec", str(path), "--out", str(tmp_path / "out"), "--manifest", str(tmp_path / "m.jsonl"),
            "--changes", str(tmp_path / "changes.jsonl")]
    assert main(args) == 0
    assert "since the last crawl: 3 new, 0 changed, 0 gone, 0 unchanged" in capsys.readouterr().out
    assert main(args + ["--json"]) == 0
    counts = json.loads(capsys.readouterr().out)
    assert counts["unchanged"] == 3 and counts["complete"] is True
    assert (tmp_path / "changes.jsonl").read_text(encoding="utf-8") == ""
