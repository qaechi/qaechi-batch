"""What kind of file a response holds when its URL does not say.

Public boards often link files as `fileDown.do?atchFileId=...`: the extension is only in the
Content-Disposition header, or not given at all. The kind is decided in this order:

1. the extension at the end of the (final) URL path,
2. the file name in Content-Disposition (`filename*=UTF-8''...` first, then `filename=`),
3. a specific Content-Type (not `application/octet-stream`),
4. the first bytes: `%PDF`, and for ZIP files the parts inside (HWPX `mimetype`,
   `word/`, `xl/`, `ppt/`).

The result is a lower-case extension such as `.hwpx`, or None.
"""

from __future__ import annotations

import io
import re
import zipfile
from urllib.parse import unquote, urlsplit

CONTENT_TYPES = {
    "application/pdf": ".pdf",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document": ".docx",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": ".xlsx",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation": ".pptx",
    "application/hwp+zip": ".hwpx",
    "application/vnd.hancom.hwpx": ".hwpx",
    "application/haansofthwpx": ".hwpx",
    "application/x-hwp": ".hwp",
    "application/haansofthwp": ".hwp",
    "application/vnd.hancom.hwp": ".hwp",
    "text/csv": ".csv",
    "text/plain": ".txt",
}
_EXT = re.compile(r"\.([A-Za-z0-9]{1,10})$")
_FILENAME_STAR = re.compile(r"filename\*\s*=\s*([^;]+)", re.I)
_FILENAME = re.compile(r"filename\s*=\s*(\"(?:[^\"\\]|\\.)*\"|[^;]+)", re.I)
ZIP_MAGIC = b"PK\x03\x04"


def _ext(name: str) -> str | None:
    match = _EXT.search(name.strip().strip("\"'").rstrip("/"))
    return f".{match.group(1).lower()}" if match else None


def url_extension(url: str) -> str | None:
    return _ext(urlsplit(url).path)


def disposition_filename(header: str | None) -> str | None:
    """The file name in a Content-Disposition header, percent-decoded."""
    if not header:
        return None
    star = _FILENAME_STAR.search(header)
    if star:
        value = star.group(1).strip().strip('"')
        charset, _, rest = value.partition("'")
        _, _, encoded = rest.partition("'")
        try:
            return unquote(encoded or value, encoding=charset or "utf-8", errors="replace")
        except LookupError:
            return unquote(encoded or value, errors="replace")
    plain = _FILENAME.search(header)
    if plain:
        value = plain.group(1).strip()
        if value.startswith('"') and value.endswith('"'):
            value = value[1:-1].replace('\\"', '"')
        return unquote(value, errors="replace")
    return None


def sniff(body: bytes) -> str | None:
    """The kind from the first bytes, for the formats qaechi-parser reads."""
    if body.startswith(b"%PDF"):
        return ".pdf"
    if not body.startswith(ZIP_MAGIC):
        return None
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            names = z.namelist()
            if "mimetype" in names:
                mimetype = z.read("mimetype")[:100].decode("ascii", "ignore").strip()
                if mimetype == "application/hwp+zip":
                    return ".hwpx"
    except (zipfile.BadZipFile, OSError, KeyError, RuntimeError):
        return None
    for prefix, ext in (("word/", ".docx"), ("xl/", ".xlsx"), ("ppt/", ".pptx")):
        if any(n.startswith(prefix) for n in names):
            return ext
    return None


def file_extension(url: str, content_type: str | None, disposition: str | None,
                   body: bytes) -> str | None:
    """The extension of a downloaded file, by URL, header name, Content-Type, then content."""
    found = url_extension(url)
    if found and found not in (".do", ".php", ".jsp", ".asp", ".aspx", ".action", ".cgi"):
        return found
    name = disposition_filename(disposition)
    if name and _ext(name):
        return _ext(name)
    mime = (content_type or "").split(";", 1)[0].strip().lower()
    if mime in CONTENT_TYPES:
        return CONTENT_TYPES[mime]
    return sniff(body)
