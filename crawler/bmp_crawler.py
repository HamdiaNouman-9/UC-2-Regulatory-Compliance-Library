# -*- coding: utf-8 -*-
"""Banking Mohtasib of Pakistan (BMP): the "BMP Rules & Regulations" list.

The list is a bold heading and a run of linked paragraphs at the foot of the
"Aim, Mission Statement & Core Values" page (WebPages.aspx?pageid=6). ASP.NET
on IIS, server-rendered, no API; the pageid URL answers a 302 to a fixed
enc_ token.

One row per link, the link text (numbering stripped) as the title. The files
are scans; each one's text goes in extra_meta content_text through the shared
extractor (English OCR), cached by row fingerprint under output/.cache/bmp_text.

Hash: file url|title|file size|Last-Modified, from a one-byte ranged GET. The
page has no dates and the list has none, so a replaced file is seen by its
size and Last-Modified moving.

The list is taken at whatever length it has: a link the site removes reads as
disappeared, one it adds as new. The crawl stops only when the read is broken:
the heading is gone, it has no links under it, or the page arrived without the
sidebar that follows the list.
"""
from __future__ import annotations

import hashlib
import json
import logging
import pathlib
import re
import tempfile
import time
import unicodedata
from typing import Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

from crawler.fingerprint import stamp_content_hashes
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")
_NUMBERING = re.compile(r"^\s*\d+\s*[-.)]\s*")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Banking Mohtasib of Pakistan (BMP)"
SOURCE_SYSTEM = "Rules & Regulations"
PAGE = "https://www.bankingmohtasib.gov.pk/website/WebPages.aspx?pageid=6&lang=E"
HEADING = "BMP Rules & Regulations"

_GONE = (404, 410)
_RETRY_WAITS = (5, 20)
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "bmp_text"


class _ShortBody(requests.RequestException):
    """A 200 whose body stopped before its Content-Length."""


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _text(el) -> str:
    """Display text, pipe-free: " | " is doc_path's separator in the workbook."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _is_pdf(url: str) -> bool:
    return urlsplit(url).path.lower().endswith(".pdf")


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


def _pdf_text(body: bytes, url: str) -> Tuple[str, str, dict]:
    """(text, origin, page counts) for one PDF through the shared extractor."""
    if body[:5] != b"%PDF-":
        return "", "not-a-pdf", {}
    tmp = pathlib.Path(tempfile.mkstemp(suffix=".pdf")[1])
    try:
        tmp.write_bytes(body)
        from processor.Text_Extractor import OCRProcessor   # heavy: cv2, pytesseract
        text, meta = OCRProcessor.extract_text_from_pdf_smart(pdf_path=str(tmp))
        meta = meta or {}
        info = {"pages": int(meta.get("total_pages") or 0),
                "good_pages": int(meta.get("good_pages") or 0),
                "ocr_pages": int(meta.get("ocr_pages") or 0)}
        text = _clean(text)
        return (text, "pdf", info) if text else ("", "no-pages-read", info)
    except Exception as e:
        logger.warning("BMP pdf extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class BMPCrawler:
    """The links under one bold heading on one page."""

    def __init__(
        self,
        page_url: str = PAGE,
        heading: str = HEADING,
        regulator: str = REGULATOR,
        source_system: str = SOURCE_SYSTEM,
        #: One ranged GET per file for size and Last-Modified.
        fetch_stamps: bool = True,
        #: One GET per PDF, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/bmp_text.
        text_cache_dir: str = "",
        timeout: float = 120.0,
    ):
        self.page_url = page_url
        self.heading = heading
        self.regulator = regulator
        self.source_system = source_system
        self.fetch_stamps = fetch_stamps
        self.extract_text = extract_text
        self.text_cache_dir = pathlib.Path(text_cache_dir) if text_cache_dir else _TEXT_CACHE
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._sent = 0

    # ------------------------------------------------------------------ #
    def _warn(self, msg: str) -> None:
        self._warnings.append(msg)
        logger.warning("BMP: %s", msg)

    def _request(self, url: str, headers: Optional[dict] = None) -> requests.Response:
        """One paced GET, retried on network errors, short bodies, 5xx and
        throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url)
            self._sent += 1
            try:
                r = self.session.get(url, timeout=self.timeout, allow_redirects=True,
                                     headers=headers)
                want = (r.headers.get("Content-Length") or "").strip()
                if (r.status_code == 200 and want.isdigit()
                        and "gzip" not in (r.headers.get("Content-Encoding") or "")
                        and len(r.content) < int(want)):
                    raise _ShortBody("%d of %s bytes" % (len(r.content), want))
            except requests.RequestException as e:
                if last:
                    raise
                self._warn("GET %s: %s, retrying" % (url, e if isinstance(e, _ShortBody)
                                                     else type(e).__name__))
                continue
            if r.status_code >= 500 and not last:
                self._warn("GET %s: HTTP %d, retrying" % (url, r.status_code))
                continue
            body = r.text[:3000] if "html" in (r.headers.get("Content-Type") or "").lower() else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if last:
                    raise
        return r

    def _stamp(self, url: str) -> Tuple[str, str, str]:
        """(file size, Last-Modified, basis) from a one-byte ranged GET. Any file
        type is stamped; a web page answering raises _NotAFile."""
        if not self.fetch_stamps:
            return "", "", "url|title (WEAK)"
        r = self._request(url, headers={"Range": "bytes=0-0"})
        ctype = (r.headers.get("Content-Type") or "").lower()
        if r.status_code == 206:
            length = (r.headers.get("Content-Range") or "").rpartition("/")[2].strip()
        else:
            length = (r.headers.get("Content-Length") or "").strip()
        if r.status_code in (200, 206) and "html" in ctype:
            raise _NotAFile(url)
        if r.status_code in (200, 206) and length.isdigit():
            return length, (r.headers.get("Last-Modified") or "").strip(), "url|title|length|last-modified"
        if r.status_code in _GONE:
            self._warn("stamp of %s: HTTP %d -- weak hash" % (url, r.status_code))
            return "", "", "url|title (WEAK)"
        raise RuntimeError(
            "BMP stamp of %s: HTTP %d, %r -- refusing a weak hash that would "
            "move on the next good run" % (url, r.status_code, ctype))

    def _cache_path(self, fp: str) -> pathlib.Path:
        # The fingerprint moves with the url, title, size or Last-Modified,
        # which is when the text needs reading again.
        return self.text_cache_dir / ("%s.json" % hashlib.sha1(fp.encode("utf-8")).hexdigest())

    def _cache_read(self, fp: str) -> Optional[Tuple[str, str, dict]]:
        try:
            blob = json.loads(self._cache_path(fp).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if blob.get("content_hash") != fp or not blob.get("text"):
            return None
        return blob["text"], "cache", blob.get("info") or {}

    def _cache_write(self, fp: str, url: str, text: str, info: dict) -> None:
        try:
            path = self._cache_path(fp)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"url": url, "content_hash": fp, "chars": len(text),
                                        "info": info, "text": text}, ensure_ascii=False),
                            encoding="utf-8")
        except OSError as e:
            # Once per run: the cache only saves time, and a server that cannot
            # keep it would otherwise log one line per file.
            if not any(w.startswith("could not cache text") for w in self._warnings):
                self._warn("could not cache text of %s (%s) -- text is read anyway; "
                           "further cache failures this run not repeated" % (url, e))

    def _text_for(self, url: str, length: str, fp: str) -> Tuple[str, str, dict]:
        """The PDF's text: from the cache by fingerprint, else downloaded; a file
        whose stamp failed is not fetched."""
        if not length:
            return "", "not-fetched", {}
        out = self._cache_read(fp)
        if out is None:
            try:
                r = self._request(url)
                out = _pdf_text(r.content, url) if r.status_code == 200 else (
                    "", "http-%d" % r.status_code, {})
            except requests.RequestException as e:
                out = ("", "download-failed", {})
                self._warn("GET %s failed (%s) -- no text" % (url, type(e).__name__))
            if out[0]:
                self._cache_write(fp, url, out[0], out[2])
            else:
                self._warn("no text from %s (%s)" % (url, out[1]))
        return out

    # ------------------------------------------------------------------ #
    def _links(self) -> List[Tuple[str, str]]:
        """(title, file url) for each link under the heading, in page order."""
        r = self._request(self.page_url)
        if r.status_code != 200:
            raise RuntimeError(
                "BMP page answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (r.status_code, r.url))
        r.encoding = "utf-8"
        page = BeautifulSoup(r.text, PARSER)
        if page.find(id="sidebar") is None:
            raise RuntimeError("BMP: %s arrived without its sidebar -- a cut-off page, "
                               "refusing to read the list short" % self.page_url)
        want = _WS.sub(" ", self.heading).strip().lower()
        head = next((s for s in page.find_all("strong")
                     if _text(s).lower() == want and s.find("a") is None), None)
        if head is None:
            raise RuntimeError("BMP: no %r heading on %s -- the page changed shape"
                               % (self.heading, self.page_url))
        block = head.find_parent("p") or head
        links = []
        for p in block.find_next_siblings():
            anchors = p.find_all("a", href=True)
            if not anchors:
                if _text(p):
                    break   # the next heading or paragraph: the list has ended
                continue
            for a in anchors:
                title = _NUMBERING.sub("", _text(a))
                if title:
                    links.append((title, urljoin(r.url, a["href"].strip())))
        if not links:
            raise RuntimeError("BMP: no links under %r on %s -- the list changed shape"
                               % (self.heading, self.page_url))
        return links

    def _doc(self, title: str, url: str) -> Optional[RegulatoryDocument]:
        meta: Dict[str, object] = {"section_path": "%s > %s" % (self.source_system, title),
                                   "record_kind": "document", "found_on": self.page_url}
        try:
            length, modified, basis = self._stamp(url)
        except _NotAFile:
            self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % url)
            return None
        key = "%s|%s|%s|%s" % (url, title, length, modified)
        if length:
            meta["file_stamp"] = length
        if modified:
            # The shape dynamic_crawler/fingerprint.version_token writes.
            meta["version_token"] = "%s|%s" % (modified, length)
        meta["hash_basis"] = basis
        if self.extract_text and _is_pdf(url):
            text, origin, info = self._text_for(url, length, content_key(key))
            meta.update({"content_text": text, "text_chars": len(text), "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}})
            if not length:
                meta["text_status"] = "no text: the file answers HTTP 404 on the site"
        ext = urlsplit(url).path.rpartition(".")[2].upper()
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.source_system,
            title=title,
            document_url=url,
            source_page_url=self.page_url,
            file_type=ext if 2 <= len(ext) <= 4 else None,
            doc_path=[self.regulator, self.source_system, title],
            content_hash=content_key(key),
            extra_meta=meta,
        )

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent = [], 0
        docs = [d for d in (self._doc(t, u) for t, u in self._links()) if d is not None]
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": self.page_url, "links": len(docs), "unread": 0,
                    "blocked_pages": 0, "weak_hashes": weak,
                    "requests": self._sent, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": self.page_url,
        }
        logger.info("BMPCrawler -> %d document(s), %d weak hash(es), %d request(s), %.0fs",
                    len(docs), weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
