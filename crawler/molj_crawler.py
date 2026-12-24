# -*- coding: utf-8 -*-
"""Ministry of Law and Justice (MOLJ): federal laws from Pakistan Code.

Pakistan Code (pakistancode.gov.pk) is the ministry's database of federal laws:
server-rendered PHP, no API. One source per brief row, each a listing page
plus an optional filter:
  - a law picked from the A-Z list by its law page (the FIRO Ordinance, the
    Stamp Act), so a retitled law is still found, or
  - a whole category list (Labour Laws, every law as listed).

One row per law. The listing row gives the title, the Act number
(reference_no, e.g. "XLVI of 2001") and the promulgation date
(published_date); the law's own page gives its one consolidated PDF
(document_url), which is read for text. Every PDF here has a text layer.

Hash: pdf url|title|file size|Last-Modified. The site re-issues an amended law
under the same file name, so the size and Last-Modified move and the row reads
as modified. The server answers HEAD with HTTP 500, so both come from a
one-byte ranged GET. Page text is never hashed: every page carries live
visitor counters. A PDF that answers 404 keeps its row with a weak hash.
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
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin

import requests
from bs4 import BeautifulSoup

from crawler.fingerprint import stamp_content_hashes
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")
_DATE = re.compile(r"Promulgation Date:\s*([A-Za-z]+ \d{1,2} \d{4})")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Ministry of Law and Justice (MOLJ)"
SOURCE_SYSTEM = "Federal Laws"
BASE = "https://pakistancode.gov.pk/english/"

_GONE = (404, 410)
_RETRY_WAITS = (5, 20)
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "molj_text"


class _ShortBody(requests.RequestException):
    """A 200 whose body stopped before its Content-Length."""


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _text(el) -> str:
    """Display text, pipe-free: " | " is doc_path's separator in the workbook."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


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
        logger.warning("MOLJ pdf extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class MOLJCrawler:
    """One listing (A-Z letter or category), optionally narrowed to named law pages."""

    def __init__(
        self,
        listing_url: str,
        folder: str,
        #: Keep only the laws at these law pages; empty = every law on the listing.
        pages: Optional[List[str]] = None,
        regulator: str = REGULATOR,
        source_system: str = SOURCE_SYSTEM,
        #: One ranged GET per PDF for size and Last-Modified.
        fetch_stamps: bool = True,
        #: One GET per PDF, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/molj_text.
        text_cache_dir: str = "",
        timeout: float = 120.0,
    ):
        self.listing_url = urljoin(BASE, listing_url)
        self.folder = folder
        self.pages = [urljoin(BASE, p) for p in (pages or [])]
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
        logger.warning("MOLJ: %s", msg)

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

    def _soup(self, url: str) -> BeautifulSoup:
        r = self._request(url)
        if r.status_code != 200:
            raise RuntimeError(
                "MOLJ page answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (r.status_code, r.url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER)

    def _stamp(self, url: str) -> Tuple[str, str, str]:
        """(file size, Last-Modified, basis) from a one-byte ranged GET. A web
        page answering raises _NotAFile."""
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
            "MOLJ stamp of %s: HTTP %d, %r -- refusing a weak hash that would "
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
        """The PDF's text: from the cache by fingerprint, else downloaded; a PDF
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
    def _listing(self) -> List[dict]:
        """Every law on the listing: title, page url, Act number, promulgation date."""
        page = self._soup(self.listing_url)
        rows = []
        for sec in page.select("div.accordion-section"):
            a = sec.select_one(".accordion-section-title a[href]")
            body = sec.select_one(".accordion-section-content")
            if a is None or body is None:
                continue
            parts = [p.strip() for p in _WS.sub(" ", body.get_text(" ")).split("|")]
            m = _DATE.search(body.get_text(" "))
            date = ""
            if m:
                try:
                    date = datetime.strptime(m.group(1), "%B %d %Y").date().isoformat()
                except ValueError:
                    self._warn("unread promulgation date %r on %r" % (m.group(1), _text(a)))
            rows.append({"title": _text(a), "page": urljoin(self.listing_url, a["href"].strip()),
                         "reference_no": parts[1] if len(parts) > 2 else "",
                         "published_date": date})
        if not rows:
            raise RuntimeError("MOLJ: no laws on %s -- the listing changed shape" % self.listing_url)
        return rows

    def _pdf_of(self, page_url: str) -> str:
        """The law page's one consolidated PDF."""
        page = self._soup(page_url)
        pdfs = sorted({urljoin(page_url, a["href"].strip()) for a in page.find_all("a", href=True)
                       if "/pdffiles/" in a["href"] and a["href"].lower().endswith(".pdf")})
        if len(pdfs) > 1:
            self._warn("%d PDFs on %s, first kept" % (len(pdfs), page_url))
        return pdfs[0] if pdfs else ""

    def _doc(self, row: dict) -> Optional[RegulatoryDocument]:
        title, page = row["title"], row["page"]
        pdf = self._pdf_of(page)
        meta: Dict[str, object] = {"section_path": "%s > %s" % (self.source_system, self.folder),
                                   "record_kind": "document", "found_on": self.listing_url}
        if pdf:
            try:
                length, modified, basis = self._stamp(pdf)
            except _NotAFile:
                self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % pdf)
                return None
            key = "%s|%s|%s|%s" % (pdf, title, length, modified)
            if length:
                meta["file_stamp"] = length
            if modified:
                # The shape dynamic_crawler/fingerprint.version_token writes.
                meta["version_token"] = "%s|%s" % (modified, length)
        else:
            length, basis, key = "", "title (no file)", "|%s" % title
            meta["text_status"] = "no file: the law page links no PDF"
            self._warn("no PDF on %s" % page)
        meta["hash_basis"] = basis
        if pdf and self.extract_text:
            text, origin, info = self._text_for(pdf, length, content_key(key))
            meta.update({"content_text": text, "text_chars": len(text), "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}})
            if not length:
                meta["text_status"] = "no text: the PDF answers HTTP 404 on the site"
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=pdf,
            source_page_url=page,
            published_date=row["published_date"] or None,
            reference_no=row["reference_no"] or None,
            file_type="PDF" if pdf else None,
            doc_path=[self.regulator, self.source_system, self.folder, title],
            content_hash=content_key(key),
            extra_meta=meta,
        )

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent = [], 0
        rows = self._listing()
        if self.pages:
            # A law gone from a listing that still reads is the site's change: it
            # is left out, and the orchestrator holds a source with no documents
            # for a person instead of withdrawing it.
            found = {unquote(r["page"]): r for r in rows}
            for p in self.pages:
                if unquote(p) not in found:
                    self._warn("coverage gap: law page %s not on %s -- left out"
                               % (p, self.listing_url))
            rows = [found[unquote(p)] for p in self.pages if unquote(p) in found]
        docs = [d for d in (self._doc(r) for r in rows) if d is not None]
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": self.listing_url, "links": len(docs), "unread": 0,
                    "blocked_pages": 0, "weak_hashes": weak,
                    "requests": self._sent, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": self.listing_url,
        }
        logger.info("MOLJCrawler %s -> %d law(s), %d weak hash(es), %d request(s), %.0fs",
                    self.folder, len(docs), weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
