# -*- coding: utf-8 -*-
"""Federal Ombudsman of Pakistan (FOP): the Legal Framework page of mohtasib.gov.pk.

Scope: "Legal Framework Details" -- the Legal Framework page (/Detail/<id>),
one list under two headings, and the two sub-pages its items link to (WMS
Service Rules; Office Circulars), one hop and no further. ASP.NET on IIS,
server-rendered, no API.

One row per list item:
  - an item with a file: its link text is the title;
  - an item with "English Version" and "Urdu Version" links (the 1983 Order,
    the 2013 Act): the item text before them is the title, the English file is
    document_url and the Urdu file urdu_url (the CFPB precedent for a
    translation); the Urdu file is in the hash, not read for text;
  - an item linking to a sub-page: each item on that sub-page is a row;
  - an item with no link (two Service Rules items whose links the site has
    commented out): a row without a file, extra_meta text_status says so.
Links with no letters in their text are not items: the Compendium's trailing
"." links an earlier revision left behind when the title was repointed.

Each PDF's text goes in extra_meta content_text through the shared extractor; a
PDF with no readable text (most here are scans) is OCR'd in English, then
Urdu+English, as the CDA crawler does. Text is cached by row fingerprint under
output/.cache/fop_text.

Hash: url|title|file size|Last-Modified (and the Urdu url, size and
Last-Modified); the files carry real upload times. The server answers
every HEAD with HTTP 500, so the size comes from a one-byte ranged GET
(Content-Range). It drops connections mid-body, so a GET whose body is shorter
than its Content-Length is retried like a network error. A size request that
fails for any reason but 404 is retried, then stops the crawl; a file link
that answers with a web page leaves the row out with a coverage gap warning.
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
_LANG_LINKS = re.compile(r"\s*\(?\s*English Version\b.*$", re.I | re.S)

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Federal Ombudsman of Pakistan (FOP)"
SEED = "https://www.mohtasib.gov.pk/Detail/OGM4YzViMzItYzUzMS00MDVjLWJkZjAtZTEyMjBmMWY3NWVm"
LABEL = "Legal Framework"

_GONE = (404, 410)
_RETRY_WAITS = (5, 20)
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "fop_text"

#: Mean tesseract confidence below which English OCR is taken as unread (the
#: CDA measure: Urdu scans score about 24 in English, English text 68 and up).
_MIN_ENG_CONF = 40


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


def _ocr_all(path: str, langs: str) -> Tuple[str, int, int, float]:
    """(text, pages kept, pages, mean word confidence), every page OCR'd in
    `langs`, rendered and filtered as the shared extractor does."""
    import math
    import fitz
    import pytesseract
    from PIL import Image
    from processor.Text_Extractor import OCR_DPI, OCR_MAX_PIXELS, OCRProcessor
    kept, conf = [], []
    with fitz.open(path) as doc:
        for n, page in enumerate(doc, 1):
            scale = OCR_DPI / 72
            area = page.rect.width * page.rect.height * scale * scale
            if area > OCR_MAX_PIXELS:
                scale *= math.sqrt(OCR_MAX_PIXELS / area)
            pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale))
            img = Image.frombytes("RGB", (pix.width, pix.height), pix.samples)
            try:
                d = pytesseract.image_to_data(img, lang=langs, timeout=180,
                                              output_type=pytesseract.Output.DICT)
            except RuntimeError as e:   # pytesseract's timeout
                logger.warning("FOP OCR page %d (%s): %s", n, langs, e)
                continue
            lines: Dict[tuple, List[str]] = {}
            page_conf = []
            for i, w in enumerate(d["text"]):
                if w.strip() and float(d["conf"][i]) >= 0:
                    lines.setdefault((d["block_num"][i], d["par_num"][i], d["line_num"][i]),
                                     []).append(w)
                    page_conf.append(float(d["conf"][i]))
            t = "\n".join(" ".join(ws) for ws in lines.values())
            if not OCRProcessor._is_bad_page(t):
                kept.append("PAGE %d\n%s" % (n, t))
                conf += page_conf
        pages = len(doc)
    return "\n\n".join(kept), len(kept), pages, (sum(conf) / len(conf) if conf else 0.0)


def _pdf_text(body: bytes, url: str) -> Tuple[str, str, dict]:
    """(text, origin, page counts) for one PDF: the shared extractor, then the
    English-then-Urdu fallback when that yields nothing."""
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
                "ocr_pages": int(meta.get("ocr_pages") or 0),
                "ocr_langs": OCRProcessor.ocr_langs()}
        text = _clean(text)
        have = OCRProcessor.installed_languages()
        for fb in ("eng", "urd+eng"):
            if text:
                break
            if not all(x in have for x in fb.split("+")):
                logger.warning("FOP no %s traineddata; %s stays empty", fb, url[-60:])
                break
            raw, kept, pages, conf = _ocr_all(str(tmp), fb)
            if fb == "eng" and conf < _MIN_ENG_CONF:
                continue
            text = _clean(raw)
            if text:
                info.update(pages=pages, good_pages=kept, ocr_pages=kept, ocr_langs=fb)
        return (text, "pdf", info) if text else ("", "no-pages-read", info)
    except Exception as e:
        logger.warning("FOP pdf extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class FOPCrawler:
    """The Legal Framework page and its two sub-pages; see the module docstring."""

    def __init__(
        self,
        regulator: str = REGULATOR,
        source_system: str = LABEL,
        #: One ranged GET per file for its size.
        fetch_stamps: bool = True,
        #: One GET per English file, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/fop_text.
        text_cache_dir: str = "",
        timeout: float = 120.0,
    ):
        self.regulator = regulator
        self.source_system = source_system
        self.seed_url = SEED
        self.fetch_stamps = fetch_stamps
        self.extract_text = extract_text
        self.text_cache_dir = pathlib.Path(text_cache_dir) if text_cache_dir else _TEXT_CACHE
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._stamps: Dict[str, Tuple[str, str]] = {}
        self._texts: Dict[str, Tuple[str, str, dict]] = {}
        self._sent = 0

    # ------------------------------------------------------------------ #
    def _warn(self, msg: str) -> None:
        self._warnings.append(msg)
        logger.warning("FOP: %s", msg)

    def _request(self, method: str, url: str, headers: Optional[dict] = None) -> requests.Response:
        """One paced request, retried on network errors, short bodies, 5xx and
        throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url)
            self._sent += 1
            try:
                r = self.session.request(method, url, timeout=self.timeout,
                                         allow_redirects=True, headers=headers)
                want = (r.headers.get("Content-Length") or "").strip()
                if (method == "GET" and r.status_code == 200 and want.isdigit()
                        and "gzip" not in (r.headers.get("Content-Encoding") or "")
                        and len(r.content) < int(want)):
                    raise _ShortBody("%d of %s bytes" % (len(r.content), want))
            except requests.RequestException as e:
                if last:
                    raise
                self._warn("%s %s: %s, retrying" % (method, url, e if isinstance(e, _ShortBody)
                                                    else type(e).__name__))
                continue
            if r.status_code >= 500 and not last:
                self._warn("%s %s: HTTP %d, retrying" % (method, url, r.status_code))
                continue
            body = r.text[:3000] if method == "GET" and "html" in (
                r.headers.get("Content-Type") or "").lower() else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if last:
                    raise
        return r

    def _soup(self, url: str) -> BeautifulSoup:
        r = self._request("GET", url)
        if r.status_code != 200:
            raise RuntimeError(
                "FOP page answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (r.status_code, r.url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER)

    def _stamp(self, url: str) -> Tuple[str, str, str]:
        """(file size, Last-Modified, basis) for a file, from a one-byte ranged
        GET; once per URL. A web page answering raises _NotAFile."""
        if url in self._stamps:
            return self._stamps[url]
        out = ("", "", "url|title (WEAK)")
        if self.fetch_stamps:
            r = self._request("GET", url, headers={"Range": "bytes=0-0"})
            ctype = (r.headers.get("Content-Type") or "").lower()
            if r.status_code == 206:
                length = (r.headers.get("Content-Range") or "").rpartition("/")[2].strip()
            else:
                length = (r.headers.get("Content-Length") or "").strip()
            if r.status_code in (200, 206) and "html" in ctype:
                raise _NotAFile(url)
            if r.status_code in (200, 206) and length.isdigit():
                out = (length, (r.headers.get("Last-Modified") or "").strip(),
                       "url|title|length|last-modified")
            elif r.status_code in _GONE:
                self._warn("size of %s: HTTP %d -- weak hash" % (url, r.status_code))
            else:
                raise RuntimeError(
                    "FOP size of %s: HTTP %d, %r -- refusing a weak hash that would "
                    "move on the next good run" % (url, r.status_code, ctype))
        self._stamps[url] = out
        return out

    def _cache_path(self, fp: str) -> pathlib.Path:
        # The fingerprint moves with the url, title or file stamp, which is when
        # the text needs reading again.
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
        """The file's text: from the cache by fingerprint, else downloaded once per
        URL; files whose HEAD failed are not fetched."""
        out = self._cache_read(fp) if length else None
        if out is None:
            out = self._download_text(url, length)
            if out[0]:
                self._cache_write(fp, url, out[0], out[2])
        return out

    def _download_text(self, url: str, length: str) -> Tuple[str, str, dict]:
        if url in self._texts:
            return self._texts[url]
        out: Tuple[str, str, dict] = ("", "not-fetched", {})
        if length:
            try:
                r = self._request("GET", url)
                out = _pdf_text(r.content, url) if r.status_code == 200 else (
                    "", "http-%d" % r.status_code, {})
            except requests.RequestException as e:
                out = ("", "download-failed", {})
                self._warn("GET %s failed (%s) -- no text" % (url, type(e).__name__))
        if not out[0] and length:
            self._warn("no text from %s (%s)" % (url, out[1]))
        self._texts[url] = out
        return out

    def _doc(self, title: str, href: str, section: str, urdu: str = "",
             **meta) -> Optional[RegulatoryDocument]:
        if href:
            try:
                length, modified, basis = self._stamp(href)
            except _NotAFile:
                self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % href)
                return None
            key = "%s|%s|%s|%s" % (href, title, length, modified)
            if modified:
                # The shape dynamic_crawler/fingerprint.version_token writes.
                meta["version_token"] = "%s|%s" % (modified, length)
        else:
            length, basis = "", "title (no file)"
            key = "|%s" % title
        if urdu:
            try:
                ulen, umod, _ = self._stamp(urdu)
                key += "|urdu:%s|%s|%s" % (urdu, ulen, umod)
                basis += "|urdu url|urdu length|urdu last-modified"
            except _NotAFile:
                self._warn("Urdu link %s answers with a web page -- left off the row" % urdu)
                urdu = ""
        text_meta = {}
        if href and self.extract_text:
            text, origin, info = self._text_for(href, length, content_key(key))
            text_meta = {"content_text": text, "text_chars": len(text),
                         "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}}
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=LABEL,
            title=title,
            document_url=href,
            urdu_url=urdu or None,
            source_page_url=self.seed_url,
            file_type="PDF" if href else None,
            doc_path=[self.regulator, self.source_system, title],
            content_hash=content_key(key),
            extra_meta={
                "section_path": section,
                "record_kind": "document",
                **{k: v for k, v in meta.items() if v},
                "hash_basis": basis,
                **({"file_stamp": length} if length else {}),
                **text_meta,
            },
        )

    # ------------------------------------------------------------------ #
    @staticmethod
    def _content(page: BeautifulSoup, url: str):
        head = page.find("section", class_="inner-header")
        body = head.find_next_sibling("section") if head else None
        block = body.find(class_="col-md-12") if body else None
        if block is None or not block.find("li"):
            raise RuntimeError("no list after the page header on %s -- the page "
                               "changed shape" % url)
        return block

    def _items(self, block, base: str, section: str, depth: int) -> List[RegulatoryDocument]:
        docs: List[RegulatoryDocument] = []
        for li in block.find_all("li"):
            heading = li.find_parent(["ul", "ol"]).find_previous_sibling("p")
            where = "%s > %s" % (section, _text(heading)) if depth == 0 and heading else section
            links = [(a, urljoin(base, a["href"].strip())) for a in li.find_all("a", href=True)
                     if re.search(r"[A-Za-z]", _text(a)) and a["href"].strip() != "#"]
            pdfs = [(a, u) for a, u in links if _is_pdf(u)]
            pages = [(a, u) for a, u in links if "/Detail/" in u]
            if pages and not pdfs:
                if depth:
                    self._warn("sub-page item links another page, not followed: %r" % _text(li)[:80])
                    continue
                a, u = pages[0]
                sub = self._soup(u)
                docs += self._items(self._content(sub, u), u, "%s > %s" % (where, _text(a)), 1)
                continue
            eng = next((u for a, u in pdfs if re.search(r"english version", _text(a), re.I)), "")
            urd = next((u for a, u in pdfs if re.search(r"urdu version", _text(a), re.I)), "")
            if eng:
                title = _LANG_LINKS.sub("", _text(li)).strip()
                docs.append(self._doc(title, eng, where, urd, found_on=base))
            elif pdfs:
                if len(pdfs) > 1:
                    self._warn("%d files in one item, first kept: %r" % (len(pdfs), _text(li)[:80]))
                a, u = pdfs[0]
                docs.append(self._doc(_text(a), u, where, found_on=base))
            else:
                docs.append(self._doc(_text(li), "", where, found_on=base,
                                      text_status="no file: the site lists this item without a link"))
        return docs

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._stamps, self._texts, self._sent = [], {}, {}, 0
        page = self._soup(self.seed_url)
        found = self._items(self._content(page, self.seed_url), self.seed_url, LABEL, 0)
        docs = [d for d in found if d is not None]
        # Any count is a reading of the site; a short one is the orchestrator's
        # completeness gate to judge. Zero rows is a broken read; rows left out
        # with a coverage gap are not.
        if not found:
            raise RuntimeError("FOP: no rows on %s -- the page changed shape" % self.seed_url)
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "unread": 0,
                    "blocked_pages": 0, "weak_hashes": weak,
                    "requests": self._sent, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("FOPCrawler -> %d document(s), %d weak hash(es), %d request(s), %.0fs",
                    len(docs), weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
