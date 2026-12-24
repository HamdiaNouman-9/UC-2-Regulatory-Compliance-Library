# -*- coding: utf-8 -*-
"""Karachi Metropolitan Corporation (KMC): Laws, Acts & Ordinance; Office Orders / Circulars.

Scope: Law, Acts, Ordinance, Orders, Circulars. The five names are two pages,
both server-rendered WordPress, no API behind them:

    listing  page                   site label                  rows (2026-12-22)
    laws     /laws-acts-ordinance/  Laws, Acts & Ordinance      1
    orders   /notifications/        Office Orders / Circulars   189 (7 with a file)

Laws: a Ninja Table rendered in the HTML. Its link cell is escaped HTML text,
so the file URL is read from the cell text. The one row is labelled "Sindh
Local Government Ordinance" (2013) but the PDF is the Sindh Local Government
Act, 2013. The title keeps the site label; reference_no carries the Act
number read from the PDF text.

Orders: one table of date, description and download. 182 of 189 rows have no
file ("-"); they are kept as rows without a file, so the table is complete.
Titles are the description as shown, with the site's trailing "...." dropped.
A description listed on more than one date (5 of them, 10 rows) takes its date
in the title, "Circular (2023-02-15)", so the workbook's default identity keeps
the rows apart. A row may gain a file later, so the source's identity is
(doc_path, title, published_date), set in config/sources/kmc.yml.

A PDF's text goes in extra_meta content_text through the shared extractor; a
PDF with no readable text is OCR'd in English, then Urdu+English, as the CDA
crawler does. Text is cached by row fingerprint under output/.cache/kmc_text.
The orders' files are JPEG scans: not downloaded and not OCR'd, as KDA treats
its images (the MLCU precedent); extra_meta text_status says so.

Hash: url|title|date|Content-Length|Last-Modified from a HEAD on the file;
title|date for a row without a file. The files' Last-Modified are real upload
times, so a same-size replacement still moves the hash. A HEAD that fails for
any reason but 404 is retried, then stops the crawl; one that answers with a
web page leaves the row out with a coverage gap warning.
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
from collections import Counter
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
_CUT = re.compile(r"\s*(\.{3,}|\u2026)\s*$")
_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_HREF = re.compile(r"""href\s*=\s*["']([^"']+)["']""", re.I)
_ACT_NO = re.compile(r"SINDH\s+ACT\s+NO\.?\s*([IVXLCDM]+)\s+OF\s+(\d{4})", re.I)

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Karachi Metropolitan Corporation (KMC)"
BASE = "https://kmc.gos.pk/"

#: listing -> (page, the site's label for it)
LISTINGS: Dict[str, Tuple[str, str]] = {
    "laws": ("laws-acts-ordinance/", "Laws, Acts & Ordinance"),
    "orders": ("notifications/", "Office Orders / Circulars"),
}


_IMAGE_EXTS = (".jpg", ".jpeg", ".png")
_GONE = (404, 410)                # a file or page the site no longer has
_RETRY_WAITS = (5, 20)            # seconds before the 2nd and 3rd attempt
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "kmc_text"

#: Mean tesseract confidence below which English OCR is taken as unread (the
#: CDA measure: Urdu scans score about 24 in English, English text 68 and up).
_MIN_ENG_CONF = 40


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _text(el) -> str:
    """Display text, pipe-free: " | " is doc_path's separator in the workbook."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _ext(url: str) -> str:
    path = urlsplit(url).path.lower()
    return path[path.rfind("."):] if "." in path.rsplit("/", 1)[-1] else ""


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


def _ocr_image(img, langs: str) -> Tuple[str, List[float]]:
    """(text, word confidences) of one image, lines kept in tesseract's order."""
    import pytesseract
    d = pytesseract.image_to_data(img, lang=langs, timeout=180,
                                  output_type=pytesseract.Output.DICT)
    lines: Dict[tuple, List[str]] = {}
    conf: List[float] = []
    for i, w in enumerate(d["text"]):
        if w.strip() and float(d["conf"][i]) >= 0:
            lines.setdefault((d["block_num"][i], d["par_num"][i], d["line_num"][i]), []).append(w)
            conf.append(float(d["conf"][i]))
    return "\n".join(" ".join(ws) for ws in lines.values()), conf


def _ocr_pages(images, langs: str) -> Tuple[str, int, float]:
    """(text, pages kept, mean confidence), pages filtered as the shared extractor does."""
    from processor.Text_Extractor import OCRProcessor
    kept, conf = [], []
    for n, img in enumerate(images, 1):
        try:
            t, c = _ocr_image(img, langs)
        except RuntimeError as e:      # pytesseract's timeout
            logger.warning("KMC OCR page %d (%s): %s", n, langs, e)
            continue
        if not OCRProcessor._is_bad_page(t):
            kept.append("PAGE %d\n%s" % (n, t))
            conf += c
    return "\n\n".join(kept), len(kept), (sum(conf) / len(conf) if conf else 0.0)


def _pdf_pages(path: str):
    """Each PDF page rendered as the shared extractor renders it for OCR."""
    import math
    import fitz
    from PIL import Image
    from processor.Text_Extractor import OCR_DPI, OCR_MAX_PIXELS
    with fitz.open(path) as doc:
        for page in doc:
            scale = OCR_DPI / 72
            area = page.rect.width * page.rect.height * scale * scale
            if area > OCR_MAX_PIXELS:
                scale *= math.sqrt(OCR_MAX_PIXELS / area)
            pix = page.get_pixmap(matrix=fitz.Matrix(scale, scale))
            yield Image.frombytes("RGB", (pix.width, pix.height), pix.samples)


def _fallback_ocr(pages_of, url: str) -> Tuple[str, dict]:
    """English, then Urdu+English if English is empty or unreadable."""
    from processor.Text_Extractor import OCRProcessor
    have = OCRProcessor.installed_languages()
    for langs in ("eng", "urd+eng"):
        if not all(x in have for x in langs.split("+")):
            logger.warning("KMC no %s traineddata; %s stays empty", langs, url[-60:])
            break
        pages = list(pages_of())
        raw, kept, conf = _ocr_pages(pages, langs)
        if langs == "eng" and conf < _MIN_ENG_CONF:
            continue
        text = _clean(raw)
        if text:
            return text, {"pages": len(pages), "good_pages": kept, "ocr_pages": kept,
                          "ocr_langs": langs}
    return "", {}


def _file_text(body: bytes, url: str) -> Tuple[str, str, dict]:
    """(text, origin, page counts) for one PDF."""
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
        if not text:
            text, fb = _fallback_ocr(lambda: _pdf_pages(str(tmp)), url)
            info.update(fb)
        return (text, "pdf", info) if text else ("", "no-pages-read", info)
    except Exception as e:
        logger.warning("KMC text extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class KMCCrawler:
    """One KMC page; see the module docstring."""

    def __init__(
        self,
        listing: str,
        regulator: str = REGULATOR,
        source_system: Optional[str] = None,
        #: One HEAD per file for Content-Length.
        fetch_stamps: bool = True,
        #: One GET per file, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/kmc_text.
        text_cache_dir: str = "",
        timeout: float = 60.0,
    ):
        if listing not in LISTINGS:
            raise ValueError("listing must be one of %s" % sorted(LISTINGS))
        self.listing = listing
        page, self.label = LISTINGS[listing]
        self.seed_url = BASE + page
        self.regulator = regulator
        self.source_system = source_system or self.label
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
        logger.warning("KMC %s: %s", self.listing, msg)

    def _request(self, method: str, url: str) -> requests.Response:
        """One paced request, retried on network errors, 5xx and throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url)
            self._sent += 1
            try:
                r = self.session.request(method, url, timeout=self.timeout,
                                         allow_redirects=True)
            except requests.RequestException as e:
                if last:
                    raise
                self._warn("%s %s: %s, retrying" % (method, url, type(e).__name__))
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
                "KMC listing answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (r.status_code, r.url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER)

    def _stamp(self, url: str) -> Tuple[str, str, str]:
        """(Content-Length, Last-Modified, basis) for a file, from its HEAD; once
        per URL. Any file type is stamped; a web page answering raises _NotAFile."""
        if url in self._stamps:
            return self._stamps[url]
        out = ("", "", "url|title|date (WEAK)")
        if self.fetch_stamps:
            r = self._request("HEAD", url)
            ctype = (r.headers.get("Content-Type") or "").lower()
            length = (r.headers.get("Content-Length") or "").strip()
            if r.status_code == 200 and "html" in ctype:
                raise _NotAFile(url)
            if r.status_code == 200 and length:
                out = (length, (r.headers.get("Last-Modified") or "").strip(),
                       "url|title|date|length|last-modified")
            elif r.status_code in _GONE:
                self._warn("HEAD %s: HTTP %d -- weak hash" % (url, r.status_code))
            else:
                raise RuntimeError(
                    "KMC HEAD %s: HTTP %d, %r -- refusing a weak hash that would "
                    "move on the next good run" % (url, r.status_code, ctype))
        self._stamps[url] = out
        return out

    def _cache_path(self, fp: str) -> pathlib.Path:
        # The fingerprint moves with the url, title, date or file stamp, which is
        # when the text needs reading again.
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
                out = _file_text(r.content, url) if r.status_code == 200 else (
                    "", "http-%d" % r.status_code, {})
            except requests.RequestException as e:
                out = ("", "download-failed", {})
                self._warn("GET %s failed (%s) -- no text" % (url, type(e).__name__))
        if not out[0] and length:
            self._warn("no text from %s (%s)" % (url, out[1]))
        self._texts[url] = out
        return out

    def _doc(self, title: str, href: str, date: str = "", year: str = "",
             **meta) -> Optional[RegulatoryDocument]:
        modified = ""
        if href:
            try:
                length, modified, basis = self._stamp(href)
            except _NotAFile:
                self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % href)
                return None
            key = "%s|%s|%s|%s|%s" % (href, title, date or year, length, modified)
            if modified:
                # The shape dynamic_crawler/fingerprint.version_token writes.
                meta["version_token"] = "%s|%s" % (modified, length)
        else:
            length, basis = "", "title|date (no file)"
            key = "|%s|%s" % (title, date)
        text_meta, text = {}, ""
        ext = _ext(href)
        if ext in _IMAGE_EXTS:
            meta["text_status"] = "no text: image file, not OCR'd (MLCU precedent)"
        elif href and self.extract_text:
            text, origin, info = self._text_for(href, length, content_key(key))
            text_meta = {"content_text": text, "text_chars": len(text),
                         "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}}
        act = _ACT_NO.search(text[:5000]) if self.listing == "laws" else None
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.label,
            title=title,
            document_url=href,
            reference_no=("Sindh Act No. %s of %s" % (act.group(1).upper(), act.group(2))
                          if act else None),
            published_date=date or None,
            year=(date[:4] if date else year) or None,
            source_page_url=self.seed_url,
            file_type=(ext[1:].upper() if ext else None),
            doc_path=[self.regulator, self.label, title],
            content_hash=content_key(key),
            extra_meta={
                "section_path": self.label,
                "record_kind": "document",
                **{k: v for k, v in meta.items() if v},
                "hash_basis": basis,
                **({"file_stamp": length} if length else {}),
                **text_meta,
            },
        )

    # ------------------------------------------------------------------ #
    def _laws(self, page: BeautifulSoup) -> List[RegulatoryDocument]:
        rows = page.select("table.ninja_footable tr[data-row_id]")
        if not rows:
            raise RuntimeError("no Ninja Table rows on %s -- the page changed shape"
                               % self.seed_url)
        docs = []
        for tr in rows:
            cells = tr.find_all("td")
            if len(cells) < 4:
                self._warn("coverage gap: row %s has %d cells, left out"
                           % (tr.get("data-row_id"), len(cells)))
                continue
            name, year = _text(cells[1]), _text(cells[2])
            a = cells[3].find("a", href=True)
            m = None if a else _HREF.search(cells[3].get_text())
            href = urljoin(self.seed_url, (a["href"] if a else m.group(1) if m else "").strip())
            if href == self.seed_url:
                self._warn("row %r has no file link" % name[:80])
                href = ""
            title = ("%s %s" % (name, year)).strip() if year and year not in name else name
            docs.append(self._doc(title, href, year=year[:4] if year.isdigit() else ""))
        return docs

    def _orders(self, page: BeautifulSoup) -> List[RegulatoryDocument]:
        body = page.find(id="recordsBody")
        if body is None:
            raise RuntimeError("no #recordsBody on %s -- the page changed shape"
                               % self.seed_url)
        rows, seen = [], set()
        for tr in body.find_all("tr"):
            cells = tr.find_all("td", recursive=False)
            if len(cells) != 3:
                self._warn("coverage gap: row with %d cells, left out: %r"
                           % (len(cells), _text(tr)[:80]))
                continue
            date, desc = _text(cells[0]), _CUT.sub("", _text(cells[1]))
            if not _ISO.match(date):
                self._warn("unparsed date %r on %r" % (date, desc[:60]))
                date = ""
            a = cells[2].find("a", href=True)
            href = urljoin(self.seed_url, a["href"].strip()) if a else ""
            if (date, desc) in seen:
                self._warn("listed twice, kept once: %s %r" % (date, desc[:80]))
                continue
            seen.add((date, desc))
            rows.append((date, desc, href))
        # A description listed on more than one date takes its date in the title,
        # so the workbook's (document_url, doc_path, title) keeps the rows apart.
        repeats = {d for d, n in Counter(desc for _, desc, _ in rows).items() if n > 1}
        return [self._doc(
                    "%s (%s)" % (desc, date) if desc in repeats and date else desc,
                    href, date,
                    text_status="" if href else "no file: the site lists this row without a download")
                for date, desc, href in rows]

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._stamps, self._texts, self._sent = [], {}, {}, 0
        page = self._soup(self.seed_url)
        found = getattr(self, "_" + self.listing)(page)
        docs = [d for d in found if d is not None]
        # Any count is a reading of the site; a short one is the orchestrator's
        # completeness gate to judge. Zero rows is a broken read; rows left out
        # with a coverage gap are not.
        if not found:
            raise RuntimeError("KMC %s: no rows on %s -- the page changed shape"
                               % (self.listing, self.seed_url))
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
        logger.info("KMCCrawler[%s] -> %d document(s), %d weak hash(es), %d "
                    "request(s), %.0fs", self.listing, len(docs), weak,
                    self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
