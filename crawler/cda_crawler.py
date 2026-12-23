# -*- coding: utf-8 -*-
"""Capital Development Authority Islamabad (CDA): By-Laws, Ordinance, Public Notices.

Scope: By-Laws, Ordinance, Notification. "Notification" has no page of that
name; Public Notices is the closest match, both tabs, Archive included. One
source per page, all server-rendered Laravel pages, no API behind them:

    listing    page                         site label              rows (2026-12-20)
    bylaws     /public/lawsAndRegulations   By-Laws & Regulations   21
    ordinance  /public/cdaOrdinance         CDA Ordinance 1960      1
    notices    /public/publicNotices        Public Notices          341 (338 Active, 4 Archive, 1 repeat)

One row per PDF. Titles:
  - By-Laws: the card label as the site shows it, trailing "..." dropped.
    The site cuts 16 of 21 at ~55 characters and has no
    fuller name; the `title` attribute two cards carry is ignored (card 1's
    names a different document).
  - Public Notices: the listing label; when the listing cuts it ("..."), the
    full title from the notice's Details page (111 of 342), which is the same
    text uncut. Ten cut notices have no Details page and keep the cut label.
    Each full title is kept under output/.cache/cda_titles by Details URL; if
    that page later goes or names something else, the kept title is used so
    the row's identity holds. With no kept title the cut label is used.
  - Ordinance: the link text before "Updated:"; the date after it is a
    revision date, so it goes in last_updated_date, not published_date.

Each PDF's text goes in extra_meta content_text, so the workbook and the
library carry searchable text, as the MLCU/MLSD/LMRA/NBR crawlers do. It is
read by the orchestrator's own extractor, OCR included: the workbook's version rows
only carry text the crawler puts there. The text does not enter the hash.
A PDF that yields nothing (an unreadable text layer stops the extractor from
trying OCR) is OCR'd page by page in English, then in Urdu+English if that is
empty or unreadable; English first because Urdu misreads English figures.
Text is cached by row fingerprint under output/.cache/cda_text, as CBI does,
so a weekly run downloads only new or changed files.

Hash: url|title|Content-Length from a HEAD on the file. Last-Modified is left
out: every file reports the same 25 Aug 2025 07:29 (a bulk deploy), so a
redeploy would mark every row modified.

A Details page or file HEAD that fails for any reason but 404 is retried, then
stops the crawl: keeping the cut title or a weak hash instead would change the
row's identity or hash on the next good run (measured in export 5, 2026-12-21).

The four Archive notices link to a bare /public/storage, not a file. They are
kept as rows without a file, so the Archive tab is complete.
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
_CUT = re.compile(r"\s*(\.\.\.|\u2026)\s*$")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Capital Development Authority Islamabad (CDA)"
BASE = "https://www.cda.gov.pk/public/"

#: listing -> (page, the site's label for it)
LISTINGS: Dict[str, Tuple[str, str]] = {
    "bylaws": ("lawsAndRegulations", "By-Laws & Regulations"),
    "ordinance": ("cdaOrdinance", "CDA Ordinance 1960"),
    "notices": ("publicNotices", "Public Notices"),
}


_DATE_FMT = "%d %b, %Y"          # 16 Dec, 2026
_FILE_EXTS = (".pdf", ".doc", ".docx", ".xls", ".xlsx", ".jpg", ".jpeg", ".png")
_GONE = (404, 410)                # a file or page the site no longer has
_RETRY_WAITS = (5, 20)            # seconds before the 2nd and 3rd attempt
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
#: Extracted text kept between runs, one JSON file per row fingerprint, as
#: crawler/cbi_crawler.py does. A cache under output/ (gitignored): delete it
#: and the next run downloads every file again.
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "cda_text"
_TITLE_CACHE = _TEXT_CACHE.parent / "cda_titles"


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _text(el) -> str:
    """Display text, pipe-free: " | " is doc_path's separator in the workbook."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _is_file(url: str) -> bool:
    return urlsplit(url).path.lower().endswith(_FILE_EXTS)


def _file_type(url: str) -> Optional[str]:
    ext = urlsplit(url).path.rpartition(".")[2].upper()
    return ext if url and 2 <= len(ext) <= 4 else None


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


#: Mean tesseract confidence below which English OCR is taken as unread: Urdu
#: scans score about 24 in English, English and mixed notices 68 and up.
_MIN_ENG_CONF = 40


def _ocr_all(path: str, langs: str) -> Tuple[str, int, int, float]:
    """(text, pages kept, pages, mean word confidence) with every page OCR'd in
    `langs`, rendered and filtered as the shared extractor does, whose language
    is process-wide."""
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
                logger.warning("CDA OCR page %d (%s): %s", n, langs, e)
                continue
            lines: Dict[tuple, List[str]] = {}
            page_conf = []
            for i, w in enumerate(d["text"]):
                if w.strip() and float(d["conf"][i]) >= 0:
                    key = (d["block_num"][i], d["par_num"][i], d["line_num"][i])
                    lines.setdefault(key, []).append(w)
                    page_conf.append(float(d["conf"][i]))
            t = "\n".join(" ".join(ws) for ws in lines.values())
            if not OCRProcessor._is_bad_page(t):
                kept.append("PAGE %d\n%s" % (n, t))
                conf += page_conf
        pages = len(doc)
    return "\n\n".join(kept), len(kept), pages, (sum(conf) / len(conf) if conf else 0.0)


def _pdf_text(body: bytes, url: str) -> Tuple[str, str, dict]:
    """(text, origin, page counts) for one PDF, via the orchestrator's extractor,
    then the English-then-Urdu fallback when that yields nothing."""
    tmp = pathlib.Path(tempfile.mkstemp(suffix=".pdf")[1])
    try:
        tmp.write_bytes(body)
        try:
            from processor.Text_Extractor import OCRProcessor   # heavy: cv2, pytesseract
            text, meta = OCRProcessor.extract_text_from_pdf_smart(pdf_path=str(tmp))
            langs = OCRProcessor.ocr_langs()
            meta = meta or {}
            info = {"pages": int(meta.get("total_pages") or 0),
                    "good_pages": int(meta.get("good_pages") or 0),
                    "ocr_pages": int(meta.get("ocr_pages") or 0),
                    "ocr_langs": langs}
            text = _clean(text)
            have = OCRProcessor.installed_languages()
            for fb in ("eng", "urd+eng"):
                if text:
                    break
                if not all(x in have for x in fb.split("+")):
                    logger.warning("CDA no %s traineddata; %s stays empty", fb, url[-60:])
                    break
                raw, kept, pages, conf = _ocr_all(str(tmp), fb)
                if fb == "eng" and conf < _MIN_ENG_CONF:
                    continue    # Urdu read as Latin: passes the page filter, means nothing
                text = _clean(raw)
                if text:
                    info.update(pages=pages, good_pages=kept, ocr_pages=kept, ocr_langs=fb)
        except Exception as e:
            logger.warning("CDA pdf extraction failed %s: %s", url[-60:], e)
            return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass
    return (text, "pdf", info) if text else ("", "no-pages-read", info)


def _date(raw: str) -> Optional[str]:
    try:
        return datetime.strptime(raw.strip(), _DATE_FMT).date().isoformat()
    except ValueError:
        return None


class CDACrawler:
    """One CDA page; see the module docstring."""

    def __init__(
        self,
        listing: str,
        regulator: str = REGULATOR,
        source_system: Optional[str] = None,
        #: One HEAD per file for Content-Length.
        fetch_stamps: bool = True,
        #: One GET per file, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/cda_text.
        text_cache_dir: str = "",
        #: Where full notice titles are kept by Details URL; empty = output/.cache/cda_titles.
        title_cache_dir: str = "",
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
        self.title_cache_dir = pathlib.Path(title_cache_dir) if title_cache_dir else _TITLE_CACHE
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
        logger.warning("CDA %s: %s", self.listing, msg)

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
            body = r.text[:3000] if method != "HEAD" else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if last:
                    raise
        return r

    def _soup(self, url: str, what: str, gone_ok: bool = False) -> Optional[BeautifulSoup]:
        r = self._request("GET", url)
        if gone_ok and r.status_code in _GONE:
            return None
        if r.status_code != 200:
            raise RuntimeError(
                "CDA %s answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (what, r.status_code, r.url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER)

    def _stamp(self, url: str) -> Tuple[str, str]:
        """(Content-Length, basis) for a file, from its HEAD; once per URL. Any
        file type is stamped; a web page answering raises _NotAFile."""
        if url in self._stamps:
            return self._stamps[url]
        out = ("", "url|title (WEAK)")
        if self.fetch_stamps:
            r = self._request("HEAD", url)
            ctype = (r.headers.get("Content-Type") or "").lower()
            length = (r.headers.get("Content-Length") or "").strip()
            if r.status_code == 200 and "html" in ctype:
                raise _NotAFile(url)
            if r.status_code == 200 and length:
                out = (length, "url|title|length")
            elif r.status_code in _GONE:
                self._warn("HEAD %s: HTTP %d -- weak hash" % (url, r.status_code))
            else:
                raise RuntimeError(
                    "CDA HEAD %s: HTTP %d, %r -- refusing a weak hash that would "
                    "move on the next good run" % (url, r.status_code, ctype))
        self._stamps[url] = out
        return out

    def _cache_path(self, fp: str) -> pathlib.Path:
        # The fingerprint is the key: it moves with the url, title or file size,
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
            self._warn("could not cache text of %s (%s)" % (url, e))

    def _text_for(self, url: str, length: str, fp: str) -> Tuple[str, str, dict]:
        """The file's text: from the cache by fingerprint, else downloaded once per
        URL; files whose HEAD failed are not fetched. Only text is cached."""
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
                if r.status_code == 200 and r.content[:5] == b"%PDF-":
                    out = _pdf_text(r.content, url)
                elif r.status_code == 200:
                    out = ("", "not-a-pdf", {})
                else:
                    out = ("", "http-%d" % r.status_code, {})
            except requests.RequestException as e:
                out = ("", "download-failed", {})
                self._warn("GET %s failed (%s) -- no text" % (url, type(e).__name__))
        if not out[0] and length:
            self._warn("no text from %s (%s)" % (url, out[1]))
        self._texts[url] = out
        return out

    def _doc(self, title: str, href: str, section: str, published: Optional[str] = None,
             **meta) -> Optional[RegulatoryDocument]:
        if href:
            try:
                length, basis = self._stamp(href)
            except _NotAFile:
                self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % href)
                return None
            key = "%s|%s|%s" % (href, title, length)
        else:
            length, basis = "", "title|date (no file)"
            key = "|%s|%s" % (title, published or "")
        text_meta = {}
        if href and self.extract_text:
            text, origin, info = self._text_for(href, length, content_key(key))
            text_meta = {"content_text": text, "text_chars": len(text),
                         "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}}
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.label,
            title=title,
            document_url=href,
            published_date=published,
            year=published[:4] if published else None,
            source_page_url=self.seed_url,
            file_type=_file_type(href),
            doc_path=[self.regulator, self.label, title],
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
    def _bylaws(self, page: BeautifulSoup) -> List[RegulatoryDocument]:
        cards = page.select("div.relatedgovCard")
        if not cards:
            raise RuntimeError("no div.relatedgovCard on %s -- the page changed shape"
                               % self.seed_url)
        docs = []
        for card in cards:
            label, a = card.select_one("div.relateText p"), card.select_one("a[href]")
            if a is None:
                self._warn("card with no link: %r" % _text(label)[:80])
                continue
            href = urljoin(self.seed_url, a["href"].strip())
            title = _CUT.sub("", _text(label)) or href.rsplit("/", 1)[-1]
            docs.append(self._doc(title, href, self.label))
        return docs

    def _ordinance(self, page: BeautifulSoup) -> List[RegulatoryDocument]:
        head = next((h for h in page.find_all("h3") if _text(h) == self.label), None)
        if head is None:
            raise RuntimeError("no %r heading on %s -- the page changed shape"
                               % (self.label, self.seed_url))
        docs = []
        for a in head.find_all_next("a", href=True):
            if a.find_previous("h3") is not head:
                break                        # past the section: "Related Links"
            href = urljoin(self.seed_url, a["href"].strip())
            if not _is_file(href):
                continue
            title, _, updated = _text(a).partition("Updated:")
            docs.append(self._doc(title.strip() or self.label, href, self.label,
                                  last_updated_date=_date(updated)))
        return docs

    def _title_path(self, detail_url: str) -> pathlib.Path:
        return self.title_cache_dir / ("%s.json" % hashlib.sha1(detail_url.encode("utf-8")).hexdigest())

    def _kept_title(self, detail_url: str, cut: str) -> str:
        """The full title last read from this Details page, if it still extends
        the listing's cut label; else ""."""
        try:
            blob = json.loads(self._title_path(detail_url).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return ""
        full = blob.get("title") or ""
        return full if blob.get("detail_url") == detail_url and full.startswith(cut[:40]) else ""

    def _keep_title(self, detail_url: str, full: str) -> None:
        path = self._title_path(detail_url)
        try:
            if json.loads(path.read_text(encoding="utf-8")).get("title") == full:
                return
        except (OSError, ValueError):
            pass
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"detail_url": detail_url, "title": full},
                                       ensure_ascii=False), encoding="utf-8")
        except OSError as e:
            self._warn("title cache not written for %s: %s" % (detail_url, e))

    def _full_title(self, detail_url: str, cut: str) -> str:
        """The uncut title from a notice's Details page. If the page is gone or
        names something else, the title last read from it; the cut label only
        when none was kept. A failed fetch stops the run instead."""
        page = self._soup(detail_url, "notice details", gone_ok=True)
        full = _text(page.select_one("h4.fw-bold")) if page is not None else ""
        if full and full.startswith(cut[:40]):
            self._keep_title(detail_url, full)
            return full
        why = "gone" if page is None else "title %r does not extend %r" % (full[:60], cut[:60])
        kept = self._kept_title(detail_url, cut)
        if kept:
            self._warn("details %s: %s -- last full title kept" % (detail_url, why))
            return kept
        self._warn("details %s: %s -- cut title kept" % (detail_url, why))
        return cut

    def _tabs(self, page: BeautifulSoup) -> List[Tuple[BeautifulSoup, str]]:
        """(pane, tab label) for every tab the page shows, so a tab the site adds
        is read and one it drops reads as its rows gone."""
        tabs = []
        for button in page.select("[role=tab][data-bs-target^='#']"):
            target = button["data-bs-target"]
            pane = page.select_one("div.tab-pane%s" % target)
            if pane is None:
                self._warn("coverage gap: tab %r has no pane %s" % (_text(button), target))
                continue
            tabs.append((pane, _text(button) or target.lstrip("#")))
        if not tabs:
            raise RuntimeError("no notice tabs on %s -- the page changed shape" % self.seed_url)
        return tabs

    def _notices(self, page: BeautifulSoup) -> List[RegulatoryDocument]:
        docs, seen = [], set()
        for pane, tab in self._tabs(page):
            for li in pane.select("li.list-group-item"):
                label = _text(li.find("strong"))
                raw_date = _text(li.find("small"))
                links = [urljoin(self.seed_url, a["href"].strip())
                         for a in li.find_all("a", href=True)]
                detail = next((u for u in links if "/publicNotices/" in u), "")
                files = [u for u in links if _is_file(u)]
                href = next((u for u in files if u.lower().endswith(".pdf")),
                            files[0] if files else "")
                if (href, label, raw_date) in seen:
                    self._warn("listed twice, kept once: %s %r"
                                          % (raw_date, label[:80]))
                    continue
                seen.add((href, label, raw_date))
                title = label
                if _CUT.search(label):
                    cut = _CUT.sub("", label)
                    title = self._full_title(detail, cut) if detail else cut
                published = _date(raw_date)
                if published is None:
                    self._warn("unparsed date %r on %r" % (raw_date, label[:60]))
                docs.append(self._doc(
                    title, href, "%s > %s" % (self.label, tab), published,
                    detail_url=detail, listing_date=raw_date,
                    text_status="" if href else
                    "no file: the site links this notice to a bare /public/storage"))
        return docs

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._stamps, self._texts, self._sent = [], {}, {}, 0
        page = self._soup(self.seed_url, "listing")
        found = getattr(self, "_" + self.listing)(page)
        docs = [d for d in found if d is not None]
        # Any count is a reading of the site; a short one is the orchestrator's
        # completeness gate to judge. Zero rows is a broken read; rows left out
        # with a coverage gap are not.
        if not found:
            raise RuntimeError("CDA %s: no rows on %s -- the page changed shape"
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
        logger.info("CDACrawler[%s] -> %d document(s), %d weak hash(es), %d "
                    "request(s), %.0fs", self.listing, len(docs), weak,
                    self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
