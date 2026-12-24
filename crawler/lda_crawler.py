# -*- coding: utf-8 -*-
"""Lahore Development Authority (LDA): Amendments, Rules, Regulations, Gazette,
Auction and Proforma documents from the Downloads page.

None of the six is a page on lda.gop.pk. All six are kinds of document in the
"Documents" table on /downloads (31 PDFs, 2026-12-22), so the crawl is that
table, keeping the rows whose site title names one of the six (22 of 31). The
other nine (two Acts, RFP/RFQs, an advertisement, a questionnaire, a roads
vision, a declaration) are out of scope. "Performa" is the four "Proforma
for ..." documents, not the separate One Window Application Forms table, which
is application paperwork. The Auction page itself redirects to a "coming soon"
page, so its one document is the Auction row of this table.

The site is Laravel + Inertia (React). The Documents list is not in the page
data: it is a constant in the Downloads page's JavaScript chunk, whose file
name changes on every deploy. The crawler follows the page's own script chain
to that chunk and reads three constants from it: the file list, the title
overrides and the typo fixes. Titles are built exactly as the page builds
them. Admin-added documents (page data `managedDocuments`, empty today) join
the same table and are kept by the same rule.

Each file is downloaded on every run: the files carry no Content-Length,
Last-Modified or ETag, so the hash is url|title|sha256 of the file. The 22
files are ~56 MB and download in about a minute. Text goes in extra_meta
content_text through the orchestrator's extractor, OCR included, with the
English-then-Urdu fallback for files that yield nothing. It is cached by the
file's sha256 under output/.cache/lda_text, so only a changed file is read
again. The text does not enter the hash.

Two files are broken on the site and kept without text: the Auction PDF is
stored cut off at exactly 5 MiB, and "LDA Advisors Appointment Regulation
2013" is a saved Wayback Machine page under a .pdf name. text_origin says so.

A request that fails for any reason but 404 is retried, then stops the crawl:
a weak hash instead would move the row on the next good run.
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
from urllib.parse import quote, urljoin

import requests
from bs4 import BeautifulSoup

from crawler.fingerprint import stamp_content_hashes
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Lahore Development Authority (LDA)"
BASE = "https://lda.gop.pk"
SEED = BASE + "/downloads"
FILE_BASE = BASE + "/downloads/file/"
LABEL = "Documents"                      # the table's heading on /downloads
SECTION = "Downloads > Documents"

#: The six document types in scope, matched on the site's title.
KEEP = re.compile(r"(?<![a-z])(amendments?|rules?|regulations?|gazette|auction|proforma)(?![a-z])",
                  re.I)


_GONE = (404, 410)
_RETRY_WAITS = (5, 20)            # seconds before the 2nd and 3rd attempt
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
#: Extracted text kept between runs, one JSON file per file sha256. A cache
#: under output/ (gitignored): delete it and the next run reads every file again.
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "lda_text"

#: The Downloads chunk's constants: file list, title overrides, typo fixes.
_CHUNK_CONSTS = re.compile(
    r'"/downloads/file",[\w$]+=(\[[^\]]*\]),[\w$]+=(\{[^}]*\}),[\w$]+=(\[\[.*?\]\]);', re.S)
_TYPO = re.compile(r'\[/\\b(\w+)\\b/gi,"([^"]+)"\]')


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


class _Titles:
    """The page's own title rule (Downloads chunk: z, ze, Qe, j, Ye)."""

    def __init__(self, overrides: Dict[str, str], typos: List[Tuple[str, str]]):
        self.overrides, self.typos = overrides, typos

    def j(self, t: str) -> str:
        r = re.sub(r"\s+", " ", str(t or "")).strip()
        for a, b in self.typos:
            r = re.sub(r"\b%s\b" % re.escape(a), b, r, flags=re.I)
        letters = re.sub(r"[^a-zA-Z]", "", r)
        if letters and len(re.sub(r"[^A-Z]", "", letters)) / len(letters) >= .65:
            return re.sub(r"\b([a-z0-9][a-z0-9']*)",
                          lambda w: "LDA" if w.group(1).upper() == "LDA"
                          else w.group(1)[0].upper() + w.group(1)[1:].lower(),
                          r.lower(), flags=re.I)
        return re.sub(r"\blda\b", "LDA", r, flags=re.I)

    def for_file(self, filename: str) -> str:
        if filename in self.overrides:
            return self.j(self.overrides[filename])
        t = re.sub(r"^\d+\.\s*", "", filename).replace("_", " ")
        return self.j(re.sub(r"\s+", " ", re.sub(r"\.pdf$", "", t, flags=re.I)).strip())


#: Mean tesseract confidence below which English OCR is taken as unread: Urdu
#: scans score about 24 in English, English and mixed documents 68 and up.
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
                logger.warning("LDA OCR page %d (%s): %s", n, langs, e)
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
    if not body.startswith(b"%PDF-"):
        return "", "not-a-pdf", {}
    if b"%%EOF" not in body[-2048:]:
        return "", "truncated-pdf", {}
    tmp = pathlib.Path(tempfile.mkstemp(suffix=".pdf")[1])
    try:
        tmp.write_bytes(body)
        try:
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
                    logger.warning("LDA no %s traineddata; %s stays empty", fb, url[-60:])
                    break
                raw, kept, pages, conf = _ocr_all(str(tmp), fb)
                if fb == "eng" and conf < _MIN_ENG_CONF:
                    continue    # Urdu read as Latin: passes the page filter, means nothing
                text = _clean(raw)
                if text:
                    info.update(pages=pages, good_pages=kept, ocr_pages=kept, ocr_langs=fb)
        except Exception as e:
            logger.warning("LDA pdf extraction failed %s: %s", url[-60:], e)
            return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass
    return (text, "pdf", info) if text else ("", "no-pages-read", info)


class LDACrawler:
    """The Downloads "Documents" table, six document types; see the module docstring."""

    def __init__(
        self,
        regulator: str = REGULATOR,
        source_system: str = LABEL,
        #: Text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by file sha256; empty = output/.cache/lda_text.
        text_cache_dir: str = "",
        timeout: float = 120.0,
    ):
        self.regulator = regulator
        self.source_system = source_system
        self.extract_text = extract_text
        self.text_cache_dir = pathlib.Path(text_cache_dir) if text_cache_dir else _TEXT_CACHE
        self.timeout = timeout
        self.seed_url = SEED
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._sent = 0

    # ------------------------------------------------------------------ #
    def _warn(self, msg: str) -> None:
        self._warnings.append(msg)
        logger.warning("LDA: %s", msg)

    def _request(self, url: str) -> requests.Response:
        """One paced GET, retried on network errors, 5xx and throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url)
            self._sent += 1
            try:
                r = self.session.get(url, timeout=self.timeout, allow_redirects=True)
            except requests.RequestException as e:
                if last:
                    raise
                self._warn("GET %s: %s, retrying" % (url, type(e).__name__))
                continue
            if r.status_code >= 500 and not last:
                self._warn("GET %s: HTTP %d, retrying" % (url, r.status_code))
                continue
            ctype = (r.headers.get("Content-Type") or "").lower()
            body = r.text[:3000] if "html" in ctype or "javascript" in ctype else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if last:
                    raise
        return r

    def _text_of(self, url: str, what: str) -> str:
        r = self._request(url)
        if r.status_code != 200:
            raise RuntimeError("LDA %s answered HTTP %d (%s) -- refusing to report an "
                               "empty source. Do not retry in a loop." % (what, r.status_code, r.url))
        r.encoding = "utf-8"
        return r.text

    def _table(self) -> Tuple[List[Tuple[str, str]], int]:
        """([(title, filename)] in the page's order, rows before filtering)."""
        html = self._text_of(SEED, "Downloads page")
        soup = BeautifulSoup(html, PARSER)
        node = soup.find(attrs={"data-page": True})
        if node is None:
            raise RuntimeError("LDA Downloads page carries no Inertia data-page -- the site changed")
        props = json.loads(node["data-page"]).get("props") or {}
        entry = next((s["src"] for s in soup.find_all("script", src=True)
                      if "/app-inertia-" in s["src"]), None)
        if not entry:
            raise RuntimeError("LDA Downloads page: no app-inertia script -- the site changed")
        entry_js = self._text_of(urljoin(SEED, entry), "entry script")
        main = re.search(r"app-inertia-main-[\w-]+\.js", entry_js)
        if not main:
            raise RuntimeError("LDA entry script names no app-inertia-main chunk")
        main_js = self._text_of(urljoin(urljoin(SEED, entry), main.group(0)), "main bundle")
        chunk = re.search(r"assets/Downloads-[\w-]+\.js", main_js)
        if not chunk:
            raise RuntimeError("LDA main bundle names no Downloads chunk")
        chunk_js = self._text_of(BASE + "/build/" + chunk.group(0), "Downloads chunk")
        m = _CHUNK_CONSTS.search(chunk_js)
        if not m:
            raise RuntimeError("LDA Downloads chunk: file list / overrides / typo fixes not "
                               "found -- the page's code changed; re-read it before fixing")
        files, overrides = json.loads(m.group(1)), json.loads(m.group(2))
        titles = _Titles(overrides, _TYPO.findall(m.group(3)))
        rows = [(titles.for_file(f), f) for f in files]
        listed = {f for f in files}
        for d in props.get("managedDocuments") or []:
            f, t = (d or {}).get("filename"), (d or {}).get("title")
            if not f or not t:
                self._warn("managed document without filename/title: %r" % (d,))
                continue
            if f not in listed:
                rows.append((titles.j(t), f))
                listed.add(f)
        total = len(rows)
        return [(t, f) for t, f in rows if KEEP.search(t)], total

    def _cache_path(self, sha: str) -> pathlib.Path:
        return self.text_cache_dir / ("%s.json" % sha)

    def _cache_read(self, sha: str) -> Optional[Tuple[str, str, dict]]:
        try:
            blob = json.loads(self._cache_path(sha).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        if blob.get("sha256") != sha or not blob.get("text"):
            return None
        return blob["text"], "cache", blob.get("info") or {}

    def _cache_write(self, sha: str, url: str, text: str, info: dict) -> None:
        try:
            path = self._cache_path(sha)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"url": url, "sha256": sha, "chars": len(text),
                                        "info": info, "text": text}, ensure_ascii=False),
                            encoding="utf-8")
        except OSError as e:
            # Once per run: the cache only saves time, and a server that cannot
            # keep it would otherwise log one line per file.
            if not any(w.startswith("could not cache text") for w in self._warnings):
                self._warn("could not cache text of %s (%s) -- text is read anyway; "
                           "further cache failures this run not repeated" % (url, e))

    def _doc(self, title: str, filename: str) -> Optional[RegulatoryDocument]:
        url = FILE_BASE + quote(filename)
        r = self._request(url)
        text_meta: dict = {}
        if r.status_code == 200 and "html" in (r.headers.get("Content-Type") or "").lower():
            # Hashing an error page would read as a change; the row is left out instead.
            self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % url)
            return None
        if r.status_code in _GONE:
            self._warn("GET %s: HTTP %d -- weak hash, no text" % (url, r.status_code))
            sha, basis = "", "url|title (WEAK)"
            text_meta = {"content_text": "", "text_chars": 0,
                         "text_origin": "http-%d" % r.status_code} if self.extract_text else {}
        elif r.status_code != 200:
            raise RuntimeError("LDA GET %s: HTTP %d -- refusing a weak hash that would move "
                               "on the next good run" % (url, r.status_code))
        else:
            body = r.content
            sha, basis = hashlib.sha256(body).hexdigest(), "url|title|sha256"
            if self.extract_text:
                out = self._cache_read(sha)
                if out is None:
                    out = _pdf_text(body, url)
                    if out[0]:
                        self._cache_write(sha, url, out[0], out[2])
                    else:
                        self._warn("no text from %s (%s)" % (url, out[1]))
                text, origin, info = out
                text_meta = {"content_text": text, "text_chars": len(text),
                             "text_origin": origin,
                             **{"pdf_%s" % k: v for k, v in info.items()}}
        key = "%s|%s|%s" % (url, title, sha)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=LABEL,
            title=title,
            document_url=url,
            published_date=None,
            year=None,
            source_page_url=SEED,
            file_type="PDF",
            doc_path=[self.regulator, LABEL, title],
            content_hash=content_key(key),
            extra_meta={
                "section_path": SECTION,
                "record_kind": "document",
                "hash_basis": basis,
                **({"file_stamp": sha[:16]} if sha else {}),
                **text_meta,
            },
        )

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent = [], 0
        rows, total = self._table()
        # Any count is a reading of the site; a short one is the orchestrator's
        # completeness gate to judge. Zero rows is a broken read.
        if not rows:
            raise RuntimeError("LDA: no rows kept of %d in the Downloads chunk -- the "
                               "page's code changed" % total)
        docs = [d for d in (self._doc(t, f) for t, f in rows) if d is not None]
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": SEED, "links": len(docs), "unread": 0, "blocked_pages": 0,
                    "weak_hashes": weak, "requests": self._sent,
                    "listed": total, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": SEED,
        }
        logger.info("LDACrawler -> %d of %d document(s), %d weak hash(es), %d request(s), "
                    "%.0fs", len(docs), total, weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
