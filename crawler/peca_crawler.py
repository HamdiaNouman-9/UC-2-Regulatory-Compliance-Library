# -*- coding: utf-8 -*-
"""Prevention of Electronic Crime (PECA): the PECA Acts on the National Assembly site.

na.gov.pk lists every Act of Parliament on one page per assembly tenure. One
source per Act picks its file off that page: a link whose text matches the
source's pattern (config/sources/peca.yml). The Act's name and number come
from config, because the site's titles carry typos ("Electonic").

Hash: file url|title|file size|Last-Modified from a one-byte ranged GET; a
file served without Range or Last-Modified is hashed on its PDF pages.

Text goes in extra_meta content_text through the shared extractor (English
OCR for scans), cached by row fingerprint under output/.cache/peca_text.

na.gov.pk sends the wrong intermediate certificate. When verification fails
for a missing issuer, that certificate is fetched from the address in the
site's own certificate (Authority Information Access) and the request is
verified again against certifi plus that certificate.

The run stops only on a broken read: the page does not answer 200 or has no
links. An Act the page no longer lists is left out with a coverage gap.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import pathlib
import re
import ssl
import tempfile
import time
import unicodedata
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from urllib.parse import urljoin, urlsplit

import certifi

import requests
from bs4 import BeautifulSoup

from crawler.fingerprint import stamp_content_hashes
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "Prevention of Electronic Crime (PECA)"

_GONE = (404, 410)
_RETRY_WAITS = (5, 20)
_DATE_FORMATS = ("%d-%b-%Y", "%d/%m/%Y", "%d %B %Y", "%B %d, %Y")
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "peca_text"


class _ShortBody(requests.RequestException):
    """A 200 whose body stopped before its Content-Length."""


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _norm(text: str) -> str:
    return _WS.sub(" ", unicodedata.normalize("NFKC", text or "")).strip()


def _text(el) -> str:
    return _norm(el.get_text(" ", strip=True)) if el is not None else ""


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


def _pdf_digest(body: bytes) -> Tuple[str, str]:
    """(sha256, basis) of what a PDF shows: each page's content stream and
    images, in order. Some servers re-stamp every download (CreationDate,
    ModDate and /ID set to the time of the request), so the file's own bytes
    never repeat. Anything that is not a readable PDF is hashed as bytes."""
    if body[:5] == b"%PDF-":
        try:
            import pymupdf
            h = hashlib.sha256()
            with pymupdf.open(stream=body, filetype="pdf") as doc:
                for page in doc:
                    h.update(page.read_contents())
                    for img in page.get_images(full=True):
                        h.update(doc.xref_stream_raw(img[0]) or b"")
            return h.hexdigest(), "url|title|pdf-content-sha256"
        except Exception as e:
            logger.warning("PECA: unreadable PDF, hashing its bytes: %s", e)
    return hashlib.sha256(body).hexdigest(), "url|title|sha256"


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
        logger.warning("PECA pdf extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class PECACrawler:
    """One Act: its file, picked off one Acts of Parliament page."""

    def __init__(
        self,
        source_system: str,
        title: str,
        page_url: str,
        #: Regex (case ignored) on a link's table row, or on the link text
        #: outside a table, that names the Act and nothing else.
        match: str,
        #: The Act's number as the client would cite it, e.g. "IX of 2026".
        reference_no: str = "",
        #: Header of the table column holding the Act's date, if the page has one.
        date_header: str = "",
        regulator: str = REGULATOR,
        #: Least seconds between requests to the site (its robots.txt Crawl-delay).
        min_interval: float = 0.0,
        #: One ranged GET per file for size and Last-Modified.
        fetch_stamps: bool = True,
        #: One GET per PDF, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/peca_text.
        text_cache_dir: str = "",
        timeout: float = 300.0,
    ):
        self.source_system = source_system
        self.title = title
        self.page_url = page_url
        self.match = re.compile(match, re.I)
        self.reference_no = reference_no
        self.date_header = _norm(date_header).lower()
        self.regulator = regulator
        self.min_interval = float(min_interval or 0)
        self.fetch_stamps = fetch_stamps
        self.extract_text = extract_text
        self.text_cache_dir = pathlib.Path(text_cache_dir) if text_cache_dir else _TEXT_CACHE
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._sent = 0
        self._chain_tried: set = set()

    # ------------------------------------------------------------------ #
    def _warn(self, msg: str) -> None:
        self._warnings.append(msg)
        logger.warning("PECA %s: %s", self.source_system, msg)

    def _request(self, url: str, headers: Optional[dict] = None) -> requests.Response:
        """One paced GET, retried on network errors, short bodies, 5xx and
        throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url, self.min_interval)
            self._sent += 1
            try:
                r = self.session.get(url, timeout=self.timeout, allow_redirects=True,
                                     headers=headers)
                want = (r.headers.get("Content-Length") or "").strip()
                if (r.status_code == 200 and want.isdigit()
                        and "gzip" not in (r.headers.get("Content-Encoding") or "")
                        and len(r.content) < int(want)):
                    raise _ShortBody("%d of %s bytes" % (len(r.content), want))
            except requests.exceptions.SSLError as e:
                if not self._complete_chain(url, e):
                    raise
                continue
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

    def _complete_chain(self, url: str, err: Exception) -> bool:
        """Verify against certifi plus the intermediate the site left out, read
        from its certificate's AIA address. Once per host; False when the error
        is not a missing issuer or no certificate can be fetched."""
        parts = urlsplit(url)
        host = parts.hostname or ""
        if "unable to get local issuer certificate" not in str(err) or host in self._chain_tried:
            return False
        self._chain_tried.add(host)
        from cryptography import x509
        from cryptography.hazmat.primitives.serialization import Encoding
        from cryptography.x509.oid import AuthorityInformationAccessOID, ExtensionOID
        leaf = x509.load_pem_x509_certificate(
            ssl.get_server_certificate((host, parts.port or 443)).encode())
        try:
            aia = leaf.extensions.get_extension_for_oid(
                ExtensionOID.AUTHORITY_INFORMATION_ACCESS).value
        except x509.ExtensionNotFound:
            return False
        pems = []
        for d in aia:
            if d.access_method != AuthorityInformationAccessOID.CA_ISSUERS:
                continue
            body = requests.get(d.access_location.value, timeout=self.timeout).content
            try:
                cert = x509.load_der_x509_certificate(body)
            except ValueError:
                cert = x509.load_pem_x509_certificate(body)
            pems.append(cert.public_bytes(Encoding.PEM).decode())
        if not pems:
            return False
        fd, name = tempfile.mkstemp(suffix=".pem")
        with os.fdopen(fd, "w") as f:
            f.write(pathlib.Path(certifi.where()).read_text() + "\n" + "".join(pems))
        self.session.verify = name
        self._warn("%s sends an incomplete certificate chain -- verifying with the "
                   "intermediate from its AIA address" % host)
        return True

    def _stamp(self, url: str) -> Tuple[str, str, str, Optional[bytes]]:
        """(file size, Last-Modified or sha256, basis, whole body if read).

        A 206 with Last-Modified is enough. A server that ignores Range sends
        the whole file at once; one with no Last-Modified is read in full. Both
        are hashed on their content (_pdf_digest), and the body is kept for
        the text."""
        if not self.fetch_stamps:
            return "", "", "url|title (WEAK)", None
        r = self._request(url, headers={"Range": "bytes=0-0"})
        ctype = (r.headers.get("Content-Type") or "").lower()
        if r.status_code in (200, 206) and "html" in ctype:
            raise _NotAFile(url)
        modified = (r.headers.get("Last-Modified") or "").strip()
        if r.status_code == 206 and modified:
            length = (r.headers.get("Content-Range") or "").rpartition("/")[2].strip()
            if length.isdigit():
                return length, modified, "url|title|length|last-modified", None
        if r.status_code == 206:
            r = self._request(url)
        if r.status_code == 200 and r.content:
            return (str(len(r.content)),) + _pdf_digest(r.content) + (r.content,)
        if r.status_code in _GONE:
            self._warn("stamp of %s: HTTP %d -- weak hash" % (url, r.status_code))
            return "", "", "url|title (WEAK)", None
        raise RuntimeError(
            "PECA stamp of %s: HTTP %d, %r -- refusing a weak hash that would "
            "move on the next good run" % (url, r.status_code, ctype))

    def _cache_path(self, fp: str) -> pathlib.Path:
        # The fingerprint moves with the url, title, size or Last-Modified/sha256,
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

    def _text_for(self, url: str, length: str, fp: str,
                  body: Optional[bytes]) -> Tuple[str, str, dict]:
        """The PDF's text: from the cache by fingerprint, else from the body
        already read, else downloaded; a file whose stamp failed is not fetched."""
        if not length:
            return "", "not-fetched", {}
        out = self._cache_read(fp)
        if out is None:
            try:
                if body is None:
                    r = self._request(url)
                    body = r.content if r.status_code == 200 else None
                    out = None if body else ("", "http-%d" % r.status_code, {})
                out = out or _pdf_text(body, url)
            except requests.RequestException as e:
                out = ("", "download-failed", {})
                self._warn("GET %s failed (%s) -- no text" % (url, type(e).__name__))
            if out[0]:
                self._cache_write(fp, url, out[0], out[2])
            else:
                self._warn("no text from %s (%s)" % (url, out[1]))
        return out

    # ------------------------------------------------------------------ #
    def _date_in(self, row) -> str:
        """The row's date under the configured column header, as YYYY-MM-DD."""
        if not self.date_header or row.name != "tr":
            return ""
        table = row.find_parent("table")
        head = table.find("thead") or table.find("tr")
        names = [_text(c).lower() for c in head.find_all(["th", "td"])]
        cells = row.find_all(["td", "th"], recursive=False)
        if self.date_header not in names or names.index(self.date_header) >= len(cells):
            self._warn("no %r column on %s -- date left empty" % (self.date_header, self.page_url))
            return ""
        raw = _text(cells[names.index(self.date_header)])
        # na.gov.pk: "Thursday, 18th August, 2016" -> "18 August 2016"
        raw = re.sub(r"^[A-Za-z]+day,\s*", "", raw)
        raw = re.sub(r"\b(\d{1,2})(?:st|nd|rd|th)\b", r"\1", raw).replace(",", "")
        for fmt in _DATE_FORMATS:
            try:
                return datetime.strptime(raw, fmt).date().isoformat()
            except ValueError:
                pass
        self._warn("unread date %r on %s" % (raw, self.page_url))
        return ""

    def _find(self) -> Optional[Tuple[str, str]]:
        """(file url, date) of the one link the pattern picks; None, with a
        coverage gap, when the page no longer lists the Act."""
        r = self._request(self.page_url)
        if r.status_code != 200:
            raise RuntimeError(
                "PECA %s: page answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (self.source_system, r.status_code, r.url))
        page = BeautifulSoup(r.content, PARSER)
        for nav in page.find_all(["nav", "header", "footer"]):
            nav.decompose()   # menus repeat the body's links under other urls
        links = [a for a in page.find_all("a", href=True)
                 if not a["href"].strip().lower().startswith(("#", "javascript:", "mailto:"))]
        if not links:
            raise RuntimeError("PECA %s: no links on %s -- the page arrived empty or "
                               "changed shape" % (self.source_system, self.page_url))
        hits: Dict[str, str] = {}
        for a in links:
            # The row names the Act when the link only says "View".
            row = a.find_parent("tr") or a
            if self.match.search(_text(row)):
                hits.setdefault(urljoin(r.url, a["href"].strip()), self._date_in(row))
        if not hits:
            self._warn("coverage gap: no link matching %r on %s -- %s left out"
                       % (self.match.pattern, self.page_url, self.title))
            return None
        if len(hits) > 1:
            self._warn("coverage gap: %d links match %r on %s, first kept: %s"
                       % (len(hits), self.match.pattern, self.page_url, " ; ".join(hits)))
        return next(iter(hits.items()))

    def _doc(self, url: str, date: str) -> Optional[RegulatoryDocument]:
        meta: Dict[str, object] = {"section_path": "%s > %s" % (self.source_system, self.title),
                                   "record_kind": "document", "found_on": self.page_url}
        try:
            length, version, basis, body = self._stamp(url)
        except _NotAFile:
            self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % url)
            return None
        if "sha256" in basis:
            # The length is left out: a re-stamped file may differ in size
            # with the same pages.
            key = "%s|%s|%s" % (url, self.title, version)
        else:
            key = "%s|%s|%s|%s" % (url, self.title, length, version)
        if length:
            meta["file_stamp"] = length
        if version and "last-modified" in basis:
            # The shape dynamic_crawler/fingerprint.version_token writes.
            meta["version_token"] = "%s|%s" % (version, length)
        meta["hash_basis"] = basis
        if self.extract_text:
            text, origin, info = self._text_for(url, length, content_key(key), body)
            meta.update({"content_text": text, "text_chars": len(text), "text_origin": origin,
                         **{"pdf_%s" % k: v for k, v in info.items()}})
            if not length:
                meta["text_status"] = "no text: the file answers HTTP 404 on the site"
        ext = urlsplit(url).path.rpartition(".")[2].upper()
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.source_system,
            title=self.title,
            document_url=url,
            source_page_url=self.page_url,
            published_date=date or None,
            reference_no=self.reference_no or None,
            file_type=ext if 2 <= len(ext) <= 4 else "PDF",
            doc_path=[self.regulator, self.source_system, self.title],
            content_hash=content_key(key),
            extra_meta=meta,
        )

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent = [], 0
        found = self._find()
        doc = self._doc(*found) if found else None
        docs = [doc] if doc is not None else []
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
        logger.info("PECACrawler %s -> %d document(s), %d weak hash(es), %d request(s), %.0fs",
                    self.source_system, len(docs), weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
