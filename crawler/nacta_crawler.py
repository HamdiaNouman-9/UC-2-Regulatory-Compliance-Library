# -*- coding: utf-8 -*-
"""National Counter Terrorism Authority (NACTA): three menu sections of nacta.gov.pk.

Each source is one top-level menu item (config/sources/nacta.yml). Its dropdown
is the master list, read live on every run:

  - a link to a file is one row;
  - a page named in `list_pages` gives one row per file it links, in a folder
    named after the page; one named in `file_pages` stands for its one file;
  - any other page is one row: its text, with its files as the row's files
    and links to other sites kept in content_links (not downloaded).

Links to other sites in the menu are not crawled, and a page holding nothing
but its own title is left out. A dead file link is replaced by a live link to
the same file name elsewhere on the site, with a warning.

Hash: a file row is url|title|file size|Last-Modified (one-byte ranged GET); a
page row is url|title|sha256 of its text|its files' stamps.

The run stops only on a broken read: the home page does not answer 200 or the
section is missing from the menu. A page that fails or a duplicate row is a
coverage gap.
"""
from __future__ import annotations

import copy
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

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/130.0 Safari/537.36")

REGULATOR = "National Counter Terrorism Authority (NACTA)"

_GONE = (404, 410)
_RETRY_WAITS = (5, 20)
_FILE_EXT = re.compile(r"\.(pdf|docx?|xlsx?)$", re.I)
_GENERIC = {"", "download", "downloads", "here", "click here", "read more", "(read more)"}
_ILLEGAL_XLSX = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TEXT_CACHE = pathlib.Path(__file__).resolve().parents[1] / "output" / ".cache" / "nacta_text"


class _ShortBody(requests.RequestException):
    """A 200 whose body stopped before its Content-Length."""


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _norm(text: str) -> str:
    return _WS.sub(" ", unicodedata.normalize("NFKC", text or "")).strip()


def _text(el) -> str:
    return _norm(el.get_text(" ", strip=True)) if el is not None else ""


def _label(a) -> str:
    """A menu link's own text, without the description table some menu
    items carry inside the link."""
    if a is None:
        return ""
    a = copy.copy(a)
    for t in a.find_all(["table", "ul", "ol", "div"]):
        t.decompose()
    return _text(a)


def _clean(text: str) -> str:
    """NFKC, collapsed blank runs, and no characters openpyxl refuses."""
    text = unicodedata.normalize("NFKC", text or "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return _ILLEGAL_XLSX.sub(" ", text).strip()


def _pdf_digest(body: bytes) -> Tuple[str, str]:
    """(sha256, basis) of what a PDF shows: each page's content stream and
    images, in order, so a server that re-stamps downloads still hashes the
    same. Anything that is not a readable PDF is hashed as bytes."""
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
            logger.warning("NACTA: unreadable PDF, hashing its bytes: %s", e)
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
        logger.warning("NACTA pdf extraction failed %s: %s", url[-60:], e)
        return "", "extract-failed", {}
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


class NACTACrawler:
    """One top-level menu section: every file and page in its dropdown."""

    def __init__(
        self,
        source_system: str,
        #: The menu item's text exactly as the site shows it.
        menu_label: str,
        home_url: str = "https://www.nacta.gov.pk/",
        #: Page url paths whose files are each one row, in a folder named after the page.
        list_pages: Optional[List[str]] = None,
        #: Page url paths that stand for their one file (row title = menu label).
        file_pages: Optional[List[str]] = None,
        regulator: str = REGULATOR,
        #: One ranged GET per file for size and Last-Modified.
        fetch_stamps: bool = True,
        #: One GET per PDF, text into extra_meta content_text.
        extract_text: bool = True,
        #: Where text is cached by fingerprint; empty = output/.cache/nacta_text.
        text_cache_dir: str = "",
        timeout: float = 300.0,
    ):
        self.source_system = source_system
        self.menu_label = _norm(menu_label)
        self.home_url = home_url
        self.list_pages = {self._path(p) for p in (list_pages or [])}
        self.file_pages = {self._path(p) for p in (file_pages or [])}
        self.regulator = regulator
        self.fetch_stamps = fetch_stamps
        self.extract_text = extract_text
        self.text_cache_dir = pathlib.Path(text_cache_dir) if text_cache_dir else _TEXT_CACHE
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._sent = 0
        self._home: Optional[BeautifulSoup] = None
        self._home_host = (urlsplit(home_url).hostname or "").removeprefix("www.")

    # ------------------------------------------------------------------ #
    @staticmethod
    def _path(url: str) -> str:
        return "/" + urlsplit(url).path.strip("/").lower()

    def _warn(self, msg: str) -> None:
        self._warnings.append(msg)
        logger.warning("NACTA %s: %s", self.source_system, msg)

    def _own(self, url: str) -> bool:
        return (urlsplit(url).hostname or "").removeprefix("www.") == self._home_host

    @staticmethod
    def _is_file(url: str) -> bool:
        return bool(_FILE_EXT.search(urlsplit(url).path))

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

    def _stamp(self, url: str) -> Tuple[str, str, str, Optional[bytes]]:
        """(file size, Last-Modified or sha256, basis, whole body if read)."""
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
            return "", "", "url|title (WEAK)", None
        raise RuntimeError(
            "NACTA stamp of %s: HTTP %d, %r -- refusing a weak hash that would "
            "move on the next good run" % (url, r.status_code, ctype))

    def _live_copy(self, url: str) -> Optional[str]:
        """Another link on the home page to a file of the same name, for a dead
        menu link (the site links some files from two places)."""
        name = urlsplit(url).path.rsplit("/", 1)[-1].lower()
        for a in self._home.find_all("a", href=True):
            other = urljoin(self.home_url, a["href"].strip())
            if (other != url and self._own(other)
                    and urlsplit(other).path.rsplit("/", 1)[-1].lower() == name):
                return other
        return None

    # ------------------------------------------------------------------ #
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
    def _leaves(self) -> List[Tuple[List[str], str, str]]:
        """(menu groups, label, url) of every link under the section's menu
        item, in menu order. Groups are the labels between section and link."""
        top = None
        for a in self._home.find_all("a"):
            li = a.find_parent("li")
            if _label(a) == self.menu_label and li is not None and li.find("ul"):
                top = li
                break
        if top is None:
            raise RuntimeError("NACTA %s: no menu item %r with a dropdown on %s -- the "
                               "menu changed shape" % (self.source_system, self.menu_label,
                                                       self.home_url))
        out: List[Tuple[List[str], str, str]] = []

        def walk(ul, groups):
            for li in ul.find_all("li", recursive=False):
                a = li.find("a", recursive=False)
                label = _label(a)
                sub = li.find("ul", recursive=False)
                href = (a.get("href") or "").strip() if a is not None else ""
                if href and not href.startswith(("#", "javascript:", "mailto:")):
                    out.append((groups, label, urljoin(self.home_url, href)))
                if sub is not None:
                    walk(sub, groups + [label])

        walk(top.find("ul", recursive=False), [])
        return out

    def _page(self, url: str) -> Optional[Tuple[BeautifulSoup, object]]:
        """(page, its content block); None with a coverage gap when the page
        fails or has no content block."""
        try:
            r = self._request(url)
        except requests.RequestException as e:
            self._warn("coverage gap: %s failed (%s) -- its rows left out" % (url, type(e).__name__))
            return None
        if r.status_code != 200:
            self._warn("coverage gap: %s answered HTTP %d -- its rows left out" % (url, r.status_code))
            return None
        page = BeautifulSoup(r.content, PARSER)
        body = page.select_one(".entry-content")
        if body is None:
            self._warn("coverage gap: no content block on %s -- its rows left out" % url)
            return None
        for t in body.find_all(["script", "style", "noscript"]):
            t.decompose()
        return page, body

    def _empty(self, page, body, label: str) -> bool:
        """The page holds nothing but its own title."""
        text = _text(body).casefold()
        return text in ("", label.casefold(), _text(page.find("h1")).casefold())

    def _links(self, body, base: str) -> Tuple[list, list, list]:
        """(own files, own pages, other sites) linked from a content block, as
        (anchor, url), first appearance kept."""
        files, pages, other, seen = [], [], [], set()
        for a in body.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("#", "javascript:", "mailto:")):
                continue
            url = urljoin(base, href)
            if url in seen:
                continue
            seen.add(url)
            if not self._own(url):
                other.append((a, url))
            elif self._is_file(url):
                files.append((a, url))
            else:
                pages.append((a, url))
        return files, pages, other

    def _file_title(self, a, page_label: str, url: str) -> str:
        """The link's own text; for "Downloads" or an image link, the caption
        of its figure (after the page's name), else the heading before it,
        else the file name."""
        own = _norm(a.get_text(" ", strip=True))
        if own.casefold() not in _GENERIC:
            return own
        fig = a.find_parent("figure")
        cap = _text(fig.find("figcaption")) if fig is not None else ""
        if cap:
            return "%s %s" % (page_label, cap)
        head = a.find_previous(["h1", "h2", "h3", "h4", "h5", "h6"])
        if head is not None and _text(head) and head.find_parent(class_="entry-content") is not None:
            return _text(head)
        stem = urlsplit(url).path.rsplit("/", 1)[-1].rpartition(".")[0]
        return _norm(re.sub(r"[-_]+", " ", stem))

    # ------------------------------------------------------------------ #
    def _file_row(self, groups: List[str], title: str, url: str,
                  found_on: str) -> Optional[RegulatoryDocument]:
        meta: Dict[str, object] = {"section_path": " > ".join([self.source_system] + groups + [title]),
                                   "record_kind": "document", "found_on": found_on}
        try:
            length, version, basis, body = self._stamp(url)
            if not length and "WEAK" in basis and self.fetch_stamps:
                alt = self._live_copy(url)
                if alt:
                    length, version, basis, body = self._stamp(alt)
                    if length:
                        self._warn("%s answers HTTP 404; using the site's other link to the "
                                   "same file, %s" % (url, alt))
                        url = alt
                if not length:
                    self._warn("stamp of %s: HTTP 404 -- weak hash" % url)
        except _NotAFile:
            self._warn("coverage gap: %s answers with a web page, not a file -- row left out" % url)
            return None
        if "sha256" in basis:
            key = "%s|%s|%s" % (url, title, version)
        else:
            key = "%s|%s|%s|%s" % (url, title, length, version)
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
            title=title,
            document_url=url,
            source_page_url=found_on,
            file_type=ext if 2 <= len(ext) <= 4 else "PDF",
            doc_path=[self.regulator, self.source_system] + groups + [title],
            content_hash=content_key(key),
            extra_meta=meta,
        )

    def _page_row(self, groups: List[str], title: str, url: str, body) -> RegulatoryDocument:
        files, _, other = self._links(body, url)
        urls = [u for _, u in files]
        stamps = []
        for u in urls:
            try:
                length, version, _, _ = self._stamp(u)
            except _NotAFile:
                length, version = "", "web page"
            stamps.append("%s|%s" % (length, version))
        text = _clean(body.get_text("\n", strip=True))
        digest = hashlib.sha256(_norm(text).encode("utf-8")).hexdigest()
        key = "%s|%s|%s|%s" % (url, title, digest, ";".join(stamps))
        meta: Dict[str, object] = {
            "section_path": " > ".join([self.source_system] + groups + [title]),
            "record_kind": "page", "found_on": url,
            "hash_basis": "url|title|page-text-sha256|file stamps",
            "content_text": text, "text_chars": len(text), "text_origin": "page"}
        if len(urls) > 1:
            # A STRING joined with " | ", never a list (utils.file_links splits on it).
            meta["attachment_links"] = " | ".join(urls)
        if other:
            meta["content_links"] = " | ".join(u for _, u in other)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.source_system,
            title=title,
            # The page itself when it has no file; its one file; or, with
            # several, none (the files are in attachment_links).
            document_url=url if not urls else (urls[0] if len(urls) == 1 else ""),
            source_page_url=url,
            file_type="HTML" if not urls else "PDF",
            doc_path=[self.regulator, self.source_system] + groups + [title],
            document_html=_ILLEGAL_XLSX.sub(" ", str(body)),
            content_hash=content_key(key),
            extra_meta=meta,
        )

    def _from_page(self, groups: List[str], label: str, url: str,
                   depth: int = 0) -> List[RegulatoryDocument]:
        got = self._page(url)
        if got is None:
            return []
        page, body = got
        path = self._path(url)
        files, pages, _ = self._links(body, url)
        if path in self.file_pages:
            if not files:
                self._warn("coverage gap: %s links no file -- %s left out" % (url, label))
                return []
            if len(files) > 1:
                self._warn("coverage gap: %s links %d files, first kept" % (url, len(files)))
            doc = self._file_row(groups, label, files[0][1], url)
            return [doc] if doc else []
        if path in self.list_pages:
            out = []
            for a, u in files:
                doc = self._file_row(groups + [label], self._file_title(a, label, u), u, url)
                if doc:
                    out.append(doc)
            if depth == 0:
                for a, u in pages:   # one level: pages listed beside the files
                    out += self._from_page(groups + [label], _text(a), u, depth + 1)
            if not out:
                self._warn("coverage gap: list page %s gave no rows" % url)
            return out
        if self._empty(page, body, label):
            logger.info("NACTA %s: %s holds only its title -- left out", self.source_system, url)
            return []
        return [self._page_row(groups, label, url, body)]

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent = [], 0
        r = self._request(self.home_url)
        if r.status_code != 200:
            raise RuntimeError(
                "NACTA %s: home page answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (self.source_system, r.status_code, r.url))
        self._home = BeautifulSoup(r.content, PARSER)
        docs: List[RegulatoryDocument] = []
        off_site = 0
        for groups, label, url in self._leaves():
            if not self._own(url):
                off_site += 1
                logger.info("NACTA %s: %s links another site (%s) -- not crawled",
                            self.source_system, label, url)
                continue
            if self._is_file(url):
                doc = self._file_row(groups, label, url, self.home_url)
                docs += [doc] if doc else []
            else:
                docs += self._from_page(groups, label, url)
        seen: Dict[Tuple[str, ...], str] = {}
        unique = []
        for d in docs:
            key = tuple(d.doc_path)
            if key in seen:
                self._warn("coverage gap: two rows at %s (%s and %s), first kept"
                           % (" > ".join(key), seen[key], d.document_url or d.source_page_url))
                continue
            seen[key] = d.document_url or d.source_page_url
            unique.append(d)
        docs = unique
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": self.home_url, "links": len(docs), "unread": 0,
                    "blocked_pages": 0, "weak_hashes": weak, "off_site": off_site,
                    "requests": self._sent, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": self.home_url,
        }
        logger.info("NACTACrawler %s -> %d document(s), %d weak hash(es), %d request(s), %.0fs",
                    self.source_system, len(docs), weak, self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
