# -*- coding: utf-8 -*-
"""National Accountability Bureau (NAB), Pakistan: pages of nab.gov.pk.

Onboarded 2026-12-17 on branch feature/pakistan-regulators; rebuilt
2026-12-21 to the shape every regulator follows (user: "the pages we are
crawling, all content under them should be available dynamically later";
section path as the site shows it; no ambiguous titles). The site is a
WordPress/Elementor build from March 2025; the manual library's NAB branch
(Quarterly UPDATE, Closed EBM Cases, Case Studies, IMPORTANT DOCUMENTS) is
the old site's menu and no longer exists.

One page per instance, named in config/sources/nab.yml (`seed_url`); the
source's name is the folder. Nothing inside a page is named in this code.
Every run reads, on the page:

  * the post grid, when the page has one (div.xpro-post-grid-item), every
    page of it (the widget's "Next" link): each post is followed;
  * every document viewer (the PDF Poster plugin,
    div.wp-block-pdfp-pdf-poster, whose data-attributes JSON names the
    file and its title): one file row each;
  * every file link: one file row each;
  * every link to another page of the site that is not a header-menu item
    (a menu item is a section of its own, read by its own source or left
    out by name) and not in `skip_pages`: followed once and read as a post
    is (its viewers and files, else its text). A linked page that
    redirects is named by the page it reaches (2026-12-21: Downloads links
    "NAB Biennial Report 2023-24", which answers 301 to the Annual Report
    2025 post);
  * the page's own text, when it holds MIN_PROSE characters beyond its
    link names: one HTML row.

A new post, file, viewer or linked page is picked up with no code or
config change. Blocks Elementor hides on desktop (elementor-hidden-desktop)
are not read: no visitor sees them (the NAO page carries the old site's
"Salient features of the NAO" text, hidden on every device).

Menu check (`menu_check` on one source): the header menu (ul#menu-main-menu)
against the pages the sources read and the items left out by name; any
other item is a warning. The Downloads page is not in the menu or linked
from any page (measured 2026-12-21); it is read by its address.

doc_path: regulator > page > title. section_path is the breadcrumb the
page shows, read at run time; a page with none leaves it empty (user,
2026-12-21: "if the site doesn't have a section path don't make it up").
Measured 2026-12-21: no NAB page shows one, so the field is empty on every
row today, and a breadcrumb the site adds later is read with no change.

Titles: the site's own (grid title, viewer title, link text). `names` in
the config spells out a title that is only an acronym ("NAO"). A link whose
text names nothing ("Click Here to Download nao") takes the page's name and
"(download)". A short title that names no kind of document and no year
carries its folder ("Mega Cases (Downloads)"). Two rows with one doc_path
take the date, or the file's name, into the leaf.

Hashes: an HTML row hashes its visible text. A file row hashes
url|title|Last-Modified|length from a HEAD. A failed stamp falls back to
url|title and says so in extra_meta["hash_basis"].

TLS: the server sends its certificate without the intermediate ("GoGetSSL
RSA DV SSL CA 2"), so Python's bundled CA list cannot build the chain and
verification fails, while browsers and curl fetch the intermediate from the
certificate's AIA URL and succeed. This module calls
truststore.inject_into_ssl() at import, so every TLS context in the process
uses the operating system's certificate store (the same one the browser
uses). Verification is never switched off.

NOT READ, ON PURPOSE: the site's WordPress REST API (/wp-json/). Its media
listing exposes complainants' own uploads (affidavits, identity documents).
The crawler reads the configured pages and the pages they link, and only
the files those pages link. Do not add the API.

Helpers copied from crawler/sbp_pk_crawler.py and crawler/fia_crawler.py,
not imported.
"""
from __future__ import annotations

import html as _html
import json
import logging
import re
import time
from datetime import datetime
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlsplit

import requests
import truststore
from bs4 import BeautifulSoup, Comment, Tag

from crawler.fingerprint import stamp_content_hashes
from dynamic_crawler.formfill.runner import _ext_type, _is_doc
from generic_crawler.crawler import absolutize_html, content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteBlocked, SiteThrottled, check_response, wait_turn

truststore.inject_into_ssl()

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

REGULATOR = "National Accountability Bureau (NAB)"
HOSTS = {"nab.gov.pk", "www.nab.gov.pk"}

#: A page whose text, link names removed, is at least this long is content
#: and gets an HTML row of its own.
MIN_PROSE = 200
#: More grid pages than this is a runaway pager, not growth (/tenders/ has
#: 4 pages of 8).
MAX_GRID_PAGES = 50
#: Waits between retries of a page that answers 503.
_503_WAITS = (45, 120, 300)
TIMEOUT = 60.0

_PAGE_SEL = "div[data-elementor-type='wp-page']"
_POST_SEL = "div.elementor-widget-xpro-post-content"
_GRID_ITEM_SEL = "div.xpro-post-grid-item"
_PAGER_NEXT_SEL = "nav.xpro-elementor-post-pagination a.next"
_FLIPBOOK_SEL = "div.wp-block-pdfp-pdf-poster[data-attributes]"
_MENU_SEL = "ul#menu-main-menu"
#: Breadcrumb markup of the common WordPress / Elementor plugins.
_CRUMB_SEL = (".rank-math-breadcrumb, .yoast-breadcrumbs, #breadcrumbs, "
              "nav[aria-label*='readcrumb'], .elementor-widget-breadcrumbs, "
              ".woocommerce-breadcrumb, .breadcrumb, .breadcrumbs")
#: Blocks no desktop visitor sees.
_HIDDEN_SEL = ".elementor-hidden-desktop"
#: Elementor widgets that are furniture on every page: the shortcode widget
#: is the Quranic verse banner the header repeats.
_FURNITURE_SEL = "div[data-widget_type='shortcode.default']"
_FILE_CTYPES = ("pdf", "officedocument", "msword", "ms-excel", "octet-stream",
                "zip", "rar")
_DATE_WORDS = re.compile(r"([A-Z][a-z]+)\s+(\d{1,2}),?\s+(\d{4})")
#: Link texts that name nothing.
_GENERIC_LINK = re.compile(r"^(click here|download|read more|here|view|open|pdf)"
                           r"(\s+to\s+\w+)?(\s+\w+)?$", re.I)
#: Words that say what kind of document a title is; a short title with none
#: of these and no year does not stand alone.
_DOC_WORD = re.compile(r"\b(act|ordinance|code|rules?|regulations?|policy|form|"
                       r"notification|order|circular|report|law|guide|guidelines|"
                       r"manual|instructions?|specimen|affidavit|list|schedule)\b", re.I)
_YEAR = re.compile(r"\b(19|20)\d{2}\b")
_SHORT_WORDS = 6


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _visible_text(html: str) -> str:
    soup = BeautifulSoup(html, PARSER)
    for bad in soup(["script", "style", "noscript"]):
        bad.decompose()
    return _WS.sub(" ", soup.get_text(" ", strip=True)).strip()


_GENERIC = re.compile(r"^(here|click\s*here|download|view|open|pdf|link|read\s*more|"
                      r"more|file|document|details?|attachment|notification|circular|"
                      r"order|n/?a)\s*[.:!-]*$", re.I)


def _standalone(title: str, folder: str) -> str:
    """No ambiguous titles: a generic or very short title, or a short one
    that names no kind of document and no year, carries its folder."""
    t = title.strip()
    if not folder or folder.lower() in t.lower():
        return t
    if len(t) < 6 or _GENERIC.match(t):
        return "%s (%s)" % (t, folder)
    if len(t.split()) <= _SHORT_WORDS and not _DOC_WORD.search(t) and not _YEAR.search(t):
        return "%s (%s)" % (t, folder)
    return t


def _disambiguate(docs: List[RegulatoryDocument]) -> int:
    """Two rows with one doc_path and different URLs (two documents under
    one name, or one document listed twice) take the date, or when the
    dates do not tell them apart the file's own name, into the leaf and
    the title. Returns how many rows were renamed."""
    groups: Dict[str, List[RegulatoryDocument]] = {}
    for d in docs:
        groups.setdefault(" | ".join(d.doc_path), []).append(d)
    n = 0
    for group in groups.values():
        if len(group) < 2:
            continue
        dates = [d.published_date for d in group]
        by_date = all(dates) and len(set(dates)) == len(group)
        for d in group:
            tag = d.published_date if by_date else unquote(urlsplit(d.document_url).path.rstrip("/").rsplit("/", 1)[-1])
            d.doc_path = d.doc_path[:-1] + ["%s (%s)" % (d.doc_path[-1], tag)]
            d.title = "%s (%s)" % (d.title, tag)
            n += 1
    return n


def _name_from_url(url: str) -> str:
    stem = unquote(urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1]).rsplit(".", 1)[0]
    return _WS.sub(" ", re.sub(r"[_\-]+", " ", stem)).strip()


def _ext(url: str) -> str:
    path = urlsplit(url).path.lower()
    return "." + path.rsplit(".", 1)[-1] if "." in path.rsplit("/", 1)[-1] else ""


def _is_file(url: str) -> bool:
    return _is_doc(url) or "/wp-content/uploads/" in url.lower() and _ext(url) not in (
        "", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp")


def _host(url: str) -> str:
    return urlsplit(url).netloc.lower()


def _key(url: str) -> str:
    """A page address compared without scheme, www or trailing slash."""
    p = urlsplit(url)
    return "%s%s" % (p.netloc.lower().replace("www.", ""), p.path.rstrip("/").lower())


def _iso_date(words: str) -> Optional[str]:
    """'January 27, 2026' -> '2026-01-27'."""
    m = _DATE_WORDS.search(words or "")
    if not m:
        return None
    try:
        return datetime.strptime("%s %s %s" % m.groups(), "%B %d %Y").date().isoformat()
    except ValueError:
        return None


class NationalAccountabilityBureauCrawler:
    """One NAB page; see the module docstring."""

    def __init__(self, seed_url: str,
                 source_system: str,
                 #: Fewer rows than this is a broken page, not a quiet
                 #: regulator.
                 min_rows: int = 1,
                 #: Site pages a page links that are not read (a form, not
                 #: a document).
                 skip_pages: Iterable[str] = (),
                 #: {"read": [urls], "left_out": [urls]} for the header menu.
                 menu_check: Optional[dict] = None,
                 #: Title -> the name it stands for ("NAO" -> "National
                 #: Accountability Ordinance, 1999").
                 names: Optional[Dict[str, str]] = None):
        self.seed_url = seed_url
        self.folder = source_system
        self.source_system = source_system
        self.min_rows = min_rows
        self.skip_pages = {_key(u) for u in skip_pages}
        self.menu = menu_check or {}
        self.names = {k.strip().lower(): v for k, v in (names or {}).items()}
        self.regulator = REGULATOR
        self.timeout = TIMEOUT
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.session.headers["Accept-Language"] = "en"
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._notes: Dict[str, int] = {}
        self._sent = 0

    # ------------------------------------------------------------------ #
    def _request(self, method: str, url: str, file: bool = False,
                 **kw) -> requests.Response:
        """One paced request; one retry if the site asks us to slow down.
        A 403 or 404 on a FILE is that file's state, recorded by the caller;
        the pacer is not told, or it would end the run on one URL."""
        for attempt in (1, 2):
            wait_turn(url)
            self._sent += 1
            r = self._send(method, url, **kw)
            if file and r.status_code in (403, 404):
                return r
            body = r.text[:3000] if method == "GET" and "stream" not in kw else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if attempt == 2:
                    raise
            except SiteBlocked as e:
                raise SiteBlocked(e.host, e.kind, "%s on request #%d, %s %s" % (
                    e.reason, self._sent, method, url)) from e
        return r

    def _send(self, method: str, url: str, **kw) -> requests.Response:
        """The wire call. A dropped connection or a name that will not
        resolve is this machine's network, not the site. Three tries, 30 /
        60 / 120 s apart, then the error ends the run."""
        for i, pause in enumerate((30, 60, 120), 1):
            try:
                return self.session.request(method, url, timeout=self.timeout,
                                            allow_redirects=True, **kw)
            except (requests.ConnectionError, requests.Timeout) as e:
                self._warnings.append("network error on %s (%s); waited %ds, try %d"
                                      % (url, type(e).__name__, pause, i + 1))
                logger.warning("NAB: network error on %s (%s); waiting %ds", url,
                               type(e).__name__, pause)
                time.sleep(pause)
        return self.session.request(method, url, timeout=self.timeout,
                                    allow_redirects=True, **kw)

    def _get_soup(self, url: str) -> Tuple[BeautifulSoup, str]:
        """(soup, final url). A 503 is waited out three times, then ends
        the run."""
        r = self._request("GET", url)
        for pause in _503_WAITS:
            if r.status_code != 503:
                break
            self._warnings.append("HTTP 503 on %s; waiting %ds and retrying" % (url, pause))
            logger.warning("NAB: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request("GET", url)
        if r.status_code != 200:
            raise RuntimeError(
                "NAB page answered HTTP %d (%s) -- refusing to report an "
                "empty source. Do not retry in a loop." % (r.status_code, url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER), r.url

    def _note(self, key: str) -> None:
        self._notes[key] = self._notes.get(key, 0) + 1

    @staticmethod
    def _clean(blocks: List[Tag], url: str) -> Tuple[str, str]:
        """(body html, visible text) of the given blocks, furniture removed."""
        parts = []
        for block in blocks:
            for c in block.find_all(string=lambda s: isinstance(s, Comment)):
                c.extract()
            for el in block.select(_FURNITURE_SEL):
                el.decompose()
            for el in block.find_all(["script", "style", "noscript", "button",
                                      "form", "iframe", "svg"]):
                el.decompose()
            for el in block.find_all(["h1", "h2", "h3", "h4", "h5", "h6"]):
                if not el.get_text(strip=True):
                    el.decompose()
            for img in block.find_all("img"):
                if img.find_parent("a") is not None:
                    img.replace_with(img.get("alt") or "Download")
                else:
                    img.decompose()
            parts.append("".join(str(c) for c in block.contents).strip())
        frag = absolutize_html("\n".join(p for p in parts if p), url)
        return frag, _visible_text(frag)

    def _visible(self, block: Tag) -> Tag:
        """The block without what Elementor hides on desktop."""
        hidden = block.select(_HIDDEN_SEL)
        for el in hidden:
            el.decompose()
        if hidden:
            self._note("blocks hidden on desktop, not read")
        return block

    def _page_block(self, soup: BeautifulSoup, url: str) -> Tag:
        sec = soup.select_one(_PAGE_SEL)
        if sec is None:
            raise RuntimeError("no page container (%s) on %s -- the page "
                               "changed shape" % (_PAGE_SEL, url))
        return self._visible(sec)

    def _stamp(self, url: str) -> Tuple[str, str]:
        """(hash key, basis) for a file, from a HEAD."""
        try:
            r = self._request("HEAD", url, file=True)
            ctype = (r.headers.get("Content-Type") or "").lower()
            lastmod = (r.headers.get("Last-Modified") or "").strip()
            length = (r.headers.get("Content-Length") or "").strip()
            if r.status_code == 200 and any(c in ctype for c in _FILE_CTYPES) \
                    and (lastmod or length):
                return "%s|%s" % (lastmod, length), "url|title|last-modified|length"
            if r.status_code == 200 and "text/html" in ctype:
                self._note("file links answered by a web page (file missing)")
                self._warnings.append("file missing on the site (link answers HTML): %s" % url)
                return "", "url|title (WEAK: link answers a web page, file missing on the site)"
            if r.status_code in (403, 404):
                self._note("file links answered %d" % r.status_code)
                self._warnings.append("file answers HTTP %d, listed but not "
                                      "downloadable: %s" % (r.status_code, url))
                return "", "url|title (WEAK: file answers HTTP %d)" % r.status_code
            self._warnings.append("stamp %s: HTTP %d, %r -- weak hash"
                                  % (url, r.status_code, ctype))
        except requests.RequestException as e:
            self._warnings.append("stamp %s failed (%s) -- weak hash"
                                  % (url, type(e).__name__))
        return "", "url|title (WEAK)"

    # ------------------------------------------------------------------ #
    def _name(self, title: str) -> str:
        """A title that is only an acronym the config spells out."""
        return self.names.get(title.strip().lower(), title.strip())

    def _path(self, title: str) -> List[str]:
        return [self.regulator, self.folder, title]

    def _crumb(self, soup: BeautifulSoup) -> str:
        """The breadcrumb the page shows, as "A > B > C"; "" when it has
        none. Never built from the folders."""
        el = soup.select_one(_CRUMB_SEL)
        if el is None:
            self._note("pages with no breadcrumb (section_path left empty)")
            return ""
        items = [_text(x) for x in el.select("li, a, span.last, span.breadcrumb_last")]
        items = [x for i, x in enumerate(items) if x and x not in items[:i]]
        crumb = " > ".join(items) if items else re.sub(r"\s*[»/>›]\s*", " > ", _text(el))
        return crumb.strip(" >")

    def _file_doc(self, url: str, title: str, found_on: str,
                  **meta) -> RegulatoryDocument:
        title = _standalone(title, self.folder)
        key, basis = self._stamp(url)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            published_date=meta.pop("published_date", None),
            year=meta.pop("year", None),
            source_page_url=found_on,
            file_type=_ext_type(url),
            doc_path=self._path(title),
            content_hash=content_key("%s|%s|%s" % (url, title, key)),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "record_kind": "document",
                        "hash_basis": basis,
                        **({"file_stamp": key} if key else {}),
                        **meta},
        )

    def _page_doc(self, url: str, title: str, frag: str, text: str,
                  **meta) -> RegulatoryDocument:
        title = _standalone(title, self.folder)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            published_date=meta.pop("published_date", None),
            year=meta.pop("year", None),
            source_page_url=meta.pop("source_page_url", url),
            file_type="HTML",
            doc_path=self._path(title),
            document_html=frag,
            content_hash=content_key(text),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "content_text": text,
                        "record_kind": "page",
                        "content_hash_basis": "visible-text",
                        **meta},
        )

    # ------------------------------------------------------------------ #
    def _page_title(self, soup: BeautifulSoup) -> str:
        t = _text(soup.title) if soup.title else ""
        return self._name(re.sub(r"\s*[–-]\s*NAB\s*$", "", t).strip() or self.folder)

    def _menu(self, soup: BeautifulSoup) -> Dict[str, Tuple[str, str]]:
        """Header-menu items: page key -> (text, url)."""
        out: Dict[str, Tuple[str, str]] = {}
        ul = soup.select_one(_MENU_SEL)
        if ul is None:
            self._warnings.append("header menu (%s) not found -- the header "
                                  "changed shape" % _MENU_SEL)
            return out
        for a in ul.find_all("a", href=True):
            url = urljoin(self.seed_url, a["href"].strip())
            if _host(url) in HOSTS:
                out[_key(url)] = (_text(a), url)
        return out

    def _menu_check(self, menu: Dict[str, Tuple[str, str]]) -> None:
        """Every header-menu item is read by a source or left out by name;
        anything else is a new section nobody reads."""
        if not self.menu:
            return
        read = {_key(u) for u in self.menu.get("read", [])}
        left = {_key(u) for u in self.menu.get("left_out", [])}
        for k, (text, url) in menu.items():
            if k in read:
                continue
            if k in left:
                self._note("menu items left out by the config")
                continue
            self._warnings.append("header menu lists %r (%s), which no source reads"
                                  % (text[:60], url))
        for k in left - set(menu):
            self._warnings.append("config leaves out %s, which the menu no longer lists" % k)

    def _viewers(self, block: Tag, page_url: str) -> List[Tuple[str, str]]:
        """(url, title) of every document viewer in the block."""
        out = []
        for fb in block.select(_FLIPBOOK_SEL):
            try:
                attrs = json.loads(_html.unescape(fb["data-attributes"]))
            except (ValueError, TypeError):
                self._warnings.append("unreadable viewer attributes on %s" % page_url)
                continue
            furl = (attrs.get("file") or "").strip()
            if furl:
                out.append((urljoin(page_url, furl), self._name((attrs.get("title") or "").strip())))
        return out

    def _links(self, block: Tag, page_url: str, page_name: str
               ) -> Tuple[List[Tuple[str, str]], List[Tuple[str, str]]]:
        """(files, site pages) the block links, each once, in page order.
        A file link whose text names nothing takes the page's name."""
        files, pages, seen = [], [], set()
        for a in block.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue
            url = urljoin(page_url, href).split("#", 1)[0]
            if _host(url) not in HOSTS:
                self._note("off-site links (not stored)")
                continue
            if url in seen:
                continue
            seen.add(url)
            t = _text(a)
            if _is_file(url):
                if not t or _GENERIC_LINK.match(t):
                    t = "%s (download)" % page_name if page_name else _name_from_url(url)
                files.append((url, self._name(t)))
            else:
                pages.append((url, self._name(t)))
        return files, pages

    @staticmethod
    def _prose(text: str, block: Tag) -> int:
        """How much of the visible text is not a link's name."""
        n = len(text)
        for a in block.find_all("a"):
            n -= len(_text(a))
        return max(n, 0)

    def _read_page(self, url: str, title: str, found_on: str,
                   date: Optional[str] = None) -> List[RegulatoryDocument]:
        """A post, or a page a configured page links: its viewers and files
        as file rows, else its text as one row."""
        soup, final = self._get_soup(url)
        if _key(final) != _key(url):
            # A stale link the site redirects (2026-12-21: "NAB Biennial
            # Report 2023-24" on Downloads answers 301 to the Annual Report
            # 2025 post): the row is named by the page it reaches.
            title = self._page_title(soup)
            self._note("linked pages that redirect (titled by the page they reach)")
        body = soup.select_one(_POST_SEL) or soup.select_one(_PAGE_SEL)
        if body is None:
            raise RuntimeError("no content (%s) on %s" % (_POST_SEL, url))
        body = self._visible(body)
        crumb = self._crumb(soup)
        year = int(date[:4]) if date else None
        files = self._viewers(body, final)
        lf, _ = self._links(body, final, title)
        files += [(u, t) for u, t in lf if u not in {f for f, _ in files}]
        docs: List[RegulatoryDocument] = []
        if files:
            for furl, ftitle in files:
                t = title if len(files) == 1 or not ftitle else "%s - %s" % (title, ftitle)
                docs.append(self._file_doc(furl, t, final, published_date=date, year=year,
                                           listing_url=found_on, crumb=crumb,
                                           shown_as="viewer on the linked page"))
            return docs
        frag, text = self._clean([body], final)
        if len(text) < 80:
            self._warnings.append("page %s has neither a document nor text" % url)
            return docs
        docs.append(self._page_doc(final, title, frag, text, published_date=date,
                                   year=year, source_page_url=found_on, crumb=crumb))
        return docs

    def _grid(self, soup: BeautifulSoup, block: Tag, url: str
              ) -> Tuple[List[Tuple[str, str, Optional[str], str]], BeautifulSoup, Tag]:
        """The post grid on the page, every page of it: (post url, title,
        date, grid page). Returns the first page's soup and block back."""
        items, pages, first = [], 0, (soup, block)
        while True:
            pages += 1
            if pages > MAX_GRID_PAGES:
                raise RuntimeError("NAB %s: more than %d grid pages -- a runaway "
                                   "pager, not growth" % (self.folder, MAX_GRID_PAGES))
            for it in block.select(_GRID_ITEM_SEL):
                a = it.select_one("a[href] h2, a[href] h3")
                a = a.find_parent("a") if a is not None else it.select_one("a[href]")
                if a is None:
                    continue
                purl = urljoin(url, a["href"].strip())
                if _host(purl) not in HOSTS:
                    continue
                ptitle = _text(it.select_one("h2, h3")) or _text(a)
                date = _iso_date(_text(it.select_one(".xpro-post-grid-meta-date")) or _text(it))
                items.append((purl, self._name(ptitle), date, url))
            nxt = block.select_one(_PAGER_NEXT_SEL)
            if nxt is None or not nxt.get("href"):
                break
            soup, url = self._get_soup(urljoin(url, nxt["href"]))
            block = self._page_block(soup, url)
        if pages > 1:
            self._note("grid pages read: %d" % pages)
        return items, first[0], first[1]

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent = [], {}, 0
        soup, url = self._get_soup(self.seed_url)
        menu = self._menu(soup)
        self._menu_check(menu)
        block = self._page_block(soup, url)
        name = self._page_title(soup)
        crumb = self._crumb(soup)
        docs: List[RegulatoryDocument] = []
        done = {_key(url)}

        posts, soup, block = self._grid(soup, block, url)
        for purl, ptitle, date, gurl in posts:
            if _key(purl) in done:
                continue
            done.add(_key(purl))
            self._note("posts read")
            docs.extend(self._read_page(purl, ptitle, gurl, date))

        files = self._viewers(block, url)
        lf, pages = self._links(block, url, name)
        files += [(u, t) for u, t in lf if u not in {f for f, _ in files}]
        frag, text = self._clean([block], url)
        if self._prose(text, block) >= MIN_PROSE:
            docs.append(self._page_doc(url, name, frag, text, crumb=crumb,
                                       files=[u for u, _ in files]))
        for furl, ftitle in files:
            docs.append(self._file_doc(furl, ftitle, url, page_title=name, crumb=crumb))
        for purl, ptitle in pages:
            k = _key(purl)
            if k in done:
                continue
            done.add(k)
            if k in menu:
                self._note("links to header-menu sections (read by their own source or left out)")
                continue
            if k in self.skip_pages:
                self._note("linked pages left out by the config")
                continue
            self._note("linked pages followed")
            docs.extend(self._read_page(purl, ptitle or _name_from_url(purl), url))
        for k in self.skip_pages - done:
            self._warnings.append("config leaves out %s, which the page no longer links" % k)

        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        if len(docs) < self.min_rows:
            raise RuntimeError(
                "NAB %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (self.folder, len(docs), self.min_rows))
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta.get("hash_basis", ""))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "weak_hashes": weak,
                    "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("NationalAccountabilityBureauCrawler[%s] -> %d document(s), "
                    "%d weak hash(es), %d request(s), %.0fs %s", self.folder,
                    len(docs), weak, self._sent, time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
