# -*- coding: utf-8 -*-
"""Competition Commission of Pakistan (CCP): the law pages of cc.gov.pk.

Onboarded 2026-12-21 on branch feature/pakistan-regulators. The user, the
same day: everything under the header menu "THE LAW", and whatever is added
there later. On 2026-12-21 the menu lists MRTPO Law, Competition Act 2010,
Commission's Mandate, Rules, Regulations, Notifications and Guidelines.

One instance reads the whole menu. config/sources/ccp.yml names the page
the menu is read from (`seed_url`) and the menu's label (`menu_label`);
every item of that menu is a folder found at run time, under the umbrella
(the source's name, "The Law"), and a new item is read on the next run
with no config change. An item can be left out by URL (`left_out`; none
on 2026-12-21).

The same class reads ENFORCEMENT / ORDERS (user, 2026-12-21), a second
source. That menu nests: a page under a top item is a folder inside it
(Orders > All Orders By Commission), and leaving an item out leaves out
everything under it. The menu is read from the page's own markup by
counting lists (_MenuAnchors), because the header closes one list item
twice and lxml then ends the menu early. All Orders folds its orders into
one accordion per year; each fold's title is a subfolder like an h2. Order
PDFs sit on appadminccp.cc.gov.pk; an order's "View" page is not followed
(links inside a table row never are).

Nothing inside a page is named in this code. Every item's
page is read in its content (everything between the page-title band,
section.main-subhead, and the footer; blocks the site hides are dropped):

  * every h2 heading outside a table: a subfolder ("Merger Control",
    "Service Regulations", ...); a heading the site adds is read;
  * every table row: its title cell, its date cell when it has one, and
    each file it links (Download and View link the same file: one row);
  * every file linked outside a table (the Competition Act page's PDF);
  * every page of the site linked from the content, followed once and read
    the same way, unless it is a header-menu item (a section of its own);
  * the page's own text, when it holds MIN_PROSE characters beyond its
    links and tables (the Competition Act page, about 6,300 characters):
    one HTML row.

No listing is paged; every row is in the page's HTML (no DataTable).

doc_path: regulator > umbrella > menu item > [heading] > title; category
is the menu item. section_path: the breadcrumb the page shows
(ol.breadcrumb, "THE LAW > NOTIFICATIONS"; the Commission's Mandate page
shows "ABOUT CCP > COMMISSION's MANDATE"), empty on a page that shows none
(the Competition Act page).

A page whose title band shows only the menu's label (MRTPO Law: "THE LAW")
takes its first heading as the page row's title ("Monopolies and
Restrictive Trade Practices Ordinance, 1970"), else the menu item's name.

Titles: the row's title cell; a title several rows share in one folder
(the "Amendments in ... Regulations" notifications) takes its date; a
short title that names no kind of document and no year carries its folder.

Hashes: a file row hashes url|title|Last-Modified|length from a HEAD
(measured 2026-12-21: 200, application/pdf, both headers). An HTML row
hashes its visible text.

Helpers copied from crawler/fia_crawler.py and crawler/nab_crawler.py, not
imported.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime
from html.parser import HTMLParser
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlsplit

import requests
from requests.utils import requote_uri
from bs4 import BeautifulSoup, Comment, Tag

from crawler.fingerprint import stamp_content_hashes
from dynamic_crawler.formfill.runner import _ext_type, _is_doc
from generic_crawler.crawler import absolutize_html, content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteBlocked, SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

REGULATOR = "Competition Commission of Pakistan (CCP)"
#: The site, and the server the order PDFs sit on.
HOSTS = {"cc.gov.pk", "www.cc.gov.pk", "appadminccp.cc.gov.pk"}

#: A page's text beyond its links and tables above this many characters is
#: content and gets an HTML row.
MIN_PROSE = 200
#: Waits between retries of a page that answers 503.
_503_WAITS = (45, 120, 300)
TIMEOUT = 60.0

_TITLE_BAND_SEL = "section.main-subhead"
_CRUMB_SEL = "ol.breadcrumb"
_MENU_SEL = "header#header-container"
_HIDDEN_SEL = ".d-none, .hidden, [style*='display:none'], [style*='display: none']"
#: Table header words the site sets in h2 inside the table.
_TABLE_HEADS = {"#", "title", "date", "download", "downloads", "view"}
_FILE_CTYPES = ("pdf", "officedocument", "msword", "ms-excel", "octet-stream",
                "zip", "rar")
_DATE_FORMATS = ("%d %b %Y", "%d %B %Y", "%d-%b-%Y", "%d-%B-%Y", "%b %Y", "%B %Y", "%Y")
#: A subfolder heading: an h2 outside a table, or the title of one fold of
#: an accordion (the year of All Orders).
_ACCORDION = "accordion-header"
_GENERIC = re.compile(r"^(here|click\s*here|download|view|open|pdf|link|read\s*more|"
                      r"more|file|document|details?|attachment|notification|circular|"
                      r"order|n/?a)\s*[.:!-]*$", re.I)
#: Words that say what kind of document a title is.
_DOC_WORD = re.compile(r"\b(acts?|ordinances?|code|rules?|regulations?|polic(y|ies)|forms?|"
                       r"notifications?|orders?|circulars?|reports?|laws?|guidelines?|"
                       r"manual|schedules?|amendments?|corrigenda|applications?|"
                       r"reminder|delegation)\b", re.I)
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


def _folder_name(heading: str) -> str:
    """'COMPETITION ACT, 2010' -> 'Competition Act, 2010'."""
    h = _WS.sub(" ", heading).strip()
    return h.title() if h.isupper() and len(h.replace(" ", "")) > 3 else h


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
    """Two rows with one doc_path take the date, or when the dates do not
    tell them apart the file's own name, into the leaf and the title.
    Returns how many rows were renamed."""
    groups: Dict[str, List[RegulatoryDocument]] = {}
    for d in docs:
        groups.setdefault(" | ".join(d.doc_path), []).append(d)
    n = 0
    for group in groups.values():
        if len(group) < 2:
            continue
        dates = [d.extra_meta.get("date_shown") or d.published_date for d in group]
        by_date = all(dates) and len(set(dates)) == len(group)
        # a page and its own file under one name (the Competition Act page
        # and the Act's PDF): told apart by kind
        kinds = ["page" if d.file_type == "HTML" else d.file_type for d in group]
        by_kind = not by_date and len(set(kinds)) == len(group)
        for d, date, kind in zip(group, dates, kinds):
            tag = date if by_date else kind if by_kind else \
                unquote(urlsplit(d.document_url).path.rstrip("/").rsplit("/", 1)[-1])
            d.doc_path = d.doc_path[:-1] + ["%s (%s)" % (d.doc_path[-1], tag)]
            d.title = "%s (%s)" % (d.title, tag)
            n += 1
    return n


def _date(words: str) -> Tuple[Optional[str], Optional[int]]:
    """'08 May 2025' -> ('2025-05-08', 2025); 'Sep 2020' / '2020' -> (None,
    2020): a month or a year alone is not a day."""
    w = _WS.sub(" ", words or "").strip()
    w = re.sub(r"\s*-\s*", "-", w)          # "01- Dec- 2026"
    for fmt in _DATE_FORMATS:
        try:
            d = datetime.strptime(w, fmt)
        except ValueError:
            continue
        return (d.date().isoformat() if fmt.startswith("%d") else None), d.year
    return None, None


def _is_date(words: str) -> bool:
    return _date(words)[1] is not None


def _name_from_url(url: str) -> str:
    stem = unquote(urlsplit(url).path.rsplit("/", 1)[-1]).rsplit(".", 1)[0]
    return _WS.sub(" ", re.sub(r"[_\-]+", " ", stem)).strip()


def _is_file(url: str) -> bool:
    return _is_doc(unquote(url))


def _host(url: str) -> str:
    return urlsplit(url).netloc.lower()


class _MenuAnchors(HTMLParser):
    """Every link of the page with the number of lists it sits in, read
    from the page's own markup. The header's markup closes a list item
    twice (Enforcement > Orders), which lxml repairs by closing the whole
    menu early; counting <ul> alone is immune to that. Commented-out items
    are not links."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.links: List[List] = []      # [depth, href, text]
        self._open: Optional[List] = None

    def handle_starttag(self, tag, attrs):
        if tag == "ul":
            self.depth += 1
        elif tag == "a":
            self._open = [self.depth, dict(attrs).get("href") or "", ""]
            self.links.append(self._open)

    def handle_endtag(self, tag):
        if tag == "ul":
            self.depth = max(0, self.depth - 1)
        elif tag == "a":
            self._open = None

    def handle_data(self, data):
        if self._open is not None:
            self._open[2] += data


def _key(url: str) -> str:
    p = urlsplit(url)
    return "%s%s" % (p.netloc.lower().replace("www.", ""), p.path.rstrip("/").lower())


class CompetitionCommissionPakistanCrawler:
    """Every page of one header menu of cc.gov.pk; see the module docstring."""

    def __init__(self, seed_url: str, source_system: str = "The Law",
                 #: The header menu whose items are read.
                 menu_label: str = "THE LAW",
                 #: Fewer rows than this, all items together, is a broken
                 #: site, not a quiet regulator.
                 min_rows: int = 1,
                 #: Menu items not read, by URL; one the menu no longer
                 #: lists is a warning.
                 left_out: Optional[List[str]] = None):
        self.seed_url = seed_url
        self.source_system = source_system
        self.umbrella = source_system
        self.menu_label = menu_label
        self.folder = ""          # the menu item being read
        self.min_rows = min_rows
        self.left_out = list(left_out or [])
        self._raw = ""
        self.regulator = REGULATOR
        self.timeout = TIMEOUT
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.session.headers["Accept-Language"] = "en"
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._notes: Dict[str, int] = {}
        self._sent = 0
        self._seen_files: set = set()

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
            body = r.text[:3000] if method == "GET" else ""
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
        resolve is this machine's network, not the site. Three tries,
        30 / 60 / 120 s apart, then the error ends the run."""
        for i, pause in enumerate((30, 60, 120), 1):
            try:
                return self.session.request(method, url, timeout=self.timeout,
                                            allow_redirects=True, **kw)
            except (requests.ConnectionError, requests.Timeout) as e:
                self._warnings.append("network error on %s (%s); waited %ds, try %d"
                                      % (url, type(e).__name__, pause, i + 1))
                logger.warning("CCP: network error on %s (%s); waiting %ds", url,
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
            logger.warning("CCP: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request("GET", url)
        if r.status_code != 200:
            raise RuntimeError(
                "CCP page answered HTTP %d (%s) -- refusing to report an "
                "empty source. Do not retry in a loop." % (r.status_code, url))
        r.encoding = "utf-8"
        self._raw = r.text
        return BeautifulSoup(r.text, PARSER), r.url

    def _note(self, key: str, n: int = 1) -> None:
        self._notes[key] = self._notes.get(key, 0) + n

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
    def _crumb(self, soup: BeautifulSoup) -> str:
        """The breadcrumb the page shows; "" when it shows none. Never
        built from the folders."""
        ol = soup.select_one(_CRUMB_SEL)
        crumb = " > ".join(x for x in (_text(li) for li in ol.find_all("li")) if x) if ol else ""
        if not crumb:
            self._note("pages with no breadcrumb (section_path left empty)")
        return crumb

    def _content(self, soup: BeautifulSoup, url: str) -> Tuple[str, List[Tag]]:
        """(the page's own title, the blocks between the title band and
        the footer), hidden blocks removed."""
        band = soup.select_one(_TITLE_BAND_SEL)
        if band is None:
            raise RuntimeError("no page-title band (%s) on %s -- the page changed "
                               "shape" % (_TITLE_BAND_SEL, url))
        name = _folder_name(_text(band.find(["h1", "h2"]) or band))
        blocks = []
        for sib in band.find_next_siblings():
            if sib.name == "footer":
                break
            if sib.name in ("script", "link", "style", "meta", "noscript"):
                continue
            blocks.append(sib)
        hidden = 0
        for b in blocks:
            for el in b.select(_HIDDEN_SEL):
                el.decompose()
                hidden += 1
        if hidden:
            self._note("hidden blocks, not read", hidden)
        return name, blocks

    def _menu(self, soup: BeautifulSoup) -> Dict[str, Tuple[str, str]]:
        """Header-menu items (any label): page key -> (text, url)."""
        out: Dict[str, Tuple[str, str]] = {}
        hdr = soup.select_one(_MENU_SEL)
        for a in (hdr.find_all("a", href=True) if hdr else []):
            url = urljoin(self.seed_url, a["href"].strip())
            if _host(url) in HOSTS and not _is_file(url):
                out[_key(url)] = (_text(a), url)
        return out

    def _menu_items(self, final: str) -> List[Tuple[List[str], str]]:
        """(folder chain, url) of every page under the header menu labelled
        menu_label, in the site's order: a top item is a folder, a page
        under it a folder inside it (Orders > All Orders By Commission). An
        item left out by URL is left out with everything under it. No menu,
        or a menu with no pages, ends the run."""
        parser = _MenuAnchors()
        parser.feed(self._raw)
        links = parser.links
        label = self.menu_label.strip().lower()
        at = next((i for i, (_, _, t) in enumerate(links)
                   if _WS.sub(" ", t).strip().lower() == label), None)
        if at is None:
            raise RuntimeError("CCP: the %s menu is not on %s -- the header changed "
                               "shape" % (self.menu_label, final))
        base = links[at][0]
        left = {_key(u) for u in self.left_out}
        out: List[Tuple[List[str], str]] = []
        seen, chain = set(), []          # chain: [(depth, name)]
        skip_below = None
        for depth, href, text in links[at + 1:]:
            if depth <= base:
                break
            if skip_below is not None and depth > skip_below:
                continue
            skip_below = None
            name = _folder_name(_WS.sub(" ", text).strip())
            chain = [(d, n) for d, n in chain if d < depth] + [(depth, name)]
            href = href.strip()
            if not href or href.startswith(("#", "javascript:")):
                continue
            url = urljoin(final, href)
            k = _key(url)
            if k in left:
                self._note("menu items left out by the config (with what is under them)")
                seen.add(k)
                skip_below = depth
                continue
            if _host(url) not in HOSTS or _is_file(url) or k in seen:
                continue
            seen.add(k)
            out.append(([n for _, n in chain] or [_name_from_url(url)], url))
        for k in left - seen:
            self._warnings.append("config leaves out %s, which the menu no longer lists" % k)
        if not out:
            raise RuntimeError("CCP: the %s menu lists no pages -- the header changed "
                               "shape" % self.menu_label)
        return out

    def _page_title(self, band_name: str, blocks: List[Tag]) -> str:
        """The page's own title; when the band shows only the menu's label
        (MRTPO Law), the first heading of the content, else the item."""
        if band_name.lower() not in (self.menu_label.lower(), self.umbrella.lower()):
            return band_name
        for b in blocks:
            for h in b.find_all(["h1", "h2", "h3", "h4"]):
                t = _text(h)
                if t and t.lower() not in (self.menu_label.lower(), self.umbrella.lower()) \
                        and "\ufffd" not in t and len(t.split()) <= 15:
                    return _folder_name(t)
        return self.folder

    # ------------------------------------------------------------------ #
    def _file_doc(self, url: str, title: str, folder: List[str], found_on: str,
                  crumb: str, date_shown: str = "") -> Optional[RegulatoryDocument]:
        url = requote_uri(url)
        key = (url, title)
        if key in self._seen_files:
            self._note("file links repeated in a row or page")
            return None
        self._seen_files.add(key)
        title = _standalone(title, (folder or [self.folder])[-1])
        date, year = _date(date_shown)
        stamp, basis = self._stamp(url)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            published_date=date,
            year=year,
            source_page_url=found_on,
            file_type=_ext_type(unquote(url)),
            doc_path=[self.regulator, self.umbrella, self.folder] + folder + [title],
            content_hash=content_key("%s|%s|%s" % (url, title, stamp)),
            extra_meta={"section_path": crumb,
                        "record_kind": "document",
                        "hash_basis": basis,
                        **({"file_stamp": stamp} if stamp else {}),
                        **({"date_shown": date_shown} if date_shown else {})},
        )

    def _page_doc(self, url: str, title: str, blocks: List[Tag], folder: List[str],
                  crumb: str, files: List[str]) -> RegulatoryDocument:
        parts = []
        for b in blocks:
            for c in b.find_all(string=lambda s: isinstance(s, Comment)):
                c.extract()
            for el in b.find_all(["script", "style", "noscript", "form", "iframe", "svg"]):
                el.decompose()
            parts.append(str(b))
        frag = absolutize_html("\n".join(parts), url)
        text = _visible_text(frag)
        title = _standalone(title, (folder or [self.folder])[-1])
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            source_page_url=url,
            file_type="HTML",
            doc_path=[self.regulator, self.umbrella, self.folder] + folder + [title],
            document_html=frag,
            content_hash=content_key(text),
            extra_meta={"section_path": crumb,
                        "content_text": text,
                        "record_kind": "page",
                        "content_hash_basis": "visible-text",
                        "files": files},
        )

    @staticmethod
    def _prose(blocks: List[Tag]) -> int:
        """Characters of the content that are neither a link's name nor a
        table cell."""
        return sum(len(s.strip()) for b in blocks for s in b.find_all(string=True)
                   if s.find_parent(["a", "table", "script", "style"]) is None)

    def _read(self, url: str, folder: List[str], menu: Dict[str, Tuple[str, str]],
              done: set, depth: int = 0,
              loaded: Optional[Tuple[BeautifulSoup, str]] = None) -> List[RegulatoryDocument]:
        soup, final = loaded or self._get_soup(url)
        crumb = self._crumb(soup)
        name, blocks = self._content(soup, final)
        docs: List[RegulatoryDocument] = []
        group: List[str] = []
        files_seen: List[str] = []
        pages: List[Tuple[str, str]] = []
        for b in blocks:
            for el in b.find_all(lambda t: t.name in ("h2", "tr", "a") or (
                    t.name == "div" and _ACCORDION in (t.get("class") or []))):
                if el.name in ("h2", "div"):
                    if el.find_parent("table") is not None:
                        continue
                    h = _text(el)
                    if h and h.lower() not in _TABLE_HEADS and _key(h) != _key(name):
                        if _folder_name(h).lower() != name.lower():
                            group = [_folder_name(h)]
                    continue
                if el.name == "tr":
                    cells = el.find_all("td", recursive=False)
                    if not cells:
                        continue
                    texts = [_text(c) for c in cells]
                    title = next((t for t in texts if t and not t.isdigit() and not _is_date(t)
                                  and t.lower() not in _TABLE_HEADS), "")
                    date_shown = next((t for t in texts if t and _is_date(t) and not t.isdigit()
                                       or re.fullmatch(r"(19|20)\d{2}", t or "")), "")
                    furls = []
                    for a in el.find_all("a", href=True):
                        u = urljoin(final, a["href"].strip())
                        if _host(u) in HOSTS and _is_file(u) and u not in furls:
                            furls.append(u)
                    if not furls:
                        if title:
                            self._note("table rows with no file")
                        continue
                    for u in furls:
                        files_seen.append(u)
                        d = self._file_doc(u, title or _name_from_url(u), folder + group,
                                           final, crumb, date_shown)
                        if d is not None:
                            docs.append(d)
                    continue
                # a link outside a table row
                if el.find_parent("tr") is not None:
                    continue
                href = el["href"].strip()
                if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                    continue
                u = urljoin(final, href)
                if _host(u) not in HOSTS:
                    self._note("off-site links (not stored)")
                    continue
                if _is_file(u):
                    files_seen.append(u)
                    t = _text(el)
                    t = name if (not t or _GENERIC.match(t)) else t
                    d = self._file_doc(u, t, folder + group, final, crumb)
                    if d is not None:
                        docs.append(d)
                else:
                    pages.append((u, _text(el)))
        if self._prose(blocks) >= MIN_PROSE:
            title = self._page_title(name, blocks) if depth == 0 else name
            docs.insert(0, self._page_doc(final, title, blocks, folder, crumb, files_seen))
        for u, t in pages:
            k = _key(u)
            if k in done:
                continue
            done.add(k)
            if k in menu:
                self._note("links to header-menu pages (their own section)")
                continue
            if depth >= 1:
                self._note("page links below depth 1 (not followed)")
                continue
            self._note("linked pages followed")
            docs.extend(self._read(u, folder + [_folder_name(t) or _name_from_url(u)],
                                   menu, done, depth + 1))
        return docs

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent = [], {}, 0
        self._seen_files = set()
        soup, final = self._get_soup(self.seed_url)
        items = self._menu_items(final)
        menu = self._menu(soup)
        self._note("menu items read", len(items))
        done = {_key(u) for _, u in items}
        docs: List[RegulatoryDocument] = []
        by_item: Dict[str, int] = {}
        for chain, url in items:
            self.folder = chain[0]
            loaded = (soup, final) if _key(url) == _key(final) else None
            got = self._read(url, chain[1:], menu, done, loaded=loaded)
            by_item[" > ".join(chain)] = len(got)
            if not got:
                self._warnings.append("%s menu item %r (%s) gave no rows"
                                      % (self.menu_label, " > ".join(chain), url))
            docs.extend(got)
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        if len(docs) < self.min_rows:
            raise RuntimeError(
                "CCP %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (self.source_system, len(docs), self.min_rows))
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta.get("hash_basis", ""))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "weak_hashes": weak,
                    "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "by_item": by_item,
            "source": self.seed_url,
        }
        logger.info("CompetitionCommissionPakistanCrawler[%s] -> %d document(s), "
                    "%d weak hash(es), %d request(s), %.0fs %s", self.source_system,
                    len(docs), weak, self._sent, time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
