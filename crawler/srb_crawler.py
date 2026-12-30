# -*- coding: utf-8 -*-
"""Sindh Revenue Board (SRB), Pakistan: www.srb.gos.pk/srb/.

Onboarded 2026-12-24 on branch feature/pakistan-regulators (user: "lets
onboard Sindh Revenue Board (SRB)"; sheet: "Act, Rules, Amendments,
Notifications, Restoration, Suspension, Circular, Forms").

One instance reads ONE listing page of the site's Downloads menu, named in
config/sources/srb.yml. Each page is one table (`table.display`) holding
every row in its HTML (the site pages it in the browser only), one file
link per row. The page is the folder, named by its own <h1>; the rows sit
directly in it, as in the manual library.

  Sindh Revenue Board (SRB)
    |- Acts, Rules & Amendments     Title                          64
    |- Notifications                Title, Subject, Date          733
    |- Restorations                 Title, Subject, Date          427
    |- Suspensions                  Name, SNTN, Reason, Date    1,436
    |- Forms                        Title, Subject                 26
    |- Circulars                    Title, Subject, Date          104
                                    (counts measured 2026-12-24)

Columns are found by their header, not their position. A row's title is
the site's Title (or Name) column joined to its Subject (or Reason) with
" - ", as SBP's circulars are (user, 2026-12-24); the subject is left off
when it says only what kind of document it is ("NOTIFICATION") or repeats
the title, and stands alone when it already contains the title. A generic
title with nothing to add carries its folder. Rows that still share a
doc_path take their date, or when the dates do not tell them apart the
file's own name. A row that links two files gives two rows.

section_path: none of these pages has a breadcrumb, so it is left empty
(user: if the site has no section path, do not make one up).

Fingerprint: the files answer with no ETag and no Last-Modified (measured
2026-12-24), so a row hashes its file URL and the row's own cells. A file
replaced at the same URL with the same row is not seen; hash_basis says so.

The config may name a menu to watch (`menu_check`): each run reads it, and
an item that no source reads and that is not left out is read into a folder
of its own by the source that holds the check, with a warning, so a new
listing under Downloads is picked up the day it appears.

Measured 2026-12-24: plain GET with a browser User-Agent, no challenge.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote, unquote, urljoin, urlsplit

import requests
from bs4 import BeautifulSoup, Tag

from crawler.fingerprint import stamp_content_hashes
from dynamic_crawler.formfill.runner import _ext_type
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import SiteBlocked, SiteThrottled, check_response, wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")

_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

REGULATOR = "Sindh Revenue Board (SRB)"
#: Waits between retries of a page that answers 503.
_503_WAITS = (45, 120, 300)
TIMEOUT = 60.0

_TABLE_SEL = "table.display"
_MENU_SEL = "ul#menu-demo-menu > li"
#: A cell that says only what kind of document the row is.
_GENERIC = re.compile(r"^(notification|circular|order|public notice|notice|"
                      r"amendment|n/?a|nil|-+)\s*[.:]*$", re.I)
#: A Title/Name cell that is a reference number, kept as reference_no.
_REF = re.compile(r"^\s*(no\b|no\.|circular\s+no|[A-Z][A-Z&()\-]*/)", re.I)
#: A file URL with text glued after the extension (one Suspensions row:
#: ".../SUS-2.pdfNO.SRB-COM-IV/...").
_GLUED = re.compile(r"^(.+?\.(?:pdf|docx?|xlsx?))(.+)$", re.I)

#: Column headers, by what they hold.
_COL_TITLE = ("title", "name")
_COL_SUBJECT = ("subject", "reason")
_COL_DATE = ("date",)
_COL_SNTN = ("sntn", "ntn")


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _norm(s: str) -> str:
    return _WS.sub(" ", re.sub(r"[^\w\s]", " ", (s or "").lower())).strip()


def _iso(dmy: str) -> str:
    for fmt in ("%d-%m-%Y", "%d/%m/%Y", "%d.%m.%Y"):
        try:
            return datetime.strptime(dmy.strip(), fmt).date().isoformat()
        except ValueError:
            continue
    return ""


def _title(title: str, subject: str, folder: str) -> str:
    """The row's title (user, 2026-12-24: Title - Subject)."""
    t, s = title.strip(), subject.strip()
    if s and not _GENERIC.match(s):
        nt, ns = _norm(t), _norm(s)
        if not t or nt == ns or nt in ns:
            t = s
        elif ns not in nt:
            t = "%s - %s" % (t, s)
    if not t or _GENERIC.match(t):
        t = "%s (%s)" % (t or "Untitled", folder)
    return t


def _file_name(url: str) -> str:
    """The file's own name without its extension ("17-11-2020-3")."""
    name = unquote(urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1])
    return re.sub(r"\.(pdf|docx?|xlsx?)$", "", name, flags=re.I) or url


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
        dates = [d.published_date for d in group]
        by_date = all(dates) and len(set(dates)) == len(group)
        names = [_file_name(d.document_url) for d in group]
        by_name = len(set(names)) == len(group)
        for i, d in enumerate(group):
            tag = d.published_date if by_date else (names[i] if by_name else "%d" % (i + 1))
            d.doc_path = d.doc_path[:-1] + ["%s (%s)" % (d.doc_path[-1], tag)]
            d.title = "%s (%s)" % (d.title, tag)
            n += 1
    return n


class SindhRevenueBoardCrawler:
    """One listing page of www.srb.gos.pk; see the module docstring."""

    def __init__(self, seed_url: str,
                 source_system: Optional[str] = None,
                 #: Fewer rows than this is a broken page, not a quiet
                 #: regulator.
                 min_rows: int = 1,
                 #: {"label": menu label, "read": [urls], "left_out": [urls]}
                 menu_check: Optional[dict] = None):
        self.seed_url = seed_url
        self.source_system = source_system or ""
        self.min_rows = min_rows
        self.menu = menu_check or {}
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
    def _request(self, url: str) -> requests.Response:
        """One paced GET; one retry if the site asks us to slow down."""
        for attempt in (1, 2):
            wait_turn(url)
            self._sent += 1
            r = self._send(url)
            try:
                check_response(url, r.status_code, r.headers, "", r.text[:3000])
                return r
            except SiteThrottled:
                if attempt == 2:
                    raise
            except SiteBlocked as e:
                raise SiteBlocked(e.host, e.kind, "%s on request #%d, GET %s" % (
                    e.reason, self._sent, url)) from e
        return r

    def _send(self, url: str) -> requests.Response:
        """The wire call. A dropped connection or a name that will not
        resolve is this machine's network, not the site. Three tries,
        30 / 60 / 120 s apart, then the error ends the run."""
        for i, pause in enumerate((30, 60, 120), 1):
            try:
                return self.session.get(url, timeout=self.timeout, allow_redirects=True)
            except (requests.ConnectionError, requests.Timeout) as e:
                self._warnings.append("network error on %s (%s); waited %ds, try %d"
                                      % (url, type(e).__name__, pause, i + 1))
                logger.warning("SRB: network error on %s (%s); waiting %ds", url,
                               type(e).__name__, pause)
                time.sleep(pause)
        return self.session.get(url, timeout=self.timeout, allow_redirects=True)

    def _get_soup(self, url: str) -> Tuple[BeautifulSoup, str]:
        """(soup, final url). A 503 is waited out three times, then ends
        the run."""
        r = self._request(url)
        for pause in _503_WAITS:
            if r.status_code != 503:
                break
            self._warnings.append("HTTP 503 on %s; waiting %ds and retrying" % (url, pause))
            logger.warning("SRB: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request(url)
        if r.status_code != 200:
            raise RuntimeError(
                "SRB page answered HTTP %d (%s) -- refusing to report an "
                "empty source. Do not retry in a loop." % (r.status_code, url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER), r.url

    def _note(self, key: str, n: int = 1) -> None:
        self._notes[key] = self._notes.get(key, 0) + n

    # ------------------------------------------------------------------ #
    def _menu_items(self, soup: BeautifulSoup) -> List[Tuple[str, str]]:
        """(label, url) of every page under the menu the config names."""
        label = _norm(self.menu.get("label", ""))
        for li in soup.select(_MENU_SEL):
            trig = li.find("a", recursive=False)
            if trig is not None and _norm(_text(trig)) == label:
                out = []
                for a in li.select("ul a[href]"):
                    href = a["href"].strip()
                    if href and not href.startswith("#"):
                        out.append((_text(a), urljoin(self.seed_url, href)))
                return out
        self._warnings.append("%s menu not found -- the header changed shape"
                              % self.menu.get("label"))
        return []

    def _menu_check(self, soup: BeautifulSoup) -> List[Tuple[str, str]]:
        """The menu against the pages the sources read and the items left
        out. Returns the items nobody reads, to be read here; a read or
        left-out entry that is no longer in the menu is warned about."""
        if not self.menu.get("label"):
            return []
        items = self._menu_items(soup)
        read = {u.rstrip("/") for u in self.menu.get("read", [])}
        left = {u.rstrip("/") for u in self.menu.get("left_out", [])}
        seen = {u.rstrip("/") for _, u in items}
        new = []
        for name, url in items:
            u = url.rstrip("/")
            if u in read:
                continue
            if u in left:
                self._note("menu items left out by the config")
                continue
            self._warnings.append("%s menu lists %r (%s), which no source reads -- "
                                  "read into a folder of its own; add it to the config"
                                  % (self.menu["label"], name, url))
            new.append((name, url))
        for u in sorted((read | left) - seen):
            self._warnings.append("the config names %s, which is no longer in the %s menu"
                                  % (u, self.menu["label"]))
        return new

    # ------------------------------------------------------------------ #
    @staticmethod
    def _columns(header: List[str]) -> Dict[str, int]:
        """Column index by role, from the header text."""
        cols: Dict[str, int] = {}
        for i, h in enumerate(header):
            h = h.lower()
            for role, names in (("title", _COL_TITLE), ("subject", _COL_SUBJECT),
                                ("date", _COL_DATE), ("sntn", _COL_SNTN)):
                if role not in cols and any(n in h for n in names):
                    cols[role] = i
                    break
        return cols

    def _row_links(self, tr: Tag, page_url: str) -> List[Tuple[str, str]]:
        """(url, basis) of every file the row links; a glued URL repaired;
        a row with no link gives the page URL and a weak basis."""
        out: List[Tuple[str, str]] = []
        for a in tr.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("#", "mailto:", "javascript:")):
                continue
            m = _GLUED.match(href)
            if m:
                self._note("file links repaired (text glued after the extension)")
                self._warnings.append("file link repaired: %s -> %s" % (href, m.group(1)))
                href = m.group(1)
            out.append((urljoin(page_url, href), ""))
        if not out:
            self._note("rows with no file link on the site")
            return [("", "WEAK: no file link on the site")]
        if len(out) > 1:
            self._note("rows linking more than one file (a row each)")
        return out

    def _listing(self, soup: BeautifulSoup, page_url: str, folder: str) -> List[RegulatoryDocument]:
        table = soup.select_one(_TABLE_SEL)
        if table is None:
            raise RuntimeError("SRB: no table (%s) on %s -- the page changed shape"
                               % (_TABLE_SEL, page_url))
        header = [_text(th) for th in table.select("thead th")]
        cols = self._columns(header)
        if "title" not in cols:
            raise RuntimeError("SRB: no Title or Name column in %r on %s -- the "
                               "page changed shape" % (header, page_url))
        docs: List[RegulatoryDocument] = []
        for tr in table.select("tbody tr"):
            cells = [_text(td) for td in tr.find_all("td")]
            if not any(cells):
                continue

            def cell(role: str) -> str:
                i = cols.get(role)
                return cells[i] if i is not None and i < len(cells) else ""

            raw_title, subject, date_s, sntn = cell("title"), cell("subject"), cell("date"), cell("sntn")
            date = _iso(date_s) if date_s else ""
            if date_s and not date:
                self._note("dates the site wrote in another form (kept as text)")
            title = _title(raw_title, subject, folder)
            for url, weak in self._row_links(tr, page_url):
                if not url:
                    url = "%s#%s" % (page_url.rstrip("/") + "/", quote(raw_title or title, safe=""))
                basis = ("url|title|subject|date (%s)" % weak if weak else
                         "url|title|subject|date (the site's files carry no ETag or "
                         "Last-Modified: a file replaced at the same URL is not seen)")
                docs.append(RegulatoryDocument(
                    regulator=self.regulator,
                    source_system=self.source_system,
                    category=folder,
                    title=title,
                    document_url=url,
                    source_page_url=page_url,
                    published_date=date,
                    reference_no=raw_title if _REF.match(raw_title or "") else "",
                    file_type="HTML" if weak else _ext_type(url),
                    doc_path=[self.regulator, folder, title],
                    content_hash=content_key("|".join((url, raw_title, subject, date_s, sntn))),
                    extra_meta={"section_path": "",
                                "record_kind": "document",
                                "hash_basis": basis,
                                "site_title": raw_title,
                                **({"subject": subject} if subject else {}),
                                **({"sntn": sntn} if sntn else {})},
                ))
        self._note("pages without a breadcrumb (section path left empty)")
        return docs

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent = [], {}, 0
        soup, final = self._get_soup(self.seed_url)
        folder = _text(soup.find("h1"))
        if not folder:
            raise RuntimeError("SRB: no <h1> on %s -- the page changed shape" % final)
        self.source_system = self.source_system or folder
        docs = self._listing(soup, final, folder)
        if len(docs) < self.min_rows:
            raise RuntimeError(
                "SRB %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (final, len(docs), self.min_rows))
        for name, url in self._menu_check(soup):
            s2, f2 = self._get_soup(url)
            sub = _text(s2.find("h1")) or name
            try:
                docs.extend(self._listing(s2, f2, sub))
                self._note("new menu pages read")
            except RuntimeError as e:
                self._warnings.append("new menu page %s not read: %s" % (url, e))
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        dup = len(docs) - len({d.document_url for d in docs})
        if dup:
            self._notes["rows sharing a file with another row"] = dup
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta.get("hash_basis", ""))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "weak_hashes": weak,
                    "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        for w in self._warnings:
            logger.warning("SRB: %s", w)
        logger.info("SindhRevenueBoardCrawler[%s] -> %d document(s), %d weak hash(es), "
                    "%d request(s), %.0fs %s", folder, len(docs), weak, self._sent,
                    time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
