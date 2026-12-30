# -*- coding: utf-8 -*-
"""Federal Board of Revenue (FBR), Pakistan: the Legal Resources menu of
www.fbr.gov.pk.

Rebuilt 2026-12-21 to the rules every regulator follows: each source names
its page(s) in config/sources/fbr.yml (`seed_url` or `pages`, `group`,
`min_rows`, `skip_pages`, `menu_check`, `umbrella`); nothing below a page
is named in code; section_path is the breadcrumb the page shows
(ol.breadcrumb, e.g. "Home > Orders > Circulars"), never built from the
folders, and empty on a page that shows none; a short title that names no
kind of document and no year carries its folder; the JSON tables are asked
for every row at once (show-all). The JSON-fed pages (/Orders/..,
/ShowSROs?..) are loaded once each for their breadcrumb.

Onboarded 2026-12-17 on branch feature/pakistan-regulators. The manual
library's FBR branch is Legal Resources with eight children (Acts,
Ordinance, Rules, SROs / Notifications, Orders / Circulars, Tax Forms,
Publication / Brochures, Taxpayers Audit), which is the site's own menu.
Measured on 2026-12-17 from one cached copy of each listing and a sample of
every kind of page below them.

One class, one source per instance; the sources as configured:

  * "acts", "ordinance", "rules" -- the three groups (h3 + list) of
    /act-rules-ordinances/131226. Each link is a file (on
    download1.fbr.gov.pk, or a /Downloads/?id= link that redirects there)
    or a category page (/categ/<slug>/<id>: a table of files, one per
    version of the act, "as amended up to ...").
  * "sros" -- /sros: three groups (Inland Revenue, Customs, UNSC
    Resolution). Income Tax, Sales Tax, Federal Excise, Customs and UNSC
    SROs are DataTables fed by POST /Home/LoadSROs (department=...), about
    4,900 rows in all; Customs Active SROs Import/Export are static tables
    (about 160 active SROs; the Import table nests each one's amending
    SROs, which are kept on the active SRO's row as "Amending SROs: ..."
    in its detail, since their files are rows of the LoadSROs archive);
    the Sales Tax SRO groupings page embeds a Google sheet and has no
    files.
  * "orders" -- /orders: two groups (Inland Revenue, Customs), eleven
    /Orders/<slug>/<id> pages, each a DataTable fed by POST
    /Home/ShowOrdersFiltered (CategoryID=<id>, Parent=true), about 2,200
    rows in all.
  * "tax-forms" -- the menu's Income Tax Return Form page (a list of
    xls/xlsx files) and Withholding Tax Forms page (three category pages).
  * "publications" -- /publications-brochures/131209: Publications (ten
    sub-pages, each a table of files), Brochures (two category pages and
    files), Pakistan Economic Survey (files).
  * "audit" -- /taxpayers-audit/131228: the Audit Policy category page and
    a judgment. NOT READ: the eight "NTNs of cases selected for audit"
    pages (lists of taxpayer numbers, not regulation; user, 2026-12-17).

The walk is dynamic: a listing's links are taken as the page shows them,
under the heading they sit under; a link to a site page is followed (up to
MAX_DEPTH levels) and its files become rows under that page's name; nothing
is named in advance. Only files on fbr.gov.pk hosts are rows (the
research page links three papers on other sites: noted, not stored); a
tab, CR or LF inside an href is dropped the way a browser drops it. A
page with MIN_PROSE characters of its own text
beyond its link names is a row too (no FBR page measured has any; the rule
is here so a page that gains text later gets its row without a code
change).

doc_path: regulator > <umbrella> > <source> > [group] > [page] ... > title.
section_path: the breadcrumb of the page the row was found on.

Hashes: a file row hashes url|title|reference|date|detail from the listing
or JSON row; there is no HEAD per file. The file server names uploads with
an upload timestamp (3,452 of 4,566 URLs measured on 2026-12-17), so a
replaced file is a new URL; the remaining names are the pre-2010 SRO
archive, which a change in place would not show. Stamping 8,100 files with
a HEAD at the pacer's rate would add about six hours to every run. An HTML
row hashes its visible text.

Updates box (user, 2026-12-22). The home page's "Updates" box lists the
five newest documents, each a /Downloads/?id=<record id>&Type=SROs|Docs
link; the id is the SROID or DocumentID of the JSON tables. A source with
`updates_check: {type: SROs|Docs}` compares the box's items of that type
with its own rows by record id. An item no listing holds is a warning and
a row: on 2026-12-21 Sales Tax General Orders No. 43 and 44 of 2026 were in
the box but not on the Orders page, whose Sales Tax General Orders table
stops in 2023. The row is filed under the source's folder whose name the
title carries ("Sales Tax General Order No. 43 ..." -> Inland Revenue >
Sales Tax General Orders), else under "Updates"; its section_path is empty
(the home page shows no breadcrumb); its URL is the file the link redirects
to. The box keeps only five items, so an item is remembered in a small
state file (`state_file`) and its row is kept on later runs after it has
left the box, until a listing holds it.

Embedded Google Sheets (user, 2026-12-22). A page whose content block
embeds a published Google Sheet (an iframe to docs.google.com/spreadsheets
/d/e/<key>/pubhtml) shows the sheet, not text: "Chronological and Subject
Wise Grouping of ST SROs" is a 16-tab sheet of 1,395 Sales Tax SROs. Every
tab the sheet lists is a subfolder under the page, holding one row: the
tab's table as the tab shows it (its filter applied), one line per row,
links unwrapped from Google's redirect, hashed on that text. A tab added
later is a new subfolder without a code change. One request for the
sheet's tab list and one per tab, to docs.google.com. Any other iframe in a
content block is a warning, so new embedded content is never dropped
silently.

Helpers copied from crawler/nab_crawler.py, not imported.
"""
from __future__ import annotations

import html as _html
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urljoin, urlsplit

import requests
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

REGULATOR = "Federal Board of Revenue (FBR)"
BASE = "https://www.fbr.gov.pk"
HOSTS = {"fbr.gov.pk", "www.fbr.gov.pk"}
FILE_HOST = "download1.fbr.gov.pk"
#: A page whose text, link names removed, is at least this long is content
#: and gets an HTML row of its own.
MIN_PROSE = 200
#: Listing (0) > group page (1) > nested page (2, Withholding Tax Forms'
#: category pages). Deeper is a loop or a wander, not content.
MAX_DEPTH = 2
#: Rows asked of the SRO endpoint at once; 2,000 answered in one page.
SRO_PAGE = 5000
#: Waits between retries of a page that answers 503.
_503_WAITS = (45, 120, 300)
TIMEOUT = 60.0

_MAIN_SEL = "div.MainContentArea, div.table-responsive, table.data"
_ORDERS_API = f"{BASE}/Home/ShowOrdersFiltered"
_SROS_API = f"{BASE}/Home/LoadSROs"
_ORDERS_PAGE = re.compile(r"/Orders/[^/]+/(\d+)\s*$", re.I)
_SROS_PAGE = re.compile(r"/ShowSROs\?", re.I)
_CRUMB_SEL = "ol.breadcrumb"
_DOWNLOAD_LINK = re.compile(r"/Downloads/\?id=\d+", re.I)
_JSON_DATE = re.compile(r"/Date\((-?\d+)\)/")
_CELL_DATE = re.compile(r"^[A-Z][a-z]{2} \d{1,2} \d{4}$")
_SRO_NO = re.compile(r"^\d+\(I\)/\d{4}$")
_TAG = re.compile(r"<[^>]+>")
_SHEET_SRC = re.compile(r"^(https://docs\.google\.com/spreadsheets/d/e/[\w-]+)/pubhtml", re.I)
_SHEET_TAB = re.compile(r'items\.push\(\{name: "((?:[^"\\]|\\.)*)", pageUrl: "(?:[^"\\]|\\.)*", gid: "(\d+)"')
_CTRL = re.compile(r"[\t\r\n]")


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


def _name_from_url(url: str) -> str:
    stem = unquote(urlsplit(url).path.rsplit("/", 1)[-1]).rsplit(".", 1)[0]
    return _WS.sub(" ", re.sub(r"[_\-]+", " ", stem)).strip()


def _host(url: str) -> str:
    return urlsplit(url).netloc.lower()


def _is_file(url: str) -> bool:
    return _host(url).endswith("fbr.gov.pk") and (
        _host(url) == FILE_HOST or bool(_DOWNLOAD_LINK.search(url)) or _is_doc(url))


def _href(value: str) -> str:
    """An href as a browser reads it: ASCII tab, CR and LF dropped (one SRO
    row's file URL has a CRLF in the middle), outer whitespace stripped."""
    return _CTRL.sub("", value or "").strip()


def _heading(text: str) -> str:
    """'PAKISTAN ECONOMIC SURVEY' -> 'Pakistan Economic Survey'."""
    return text.title() if text.isupper() else text


def _key(name: str) -> str:
    """A heading that repeats the page's own name (the Year Books page is
    headed "FBR Year Books"; the Reviews page "FBR Biannual/Quarterly
    Review") is not a subfolder: compare letters only, singular."""
    return re.sub(r"[^a-z0-9]", "", name.lower()).rstrip("s")


_GENERIC = re.compile(r"^(here|click\s*here|download|view|open|pdf|link|read\s*more|"
                      r"more|file|document|details?|attachment|notification|circular|"
                      r"order|n/?a)\s*[.:!-]*$", re.I)


#: Words that say what kind of document a title is.
_DOC_WORD = re.compile(r"\b(acts?|ordinances?|code|rules?|regulations?|polic(y|ies)|forms?|"
                       r"notifications?|orders?|circulars?|sros?|reports?|reviews?|books?|"
                       r"survey|brochures?|publications?|judgm?ents?|laws?|guide(lines)?|"
                       r"manual|schedules?|returns?|statements?|gazette|budget|procedures?|"
                       r"instructions?|bill|charter|treaty|agreement|convention|resolutions?|"
                       r"amendments?|explanation|clarification)\b", re.I)
_YEAR = re.compile(r"\b(19|20)\d{2}\b")
_SHORT_WORDS = 6


def _clear(title: str, context: str) -> str:
    """No ambiguous titles: a generic or very short title ("Click Here",
    "Notification", "MTB"), or a short one that names no kind of document
    and no year ("Capital Value Tax Deposits", "15 - Agreed Assessments"),
    carries its folder in brackets."""
    t = title.strip()
    if not context or context.lower() in t.lower():
        return title
    if len(t) < 6 or _GENERIC.match(t):
        return "%s (%s)" % (t, context)
    if len(t.split()) <= _SHORT_WORDS and not _DOC_WORD.search(t) and not _YEAR.search(t):
        return "%s (%s)" % (t, context)
    return title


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


def _json_date(value: Optional[str]) -> Optional[str]:
    """'/Date(1797274800000)/' -> '2026-12-15'. The site's sentinel for no
    date is the year 9999; that is None."""
    m = _JSON_DATE.search(value or "")
    if not m:
        return None
    d = datetime.fromtimestamp(int(m.group(1)) / 1000, tz=timezone.utc).date()
    return d.isoformat() if d.year <= 2100 else None


def _cell_date(words: str) -> Optional[str]:
    """'Jun 30 2026' -> '2026-06-30'."""
    try:
        return datetime.strptime(words, "%b %d %Y").date().isoformat()
    except ValueError:
        return None


class FederalBoardOfRevenueCrawler:
    """One FBR source; see the module docstring."""

    def __init__(self, source_system: str,
                 #: The source's page; or `pages`, several pages each filed
                 #: in a subfolder ([{"folder": .., "url": ..}]).
                 seed_url: Optional[str] = None,
                 pages: Optional[List[dict]] = None,
                 #: Keep only the links under this heading of the page (the
                 #: Acts, Ordinance and Rules groups share one page).
                 group: Optional[str] = None,
                 #: The menu the sources sit under, as the site names it.
                 #: the home page box's own heading, in full (user,
                 #: 2026-12-22; was "Legal Resources", the manual library's name)
                 umbrella: str = "Legal Resources / Publications",
                 #: Fewer rows than this is a broken page, not a quiet
                 #: regulator.
                 min_rows: int = 1,
                 #: Page addresses (regular expressions) not followed.
                 skip_pages: Iterable[str] = (),
                 #: {"label": .., "read": [urls], "left_out": [urls]}: the
                 #: home page's menu of that label.
                 menu_check: Optional[dict] = None,
                 #: {"type": "SROs" | "Docs", "state_file": path}: the home
                 #: page's Updates box, items of that type (see the module
                 #: docstring).
                 updates_check: Optional[dict] = None):
        if pages:
            self.seeds = [(p.get("folder"), p["url"]) for p in pages]
        elif seed_url:
            self.seeds = [(None, seed_url)]
        else:
            raise ValueError("FBR source %r names no page" % source_system)
        self.folder = source_system
        self.group = group
        self.umbrella = umbrella
        self.min_rows = min_rows
        self.skip = [re.compile(x, re.I) for x in skip_pages]
        self.menu = menu_check or {}
        self.updates = updates_check or {}
        self.seed_url = self.seeds[0][1]
        self.regulator = REGULATOR
        self.source_system = source_system
        self._crumbs: Dict[str, str] = {}
        self.timeout = TIMEOUT
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.session.headers["Accept-Language"] = "en"
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._notes: Dict[str, int] = {}
        self._sent = 0
        self._seen_files: set = set()
        self._seen_pages: set = set()

    # ------------------------------------------------------------------ #
    def _request(self, method: str, url: str, **kw) -> requests.Response:
        """One paced request; one retry if the site asks us to slow down."""
        for attempt in (1, 2):
            wait_turn(url)
            self._sent += 1
            r = self._send(method, url, **kw)
            try:
                check_response(url, r.status_code, r.headers, "", r.text[:3000])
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
                logger.warning("FBR: network error on %s (%s); waiting %ds", url,
                               type(e).__name__, pause)
                time.sleep(pause)
        return self.session.request(method, url, timeout=self.timeout,
                                    allow_redirects=True, **kw)

    def _fetch(self, method: str, url: str, **kw) -> requests.Response:
        """A 503 is waited out three times, then ends the run."""
        r = self._request(method, url, **kw)
        for pause in _503_WAITS:
            if r.status_code != 503:
                break
            self._warnings.append("HTTP 503 on %s; waiting %ds and retrying" % (url, pause))
            logger.warning("FBR: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request(method, url, **kw)
        if r.status_code != 200:
            raise RuntimeError(
                "FBR answered HTTP %d (%s %s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (r.status_code, method, url))
        return r

    def _get_soup(self, url: str) -> Tuple[BeautifulSoup, str]:
        r = self._fetch("GET", url)
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER), r.url

    def _post_json(self, url: str, data: dict, referer: str) -> dict:
        r = self._fetch("POST", url, data=data,
                        headers={"X-Requested-With": "XMLHttpRequest", "Referer": referer})
        try:
            return r.json()
        except ValueError:
            raise RuntimeError("FBR %s answered no JSON for %s: %r" % (url, data, r.text[:200]))

    def _note(self, key: str) -> None:
        self._notes[key] = self._notes.get(key, 0) + 1

    @staticmethod
    def _clean(block: Tag, url: str) -> Tuple[str, str]:
        """(body html, visible text) of the block."""
        for c in block.find_all(string=lambda s: isinstance(s, Comment)):
            c.extract()
        for el in block.find_all(["script", "style", "noscript", "button", "form",
                                  "iframe", "svg", "select"]):
            el.decompose()
        for el in block.find_all(["h1", "h2", "h3", "h4", "h5", "h6"]):
            if not el.get_text(strip=True):
                el.decompose()
        for img in block.find_all("img"):
            if img.find_parent("a") is not None:
                img.replace_with(img.get("alt") or "Download")
            else:
                img.decompose()
        frag = absolutize_html("".join(str(c) for c in block.contents).strip(), url)
        return frag, _visible_text(frag)

    def _main(self, soup: BeautifulSoup, url: str) -> Tag:
        block = soup.select_one(_MAIN_SEL)
        if block is None:
            raise RuntimeError("no content block (%s) on %s -- the page changed "
                               "shape" % (_MAIN_SEL, url))
        return block

    def _path(self, folder: List[str], title: str) -> List[str]:
        return [self.regulator, self.umbrella, self.folder] + folder + [title]

    def _crumb(self, soup: BeautifulSoup, url: str) -> str:
        """The breadcrumb the page shows ("Home > SROs > Customs"); "" when
        it shows none. Never built from the folders."""
        ol = soup.select_one(_CRUMB_SEL)
        items = [_text(li) for li in ol.find_all("li")] if ol is not None else []
        crumb = " > ".join(x for x in items if x)
        if not crumb:
            self._note("pages with no breadcrumb (section_path left empty)")
        self._crumbs[url] = crumb
        return crumb

    def _crumb_of(self, url: str) -> str:
        """The breadcrumb of a page read only through its JSON table: the
        page itself is loaded once for it."""
        if url not in self._crumbs:
            soup, _ = self._get_soup(url)
            self._crumb(soup, url)
        return self._crumbs[url]

    def _file_doc(self, url: str, title: str, folder: List[str], found_on: str,
                  **meta) -> Optional[RegulatoryDocument]:
        if url in self._seen_files:
            self._note("duplicate file links")
            return None
        self._seen_files.add(url)
        title = _clear(title, (folder or [self.folder])[-1])
        ref = meta.pop("reference_no", None)
        date = meta.pop("published_date", None)
        basis = "|".join([url, title, ref or "", date or "", meta.get("detail", "")])
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            reference_no=ref,
            published_date=date,
            year=int(date[:4]) if date else None,
            department=meta.pop("department", None),
            source_page_url=found_on,
            file_type=_ext_type(url),
            doc_path=self._path(folder, title),
            content_hash=content_key(basis),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "record_kind": "document",
                        "hash_basis": "url|title|reference|date|detail",
                        **meta},
        )

    def _page_doc(self, url: str, title: str, frag: str, text: str,
                  folder: List[str], **meta) -> RegulatoryDocument:
        title = _clear(title, (folder or [self.folder])[-1])
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.folder,
            title=title,
            document_url=url,
            source_page_url=meta.pop("source_page_url", url),
            file_type="HTML",
            doc_path=self._path(folder, title),
            document_html=frag,
            content_hash=content_key(text),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "content_text": text,
                        "record_kind": "page",
                        "content_hash_basis": "visible-text",
                        **meta},
        )

    # ------------------------------------------------------------------ #
    @staticmethod
    def _link_title(a: Tag, url: str) -> str:
        return _text(a) or _name_from_url(url)

    def _links(self, block: Tag, page_url: str) -> List[Tuple[str, str, str, dict]]:
        """(url, title, group, meta) of every link in the block, in page
        order; group is the heading the link sits under (blank when the
        block has none). A link in a table row takes the row's title cell
        and date cell as well, the way the Active SROs tables are laid out."""
        out, group, last_row = [], "", None
        for el in block.descendants:
            if not isinstance(el, Tag):
                continue
            if el.name in ("h1", "h2", "h3") and _text(el):
                group = _heading(_text(el))
                continue
            if el.name != "a" or not el.get("href"):
                continue
            href = _href(el["href"])
            if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue
            url = urljoin(page_url, href)
            row = el.find_parent("tr")
            if row is not None and row.find_parent("td") is not None:
                # a row of the table nested in an Active SRO's "Amending
                # SROs" cell: SRO number | date (the link): kept on the
                # active SRO's row, which the walk reached just before
                if out and last_row is row.find_parent("tr"):
                    cells = row.find_all("td", recursive=False)
                    amend = "%s (%s)" % (_text(cells[0]), _text(el))
                    meta = out[-1][3]
                    meta["detail"] = (meta["detail"] + "; " if meta.get("detail")
                                      else "Amending SROs: ") + amend
                continue
            title, meta = self._link_title(el, url), {}
            if _SRO_NO.match(title):
                meta["reference_no"] = title
            if row is not None:
                cells = row.find_all("td", recursive=False)
                cell = el.find_parent("td")
                if cell is not None and cells and cells.index(cell) == min(
                        cells.index(c) for c in cells if c.find("a", href=True)):
                    for c in cells[cells.index(cell) + 1:]:
                        t = _text(c)
                        if _CELL_DATE.match(t):
                            meta.setdefault("published_date", _cell_date(t))
                        elif len(t) >= 15 and " - " not in title and not c.find("a"):
                            title = "%s - %s" % (title, t)
            out.append((url, title, group, meta))
            last_row = row
        return out

    @staticmethod
    def _prose(block: Tag) -> int:
        """How much of the block's text is neither a link's name nor a
        table cell (the Active SROs tables are 13,000 characters of titles
        and dates; a listing, not prose)."""
        return sum(len(s.strip()) for s in block.find_all(string=True)
                   if s.find_parent(["a", "td", "th"]) is None)

    def _page(self, url: str, folder: List[str], depth: int,
              only_group: Optional[str] = None) -> List[RegulatoryDocument]:
        """One site page: its files as rows under `folder` (and under the
        heading each sits under), its site-page links followed one level
        down, its own text as a row when it has MIN_PROSE of it."""
        if _ORDERS_PAGE.search(url):
            return self._orders(url, folder)
        if _SROS_PAGE.search(url):
            return self._sros(url, folder)
        soup, final = self._get_soup(url)
        crumb = self._crumb(soup, url)
        block = self._main(soup, final)
        frames = [urljoin(final, (f.get("src") or "").strip()) for f in block.find_all("iframe")]
        docs: List[RegulatoryDocument] = []
        links = self._links(block, final)
        frag, text = self._clean(block, final)
        prose = self._prose(block)
        title = _text(soup.find("h1")) or folder[-1] if folder else self.folder
        if prose >= MIN_PROSE:
            docs.append(self._page_doc(final, title, frag, text, folder, crumb=crumb,
                                       files=[u for u, _, _, _ in links if _is_file(u)]))
        for src in frames:
            m = _SHEET_SRC.match(src)
            if m:
                ptitle = _clear(title, (folder or [self.folder])[-1])
                docs.extend(self._sheet(m.group(1), src, folder + [ptitle], final, crumb))
            else:
                self._note("embedded frames not read")
                self._warnings.append("embedded frame on %s not read: %s" % (final, src))
        for lurl, ltitle, group, meta in links:
            if only_group and group != only_group:
                continue
            sub = folder + ([group] if group and _key(group) != _key((folder or [self.folder])[-1]) else [])
            if _is_file(lurl):
                doc = self._file_doc(lurl, ltitle, sub, final, crumb=crumb, **meta)
                if doc is not None:
                    docs.append(doc)
            elif _host(lurl) not in HOSTS:
                self._note("off-site links (not stored)")
            elif any(x.search(lurl) for x in self.skip):
                self._note("pages left out by the config")
            elif depth >= MAX_DEPTH:
                self._note("page links below depth %d (not followed)" % MAX_DEPTH)
            elif lurl in self._seen_pages:
                self._note("duplicate page links")
            else:
                self._seen_pages.add(lurl)
                n = len(docs)
                docs.extend(self._page(lurl, sub + [ltitle], depth + 1))
                if len(docs) == n:
                    self._note("pages with no files and no text")
                    self._warnings.append("no files and no text on %s (%s)" % (lurl, ltitle))
        return docs

    @staticmethod
    def _js_str(s: str) -> str:
        s = re.sub(r"\\x([0-9a-fA-F]{2})", lambda m: chr(int(m.group(1), 16)), s)
        return re.sub(r"\\(.)", r"\1", s)

    @staticmethod
    def _unwrap(href: str) -> str:
        """Google wraps a sheet's links in www.google.com/url?q=<target>&..
        with a per-load token; the target alone keeps the hash steady."""
        parts = urlsplit(href)
        if parts.netloc.lower().endswith("google.com") and parts.path == "/url":
            return (parse_qs(parts.query).get("q") or [href])[0]
        return href

    def _sheet(self, base: str, src: str, folder: List[str], page_url: str,
               crumb: str) -> List[RegulatoryDocument]:
        """A published Google Sheet embedded in a page: every tab a
        subfolder under the page, holding one row, the tab's table."""
        r = self._fetch("GET", src)
        r.encoding = "utf-8"
        tabs = [(_WS.sub(" ", self._js_str(n)).strip(), gid)
                for n, gid in _SHEET_TAB.findall(r.text)]
        if not tabs:
            raise RuntimeError("the Google Sheet on %s lists no tabs (%s) -- its page "
                               "changed shape" % (page_url, src))
        docs = []
        for name, gid in tabs:
            url = "%s/pubhtml/sheet?headers=false&gid=%s" % (base, gid)
            r = self._fetch("GET", url)
            r.encoding = "utf-8"
            frag, text, lines = self._sheet_table(BeautifulSoup(r.text, PARSER))
            if not lines:
                self._note("Google Sheet tabs with no table")
                self._warnings.append("tab %r of the Google Sheet on %s shows no table" % (name, page_url))
                continue
            self._note("Google Sheet tabs read")
            docs.append(self._page_doc(
                url, name, frag, text, folder + [name], crumb=crumb,
                source_page_url=page_url, record_kind="sheet tab",
                content_hash_basis="visible-text (the tab's table as shown)",
                found_in="Google Sheet embedded in the page", sheet=src, sheet_rows=lines))
        return docs

    def _sheet_table(self, soup: BeautifulSoup) -> Tuple[str, str, int]:
        """(html, text, rows) of a tab: its non-empty rows, trailing empty
        columns dropped; th cells are Google's row numbers and are left out.
        Google splits a long tab into tables of 200 rows; all are read. A
        merged cell (the tab's title row) keeps its colspan in the html, as
        the sheet shows it; the text, and so the hash, is the cells alone."""
        tables = [x for x in soup.find_all("table") if x.find_parent("table") is None]
        grid = []
        for tr in (tr for x in tables for tr in x.find_all("tr")):
            row = []
            spans = []
            for td in tr.find_all("td"):
                a = td.find("a", href=True)
                row.append((_text(td), self._unwrap(a["href"]) if a else ""))
                spans.append(int(td.get("colspan") or 1) if str(td.get("colspan") or "1").isdigit() else 1)
            if any(c for c, _ in row):
                grid.append((row, spans))
        if not grid:
            return "", "", 0
        width = max(max(i for i, (c, _) in enumerate(r) if c) + 1 for r, _ in grid)
        html_rows, lines = [], []
        for row, spans in grid:
            spans = spans + [1] * width
            row = (row + [("", "")] * width)[:width]
            cells, covered = [], 0
            for i, (c, h) in enumerate(row):
                if covered:              # under a merged cell to its left
                    covered -= 1
                    if not c:
                        continue
                v = _html.escape(c)
                if h:
                    v = '<a href="%s">%s</a>' % (_html.escape(h, quote=True), v)
                span = min(spans[i], width - i)
                cells.append('<td colspan="%d">%s</td>' % (span, v) if span > 1 else "<td>%s</td>" % v)
                covered = span - 1
            html_rows.append("<tr>%s</tr>" % "".join(cells))
            lines.append(" | ".join(c for c, _ in row).rstrip(" |"))
        return "<table>%s</table>" % "".join(html_rows), "\n".join(lines), len(grid)

    def _orders(self, url: str, folder: List[str]) -> List[RegulatoryDocument]:
        """An /Orders/<slug>/<id> page: its DataTable, from the JSON endpoint
        the page's own script calls (CategoryID = the id, Parent = true,
        which is every year's rows)."""
        cat = _ORDERS_PAGE.search(url).group(1)
        crumb = self._crumb_of(url)
        rows = self._post_json(_ORDERS_API, {"CategoryID": cat, "Parent": "true"}, url).get("data") or []
        docs = []
        for r in rows:
            furl = _href(r.get("UploadedFile1"))
            if not furl:
                self._note("order rows without a file")
                continue
            number = _WS.sub(" ", (r.get("DocumentNumber") or "")).replace("|", "/").strip()
            title = _WS.sub(" ", (r.get("DocumentTitle") or "")).replace("|", "/").strip() or number or _name_from_url(furl)
            if number and number.lower() not in title.lower():
                title = "%s - %s" % (number, title)
            doc = self._file_doc(furl, title, folder, url, reference_no=number or None,
                                 published_date=_json_date(r.get("CreationDate")), crumb=crumb,
                                 updated=_json_date(r.get("UD")), record_id=r.get("DocumentID"))
            if doc is not None:
                docs.append(doc)
        self._note("order rows read: %d" % len(rows))
        return docs

    def _sros(self, url: str, folder: List[str]) -> List[RegulatoryDocument]:
        """A /ShowSROs?Department=<d> page: its server-side DataTable, from
        the JSON endpoint the page's script calls, SRO_PAGE rows at a time."""
        department = (parse_qs(urlsplit(url).query).get("Department") or [""])[0].strip()
        crumb = self._crumb_of(url)
        rows, start, total = [], 0, None
        while total is None or start < total:
            data = {"draw": "1", "start": str(start), "length": str(SRO_PAGE),
                    "columns[0][data]": "SRONumber", "columns[0][name]": "SRONumber",
                    "columns[0][searchable]": "true", "columns[0][orderable]": "true",
                    "columns[0][search][value]": "", "columns[0][search][regex]": "false",
                    "order[0][column]": "0", "order[0][dir]": "asc",
                    "search[value]": "", "search[regex]": "false", "department": department}
            j = self._post_json(_SROS_API, data, url)
            page = j.get("data") or []
            total = int(j.get("recordsTotal") or 0)
            if not page:
                break
            rows += page
            start += len(page)
        docs = []
        for r in rows:
            furl = _href(r.get("UploadedFile1"))
            if not furl:
                self._note("SRO rows without a file")
                continue
            number = _WS.sub(" ", (r.get("SRONumber") or "")).replace("|", "/").strip()
            title = _WS.sub(" ", (r.get("Title") or "")).replace("|", "/").strip()
            title = ("SRO %s - %s" % (number, title)).strip(" -") if number else title or _name_from_url(furl)
            detail = _WS.sub(" ", _TAG.sub(" ", r.get("Detail") or "")).strip(" .")
            doc = self._file_doc(furl, title, folder, url, reference_no=number or None,
                                 published_date=_json_date(r.get("CreationDate")),
                                 department=department, record_id=r.get("SROID"), crumb=crumb,
                                 **({"detail": detail} if detail else {}))
            if doc is not None:
                docs.append(doc)
        self._note("SRO rows read: %d" % len(rows))
        return docs

    def _menu_check(self) -> None:
        """The home page's menu the config names ("Legal Resources", seven
        items on 2026-12-21): an item no source reads and none left out by
        name is a warning, so a section the site adds is not missed."""
        label = (self.menu.get("label") or "").strip().lower()
        if not label:
            return
        soup, final = self._get_soup(BASE + "/")
        head = soup.find(lambda t: t.name in ("h5", "h6")
                         and label in t.get_text(" ", strip=True).lower())
        menu = head.find_next_sibling("ul") if head is not None else None
        if menu is None:
            self._warnings.append("%s menu not found on the home page -- the page "
                                  "changed shape" % self.menu["label"])
            return
        norm = lambda u: urljoin(final, u).rstrip("/").lower()
        read = {norm(u) for u in self.menu.get("read", [])}
        left = {norm(u) for u in self.menu.get("left_out", [])}
        seen = set()
        for a in menu.find_all("a", href=True):
            url = norm(_href(a["href"]))
            seen.add(url)
            if url in read:
                continue
            if url in left:
                self._note("menu items left out by the config")
                continue
            self._warnings.append("%s menu lists %r (%s), which no source reads"
                                  % (self.menu["label"], _text(a), url))
        for u in left - seen:
            self._warnings.append("config leaves out %s, which the menu no longer lists" % u)

    # ------------------------------------------------------------------ #
    @staticmethod
    def _norm(name: str) -> str:
        """'Sales Tax General Orders' -> 'sales tax general order'."""
        words = re.findall(r"[a-z0-9]+", name.lower())
        return " ".join(w[:-1] if len(w) > 3 and w.endswith("s") else w for w in words)

    def _updates_state(self) -> Tuple[str, dict]:
        path = self.updates.get("state_file") or os.path.join(
            "output", "cache", "fbr", "updates_%s.json" % self.updates["type"].lower())
        try:
            with open(path, encoding="utf-8") as f:
                return path, json.load(f)
        except (OSError, ValueError):
            return path, {}

    def _updates_box(self) -> List[Tuple[str, str, str]]:
        """(record id, title, link) of the Updates box items of this
        source's type, in the box's order."""
        soup, final = self._get_soup(BASE + "/")
        head = soup.find(lambda t: t.name in ("h5", "h6")
                         and t.get_text(" ", strip=True).lower() == "updates")
        box = head.find_next_sibling("ul") if head is not None else None
        if box is None:
            self._warnings.append("Updates box not found on the home page -- the page "
                                  "changed shape")
            return []
        out = []
        for a in box.find_all("a", href=True):
            q = parse_qs(urlsplit(a["href"]).query)
            rid, kind = (q.get("id") or [""])[0], (q.get("Type") or [""])[0]
            title = _text(a)
            if rid and title and kind.lower() == self.updates["type"].lower():
                out.append((rid, title, urljoin(final, _href(a["href"]))))
        return out

    def _updates_rows(self, docs: List[RegulatoryDocument]) -> List[RegulatoryDocument]:
        """Rows for the Updates items (now or remembered) that no listing of
        this source holds; see the module docstring."""
        held = {str(d.extra_meta.get("record_id")) for d in docs
                if d.extra_meta.get("record_id") is not None}
        path, state = self._updates_state()
        box = self._updates_box()
        self._note("Updates box items of this type: %d" % len(box))
        for rid, title, link in box:
            if rid not in state:
                state[rid] = {"title": title, "link": link,
                              "first_seen": datetime.now(timezone.utc).date().isoformat()}
        folders: Dict[str, List[str]] = {}
        for d in docs:
            sub = d.doc_path[3:-1]
            if sub and (d.extra_meta or {}).get("record_kind") == "document":
                folders.setdefault(self._norm(sub[-1]), sub)
        out = []
        for rid, item in sorted(state.items(), key=lambda kv: kv[0]):
            if rid in held:
                item["held_by_listing"] = True
                continue
            item["held_by_listing"] = False
            title = item["title"]
            t = self._norm(title)
            match = max((k for k in folders if k and k in t), key=len, default=None)
            folder = folders[match] if match else ["Updates"]
            url = item.get("file") or ""
            if not url:
                try:
                    r = self._request("HEAD", item["link"])
                    if r.status_code == 200 and _host(r.url) == FILE_HOST:
                        url = item["file"] = _href(r.url)
                except requests.RequestException:
                    pass
            url = url or item["link"]
            self._warnings.append("Updates lists %r (id %s), which no listing holds; "
                                  "stored from the Updates box" % (title, rid))
            doc = self._file_doc(url, title, folder, BASE + "/", crumb="",
                                 record_id=rid, found_in="home page Updates box")
            if doc is not None:
                out.append(doc)
        self._note("rows from the Updates box: %d" % len(out))
        try:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=1, ensure_ascii=False)
        except OSError as e:
            self._warnings.append("could not save %s (%s)" % (path, e))
        return out

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent = [], {}, 0
        self._seen_files, self._seen_pages, self._crumbs = set(), set(), {}
        docs: List[RegulatoryDocument] = []
        self._menu_check()
        for sub, url in self.seeds:
            self._seen_pages.add(url)
            docs += self._page(url, [sub] if sub else [], 0 if sub is None else 1,
                               only_group=self.group)
        if self.updates.get("type"):
            docs += self._updates_rows(docs)
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        if len(docs) < self.min_rows:
            raise RuntimeError(
                "FBR %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (self.folder, len(docs), self.min_rows))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("FederalBoardOfRevenueCrawler[%s] -> %d document(s), %d request(s), "
                    "%.0fs %s", self.folder, len(docs), self._sent, time.time() - t0,
                    self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
