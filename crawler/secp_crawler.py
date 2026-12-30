"""Securities and Exchange Commission of Pakistan (SECP) -- www.secp.gov.pk.

Onboarded 2026-12-20/21 on branch feature/pakistan-regulators, replacing the
earlier module of the same name (Playwright plus a paid reCAPTCHA solver,
aimed at a wall the site no longer uses). Sections named by the user on
2026-12-20: Laws with Acts, Ordinances, Rules, Regulations, Notifications,
Directives, Guidelines, Circulars; Enforcement > Orders Issued Under added on
2026-12-21 ("in"). See docs/secp_onboarding_2026-12-20.md.

Shape, as the site shows it (the manual library files SECP > Laws > the
eight headings the same way):

  SECP
    |- Laws
    |    |- Acts            34 rows   /laws/acts/
    |    |- Ordinances       4 rows   /laws/ordinances/
    |    |- Rules           78 rows   /laws/rules/
    |    |- Regulations    257 rows   /laws/regulations/
    |    |- Notifications 1161 rows   /laws/notifications/
    |    |- Directives      51 rows   /laws/directives/
    |    |- Guidelines      52 rows   /laws/guidelines/
    |    |- Circulars      124 rows   /laws/circulars/
    |- Enforcement
         |- Orders Issued Under       /enforcement/orders/, whose side menu
              |- <law>  7219 rows     lists one page per law (21 on
                                      2026-12-21; Companies Act 2017 3,931,
                                      Companies Ordinance 1984 1,646, ...);
                                      every child is followed, so a new law
                                      needs no config change.

Every listing is one WordPress Download Manager table (Date | Title |
Download); a row is the file. Nothing links to a sub-page. Counts measured
2026-12-20 (session 4): 1,761 Laws rows, 1,714 distinct files (47 sit in two
sections, mostly SROs in Rules and Notifications). Drafts for discussion and
Others are in the Laws menu and left out by the user; the menu check warns
about anything else that appears there.

Access, measured 2026-12-16 to 2026-12-21:
  * Cloudflare fronts the site. Plain requests, headless Chromium, a fetch()
    from inside a cleared page, Playwright's request context and plain
    requests carrying the profile's cf_clearance cookie all get the
    challenge page. A headed persistent Chrome (the DFPI recipe) passes a
    fresh JavaScript challenge on every navigation in 3 to 5 s. So every
    page is a full navigation in a visible window, and nothing else.
  * The origin answers an uncached request in about 145 s whatever the
    page ("it opens late", the user, 2026-12-20). A quick answer is a
    Cloudflare cache hit. The interstitial reads "Verification successful.
    Waiting for www.secp.gov.pk to respond" meanwhile, so a page is waited
    out for up to PAGE_WAIT seconds and asked a second time at most;
    retrying sooner only queues more slow requests at the origin
    (sessions 2 and 3, 2026-12-20).
  * The table is a client-side DataTable that trims the DOM to 20 rows;
    choosing "All" in its length menu restores every row at no request.
  * Files are NOT fetched: 1,714 navigations at 145 s is 69 hours. A file
    row's hash is its URL, title and date, so a new, removed, renamed or
    re-dated document is seen and an edit inside a PDF is not (hash_basis
    says so). The pipeline's own download stage gets the challenge page
    for each file and records a failed extraction; the row keeps this hash.
  * The download link carries a `refresh` token that changes on every page
    load; it is dropped, so document_url is /document/<slug>/?wpdmdl=<id>.
  * Some titles hold a mis-encoded character (U+FFFD in the page); it is
    replaced by a dash between words or a quote against a word, counted.

Cost per run: the Laws landing + 8 Laws pages + the orders landing + its 21
children, 31 navigations at about 145 s each (measured 2026-12-21: every one
answered on the first attempt), roughly 75 minutes, in a visible Chrome;
8,980 rows.

Rebuilt to the common rules (user, 2026-12-23):

  * Two sources, one per landing page named in config/sources/secp.yml
    (`seed_url`): Laws and Orders Issued Under. Each Laws side-menu item is
    a folder found at run time; `left_out` (sbp-style) holds what the user
    left out, `sections` what the config knows: a menu item in neither is
    read and warned about, a known one missing from the menu is warned
    about. Rows keep their section in `category`; source_system is the
    landing page's.
  * section_path is the page's breadcrumb banner, or empty; never built.
  * Titles are the site's. Same-name rows in one folder take the date when
    it tells them apart, else the site's download number ("ID 44848").
"""
from __future__ import annotations

import logging
import os
import re
import time
from contextlib import contextmanager
from datetime import datetime
from typing import Dict, Iterator, List, Optional, Tuple
from urllib.parse import parse_qs, unquote, urlencode, urlsplit, urlunsplit

from bs4 import BeautifulSoup, Tag

from crawler.fingerprint import stamp_content_hashes
from generic_crawler.crawler import content_key
from models.models import RegulatoryDocument
from utils.pacer import wait_turn

logger = logging.getLogger(__name__)

PARSER = "lxml"
_WS = re.compile(r"\s+")

REGULATOR = "Securities and Exchange Commission of Pakistan (SECP)"
BASE = "https://www.secp.gov.pk"
#: listing -> the default source name. The pages are named in secp.yml.
LISTINGS: Dict[str, str] = {"laws": "Laws", "orders": "Orders Issued Under"}
#: Fewer rows than this is a broken page, not a quiet regulator: about four
#: fifths of the counts measured 2026-12-20/21 (Laws 1,761; orders 7,219).
MIN_ROWS = {"laws": 1400, "orders": 5800}
#: Seconds a page may sit on the interstitial before it is asked again.
PAGE_WAIT = 300
#: Attempts per page; the second is for a lost navigation, not for speed.
PAGE_ATTEMPTS = 2
#: Seconds between pages, on top of the pacer.
PAGE_DELAY = 6
#: Seconds to wait for the table script (the length menu) after the page.
TABLE_WAIT_MS = 15000

_CHALLENGE = "just a moment"
_STEALTH = """
Object.defineProperty(navigator, 'webdriver', {get: () => undefined});
Object.defineProperty(navigator, 'plugins',
  {get: () => [1,2,3,4,5].map(i => ({name: 'Plugin ' + i}))});
Object.defineProperty(navigator, 'languages', {get: () => ['en-US','en']});
window.chrome = window.chrome || {runtime: {}};
"""
_ROW_SEL = "table.table-downloads tr.download-row-table"
_LENGTH_SEL = "select[name$='_length']"
_BANNER_SEL = "article#page-banner"
_SIDE_ITEM_SEL = "li.page_item"
_ORDERS_PREFIX = re.compile(r"^orders\s+issued\s+under\s+", re.I)


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _disambiguate(docs: List[RegulatoryDocument]) -> int:
    """Two rows with one doc_path and different URLs take the date, or when
    the dates do not tell them apart the site's download number ("ID
    44848", the wpdmdl the link carries; the file's slug only if it has
    none), into the leaf and the title. Returns how many rows were renamed.
    MEASURED 2026-12-23 on secp.xlsx: 146 groups, 57 with one date; 6 of
    them share the slug too, so the slug does not tell them apart."""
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
            did = _download_id(d.document_url)
            tag = d.published_date if by_date else ("ID %s" % did if did else _slug(d.document_url))
            d.doc_path = d.doc_path[:-1] + ["%s (%s)" % (d.doc_path[-1], tag)]
            d.title = "%s (%s)" % (d.title, tag)
            n += 1
    return n


def _slug(url: str) -> str:
    return unquote(urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1])


def _canon(url: str) -> str:
    """The download link without its per-load `refresh` token."""
    parts = urlsplit(url.replace("&amp;", "&").strip())
    q = [(k, v[0]) for k, v in parse_qs(parts.query).items() if k != "refresh" and v]
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(q), ""))


def _download_id(url: str) -> Optional[str]:
    v = parse_qs(urlsplit(url).query).get("wpdmdl")
    return v[0] if v else None


def _iso_date(dmy: str) -> Optional[str]:
    """'07/04/1974' -> '1974-04-07'."""
    try:
        return datetime.strptime(dmy.strip(), "%d/%m/%Y").date().isoformat()
    except ValueError:
        return None


def _fix_title(title: str) -> Tuple[str, bool]:
    """The site's own text holds Windows-1252 punctuation in a UTF-8 page;
    the browser shows U+FFFD. A dash between words, a quote against one."""
    if "\ufffd" not in title:
        return title, False
    t = re.sub(r"\s\ufffd\s", " - ", title).replace("\ufffd", "'")
    return t, True


class SecuritiesExchangeCommissionPakistanCrawler:
    """One SECP listing; see the module docstring."""

    def __init__(self, listing: str,
                 #: The landing page, from secp.yml.
                 seed_url: str = "",
                 source_system: Optional[str] = None,
                 #: The site's folders above the rows (secp.yml).
                 parents: Optional[List[str]] = None,
                 #: Laws: the menu pages the config knows, and those left out.
                 sections: Optional[List[str]] = None,
                 left_out: Optional[List[str]] = None,
                 min_rows: Optional[int] = None,
                 #: Kept between runs beside the user's other caches; the
                 #: challenge is passed on every navigation anyway, the
                 #: profile only spares Chrome its first-run work.
                 profile_dir: Optional[str] = None,
                 #: Not a convenience switch: headless is refused by the
                 #: challenge (measured 2026-12-16 and 2026-12-20).
                 headless: bool = False,
                 channel: Optional[str] = "chrome"):
        if listing not in LISTINGS:
            raise ValueError("listing must be one of %s" % sorted(LISTINGS))
        if not seed_url:
            raise ValueError("seed_url is required (config/sources/secp.yml)")
        self.listing = listing
        self.seed_url = seed_url
        self.folder = list(parents or [])
        self.regulator = REGULATOR
        self.source_system = source_system or LISTINGS[listing]
        self.sections = {u.rstrip("/") for u in (sections or [])}
        self.left_out = {u.rstrip("/") for u in (left_out or [])}
        self.min_rows = min_rows
        self.profile_dir = profile_dir or os.path.join(
            os.path.expanduser("~"), ".cache", "secp_profile")
        self.headless = headless
        self.channel = channel
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._notes: Dict[str, int] = {}
        self._sent = 0
        self._seen: set = set()
        self.cur = self.folder[-1] if self.folder else self.source_system

    # ------------------------------------------------------------------ #
    #  the browser the wall lets through                                  #
    # ------------------------------------------------------------------ #
    @contextmanager
    def _pages(self) -> Iterator:
        """A headed persistent Chrome with the automation marks removed
        (the DFPI recipe, 2026-10); yields one page, closes the window."""
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            ctx = p.chromium.launch_persistent_context(
                self.profile_dir,
                headless=self.headless,
                channel=self.channel,
                args=["--disable-blink-features=AutomationControlled",
                      "--no-first-run", "--no-default-browser-check",
                      "--window-size=1280,900"],
                ignore_default_args=["--enable-automation"],
                locale="en-US",
                timezone_id="Asia/Karachi",
                viewport={"width": 1280, "height": 900},
            )
            ctx.add_init_script(_STEALTH)
            try:
                yield ctx.pages[0] if ctx.pages else ctx.new_page()
            finally:
                ctx.close()

    def _open(self, page, url: str) -> Optional[Tuple[str, str]]:
        """(html with every table row, final url), or None when the page
        never came back. One navigation is one request to the origin."""
        for attempt in range(1, PAGE_ATTEMPTS + 1):
            wait_turn(url)
            time.sleep(PAGE_DELAY)
            self._sent += 1
            try:
                page.goto(url, wait_until="domcontentloaded", timeout=120000)
            except Exception as e:
                self._warnings.append("could not open %s (attempt %d): %s"
                                      % (url, attempt, str(e)[:120]))
                continue
            for _ in range(PAGE_WAIT):
                page.wait_for_timeout(1000)
                try:
                    title = page.title() or ""
                except Exception:
                    continue
                if _CHALLENGE not in title.lower():
                    self._expand(page)
                    return page.content(), page.url or url
            self._warnings.append("still on the interstitial after %ds: %s (attempt %d)"
                                  % (PAGE_WAIT, url, attempt))
            logger.warning("SECP: still on the interstitial after %ds: %s (attempt %d)",
                           PAGE_WAIT, url, attempt)
        return None

    @staticmethod
    def _expand(page) -> None:
        """Every row into the DOM: "All" in the table's length menu."""
        try:
            page.wait_for_selector(_LENGTH_SEL, timeout=TABLE_WAIT_MS)
            page.locator(_LENGTH_SEL).first.select_option("-1")
            page.wait_for_timeout(1500)
        except Exception:
            pass        # no table script on this page: the DOM is complete

    def _get(self, page, url: str) -> Optional[Tuple[BeautifulSoup, str]]:
        got = self._open(page, url)
        if got is None:
            return None
        return BeautifulSoup(got[0], PARSER), got[1]

    def _note(self, key: str, n: int = 1) -> None:
        self._notes[key] = self._notes.get(key, 0) + n

    # ------------------------------------------------------------------ #
    #  rows                                                               #
    # ------------------------------------------------------------------ #
    def _crumb(self, soup: BeautifulSoup, folder: List[str]) -> str:
        """The site's own breadcrumb (Home > Laws > Acts), read, never
        built: empty when the banner is missing."""
        banner = soup.select_one(_BANNER_SEL)
        parts = [_WS.sub(" ", s).strip() for s in banner.stripped_strings] if banner else []
        parts = [p for p in parts if p]
        if not parts:
            self._note("pages without a breadcrumb banner (section path left empty)")
        return " > ".join(parts)

    def _file_doc(self, url: str, title: str, date: Optional[str], folder: List[str],
                  found_on: str, crumb: str) -> RegulatoryDocument:
        basis = "|".join([url, title, date or ""])
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.cur,
            title=title,
            document_url=url,
            published_date=date,
            year=int(date[:4]) if date else None,
            source_page_url=found_on,
            file_type="PDF",
            doc_path=[self.regulator] + folder + [title],
            content_hash=content_key(basis),
            extra_meta={"section_path": crumb,
                        "record_kind": "document",
                        "hash_basis": "url|title|date",
                        **({"download_id": _download_id(url)} if _download_id(url) else {})},
        )

    def _table_rows(self, soup: BeautifulSoup, folder: List[str], page_url: str
                    ) -> List[RegulatoryDocument]:
        crumb = self._crumb(soup, folder)
        out: List[RegulatoryDocument] = []
        for tr in soup.select(_ROW_SEL):
            tds = tr.find_all("td")
            a = tr.find("a", href=True)
            if len(tds) < 2 or a is None:
                self._note("table rows without a link")
                continue
            url = _canon(a["href"])
            date = _iso_date(_text(tds[0]))
            if date is None:
                self._note("rows whose date did not parse")
            title, fixed = _fix_title(_text(tds[1]))
            if fixed:
                self._note("titles with a mis-encoded character repaired")
            if not title:
                title = _WS.sub(" ", re.sub(r"[-_]+", " ", _slug(url))).strip()
                self._note("rows titled from the file slug")
            key = (url, " | ".join(folder), title)
            if key in self._seen:
                self._note("duplicate rows")
                continue
            self._seen.add(key)
            out.append(self._file_doc(url, title, date, folder, page_url, crumb))
        return out

    # ------------------------------------------------------------------ #
    #  listings                                                           #
    # ------------------------------------------------------------------ #
    def _menu(self, soup: BeautifulSoup) -> List[Tuple[str, str]]:
        """(name, url) of every Laws side-menu item, in the site's order,
        less those left out (secp.yml). One the config does not know is
        read and warned about; a known one the menu no longer lists, and a
        left_out entry that matches nothing, are warned about."""
        base = self.seed_url.rstrip("/")
        out: List[Tuple[str, str]] = []
        seen = set()
        for li in soup.select(_SIDE_ITEM_SEL):
            a = li.find("a", href=True)
            if not a:
                continue
            href = a["href"].split("#")[0].rstrip("/")
            if not href.startswith(base + "/") or href in seen:
                continue
            seen.add(href)
            if href in self.left_out:
                self._note("Laws menu items left out by the config")
                continue
            if href not in self.sections:
                self._warnings.append("Laws menu lists %r (%s), which the config does not "
                                      "know; read -- add it to sections or left_out in "
                                      "secp.yml" % (_text(a), href))
            out.append((_text(a) or _slug(href), href + "/"))
        if not seen:
            raise RuntimeError("SECP laws: no side menu on %s -- the page changed shape"
                               % self.seed_url)
        for u in sorted(self.sections - seen):
            self._warnings.append("config names Laws section %s, which the menu no longer "
                                  "lists" % u)
        for u in sorted(self.left_out - seen):
            self._warnings.append("left_out entry %s matched nothing in the menu" % u)
        return out

    def _laws(self, page) -> List[RegulatoryDocument]:
        got = self._get(page, self.seed_url)
        if got is None:
            raise RuntimeError("SECP laws: the landing page never came back -- refusing "
                               "to report an empty source")
        soup, _ = got
        docs: List[RegulatoryDocument] = []
        for name, url in self._menu(soup):
            got = self._get(page, url)
            if got is None:
                raise RuntimeError("SECP laws: %s never came back -- refusing to report "
                                   "a partial source" % url)
            s, u = got
            self.cur = name
            rows = self._table_rows(s, self.folder + [name], u)
            if not rows:
                self._warnings.append("Laws section %r has no rows" % name)
            self._notes["rows in %s" % name] = len(rows)
            docs.extend(rows)
        return docs

    def _order_pages(self, soup: BeautifulSoup) -> List[Tuple[str, str]]:
        """(law, url) for every child of "Orders Issued Under" in the side
        menu, in the site's order: the nested list of the menu item that
        has children under /enforcement/orders/."""
        out: List[Tuple[str, str]] = []
        for li in soup.select("li.page_item.page_item_has_children"):
            ul = li.find("ul")
            if ul is None:
                continue
            for child in ul.select("li.page_item > a[href]"):
                href = child["href"]
                base = self.seed_url.rstrip("/")
                if not href.startswith(base + "/") or href.rstrip("/") == base:
                    continue
                if href in [u for _, u in out]:
                    continue
                law = _ORDERS_PREFIX.sub("", _text(child)).strip() or _slug(href)
                out.append((law, href))
            if out:
                break
        return out

    def _orders(self, page) -> List[RegulatoryDocument]:
        """The landing /enforcement/orders/ redirects to one of its own
        children (measured 2026-12-21: the Stock Exchanges Act page), so its
        rows are read through that child, not from the landing; a landing
        that one day answers for itself keeps its rows."""
        got = self._get(page, self.seed_url)
        if got is None:
            raise RuntimeError("SECP orders: the landing page never came back -- "
                               "refusing to report an empty source")
        soup, final = got
        pages = self._order_pages(soup)
        if not pages:
            raise RuntimeError("SECP orders: the side menu lists no law pages -- "
                               "the landing page changed shape")
        self._note("law pages", len(pages))
        docs: List[RegulatoryDocument] = []
        self.cur = self.folder[-1] if self.folder else self.source_system
        if final.rstrip("/") not in {u.rstrip("/") for _, u in pages}:
            docs = self._table_rows(soup, self.folder, final)
        else:
            self._note("landing answered by a law page (its rows read there)")
        for law, href in pages:
            got = self._get(page, href)
            if got is None:
                self._note("law pages that never came back")
                continue
            s, u = got
            docs.extend(self._table_rows(s, self.folder + [law], u))
        return docs

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent, self._seen = [], {}, 0, set()
        with self._pages() as page:
            docs = self._orders(page) if self.listing == "orders" else self._laws(page)
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or download number"] = renamed
        floor = self.min_rows or MIN_ROWS.get(self.listing)
        if floor and len(docs) < floor:
            raise RuntimeError(
                "SECP %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (self.listing, len(docs), floor))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "weak_hashes": 0,
                    "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("SecuritiesExchangeCommissionPakistanCrawler[%s] -> %d document(s), "
                    "%d request(s), %.0fs %s", self.listing, len(docs), self._sent,
                    time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
