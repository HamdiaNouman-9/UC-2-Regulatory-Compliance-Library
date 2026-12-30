# -*- coding: utf-8 -*-
"""State Bank of Pakistan (SBP): the six compliance listings of sbp.org.pk.

The site was rebuilt in 2025. The Scrapy spiders under sbp_crawler/ and the
form dynamic_crawler/hints/sbp.circulars.yml belong to the old ASP site, whose
listing pages now answer 404 or redirect here. This file is the onboarding over
the live site (branch feature/pakistan-regulators, 2026-12-16). Measured from
one cached copy of each page before it was written; every number below is from
those copies.

One class, one listing per instance, chosen by `listing`:

  * "laws", "regulations", "guidelines" -- /laws-regulations. One page, 77
    <tr class="law-row"> rows with data-type, data-title, data-date; the five
    "Filter By Type" boxes only hide rows. 19 laws (all files; 2 link out to
    pakistancode.gov.pk), 24 regulations (23 files, the Foreign Exchange
    Manual page), 34 guidelines (26 files, 8 nested pages). Gazette
    Notifications and Licensing Guidelines are filter values with no rows.
    A file is one row. A nested /laws-regulations/<slug> page is one HTML row
    with its own files in a subfolder named after it (the FE Manual's 29
    chapters are not 29 regulations beside the Prudential Regulations). Eight
    guideline rows point at /circulars/... pages: those are circulars and are
    stored once, by the "circulars" listing (user, 2026-12-16); this listing
    counts them in its run summary and does not store them.
  * "circulars" -- /circulars, 30 <div class="publication-box-new"> per page,
    pager /circulars//P{offset} step 30, last offset 4530 on 2026-12-16
    (about 4,560 entries, 1990-2026). Each entry is a page: the circular's
    letter as HTML under <section class="section-gap-margin">, with its
    annexures linked. One HTML row per circular; annexures stay inside the
    stored body (live, absolute links) and are listed in extra_meta.
    Reference, date, department and type come from the listing box.
  * "notifications" -- /notification. The page is empty HTML; its script
    reads /assets/dt_collection_75160/notification.json, 107 entries
    (2004-2026) with the notification text as HTML in `notification_content`
    (98 of 107) and a scanned PDF in `pdf_content` (11). One row per entry:
    an HTML row from the content where there is any, else a file row for the
    PDF. No request per entry.
  * "returns" -- /regulatory-returns. The page loads its tables from
    /t_inner/oo-tabs/regulatory-returns/regulatory-returns?i=1: one table per
    department (10 departments, 107 distinct statements; the fragment repeats
    every table once for a second layout). A statement is a reporting
    obligation, not a document: 36 rows have no link at all. So one HTML row
    per department table, links kept live inside it (user: "the subtopic
    page IS the row", onboarding_playbook §0).

doc_path: regulator > folder > title, folder one of Laws, Regulations,
Guidelines, Circulars, Notifications, Regulatory Returns -- flat (user,
2026-12-16); the one subfolder is a nested laws page's own files.

Hashes: an HTML row hashes its visible text. A file row hashes
url|title|Last-Modified|length from a one-byte ranged GET: the Cloudflare
front answers HEAD on files with 403 but a `Range: bytes=0-0` GET with 206,
Last-Modified and the full length in Content-Range (measured 2026-12-16 on
laws_regulations/SBP-Act.pdf). A failed stamp falls back to url|title and
says so in extra_meta["hash_basis"].

The site's firewall refuses a bare User-Agent ("Access Denied" to curl on
robots.txt) and lets a browser string through. All requests go through
utils.pacer; a block or a repeated throttle stops the run.

Helpers copied from crawler/cbk_ke_crawler.py, not imported.

Rebuilt to the common rules (user, 2026-12-23):

  * Pages are named in config/sources/sbp.yml (`seed_url`, the
    notifications' `data_url`), never here. The Regulatory Returns table's
    address is read from its page.
  * section_path is the breadcrumb the page shows (`section.bread-crumb`):
    "Home > Laws & Regulations", "Home > Circulars > BPRD Circular Letter
    No. 25", "Home > Our Operations > Financial Stability". A row found on a
    listing takes the listing page's; a page with none leaves it empty.
    The tree's folders (`parents`, the site's header menu) are the config's.
  * Titles are the site's. "Notification" stays "Notification". A link
    labelled only "Click Here" / "Explore More" takes the title of what it
    opens: a circular page its breadcrumb's last item, a file its own name.
  * Circulars are filed by department, the value the listing prints on
    each entry (span.dept, the site's "Filter By Department"); a circular
    with none stays in Circulars. The tree entry is "reference - title".
  * New content is read where it appears: every Our Operations area of the
    header menu unless `left_out` (a new one is read and warned about); a
    laws-page type no listing claims (Gazette Notifications, if it gets
    rows) becomes its own folder; a new LAWS & REGULATIONS menu page is read
    like a nested laws page. `left_out` (Our Operations) takes a page URL,
    a page#site-id, or "page URL | section heading" for sections the site
    gives no id.
"""
from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlsplit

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

REGULATOR = "State Bank of Pakistan (SBP)"
BASE = "https://www.sbp.org.pk"
HOSTS = {"www.sbp.org.pk", "sbp.org.pk"}
#: Waits between retries of a page that answers 503 (see _get_soup).
#: MEASURED 2026-12-23: 503 waves on every page type, cleared within the
#: 5-minute wait each time; 10 and 15 minutes added so a longer wave is
#: waited out too (about 33 minutes in all).
_503_WAITS = (45, 120, 300, 600, 900)
#: Section ids on an area page that are furniture, not content.
_SECTION_FURNITURE = {"related_links", "related-links", "media-gallery",
                      "media_gallery", "important-links", "important_links",
                      "contact-us", "contact_us", "contact"}
#: The Regulatory Returns page loads its tables from this fragment; its
#: address is read from the page (MEASURED 2026-12-23: .../t_inner/oo-tabs/
#: regulatory-returns/regulatory-returns?i=1).
_RETURNS_TAB = re.compile(r"""https?://[^"'\s]*/t_inner/[^"'\s]+""")
#: The page's breadcrumb (MEASURED 2026-12-23 on every page type).
_CRUMB_SEL = "section.bread-crumb li"
#: A link label that names nothing: the row takes the title of what it
#: opens (user, 2026-12-23). "Notification" is a real title on the site
#: and is not in this list.
_CLICK = re.compile(r"^(click\s*here|here|explore\s*more|read\s*more|learn\s*more|"
                    r"more|view|open|link|details?)\s*[.:!>-]*$", re.I)

#: listing -> folder. The pages themselves are named in sbp.yml.
LISTINGS: Dict[str, str] = {
    "laws": "Laws", "regulations": "Regulations", "guidelines": "Guidelines",
    "circulars": "Circulars", "notifications": "Notifications",
    "returns": "Regulatory Returns", "operations": "Our Operations",
}
#: data-type on a law-row -> listing.
_LAW_TYPES = {"laws": "laws", "regulations": "regulations",
              "guidelines": "guidelines"}

#: Fewer rows than this is a broken page, not a quiet regulator. Measured
#: 2026-12-16: 19 / 24 / 34 listing rows, 30 boxes a page, 107 entries, 10
#: departments. Circulars is checked per listing page instead (see
#: CIRCULARS_PAGE_MIN), because a test run may stop after a few pages.
MIN_ROWS = {"laws": 15, "regulations": 20, "guidelines": 25,
            "notifications": 90, "returns": 8, "operations": 100}
CIRCULARS_PAGE_SIZE = 30
#: A listing page with fewer boxes than this, before the last page, is a
#: changed page. The last page may hold any number.
CIRCULARS_PAGE_MIN = 25
#: The pager had 152 pages on 2026-12-16. Twice that is a runaway, not growth.
CIRCULARS_MAX_PAGES = 320
#: More files refused (403) than this is not the front's per-file rule.
#: Measured 2026-12-16: one of 110 (CPIS-Forms-I_(1).XLS).
MAX_RESTRICTED = 10
#: Circular pages whose slug holds a dot (f.e-circular-no-13-of-2001,
#: ref-no-ds.itsd-gen-2018-026690) answer 403 "Access Denied" with a firewall
#: Signature ID: the dot reads as a file extension. MEASURED 2026-12-16: the
#: first at request #1131 of full run 1; 51 of them by request ~3,900 of
#: full run 2, which ended on the cap below. The same slug with a trailing
#: slash answers 200 with the circular's content section (probed 23:53), so
#: a refused page is asked for once more that way; document_url stays the
#: listing's URL, extra_meta["fetched_url"] holds the one that answered.
#: Only a page refused both ways keeps its listing row, marked weak; the
#: pacer is not told either way. More of those than this is a changed front.
MAX_REFUSED_PAGES = 50
#: A circular page still answering 503 after every wait keeps its listing
#: row, marked weak (user, 2026-12-23: one busy page must not cost a
#: 3-hour run). More than this many, or this many in a row, is the site
#: down, not busy, and ends the run.
MAX_BUSY_PAGES = 50
MAX_BUSY_IN_A_ROW = 3
#: A progress line every this many circulars listing pages.
PROGRESS_EVERY = 10

_ROW_SEL = "tr.law-row"
_BOX_SEL = "div.publication-box-new"
#: The page's own content block, on a circular and on a nested laws page.
_CONTENT_SEL = "section.section-gap-margin, section.section-gap-padding"
#: Print-only duplicates of the title and date, and the Download PDF control.
_FURNITURE_SEL = (".pdf-banner, .pdf-breadcrumb, .pdf-title, .pdf-date, "
                  "div.text-end.no-print, .related-links-heading")
_FILE_CTYPES = ("pdf", "officedocument", "msword", "ms-excel", "octet-stream",
                "zip", "rar")
_CIRC_REF = re.compile(r"^(.*?Circular(?: Letter)?\s*No\.?\s*\d+\s*of\s*\d{4})", re.I)
_CIRC_LETTER = re.compile(r"circular\s*letter", re.I)
_DATE_WORDS = re.compile(r"([A-Z][a-z]+)\s+(\d{1,2}),?\s+(\d{4})")


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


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


def _row_group(row: Tag, title: str) -> Optional[str]:
    """The group hidden in a law-row's data-search ("<title> Prudential
    Regulations > <title> regulations"): MEASURED 2026-12-17, 14 of the 24
    regulations rows carry "Prudential Regulations", none is shown on the
    page. The user (2026-12-17) wants it as a subfolder."""
    ds = _WS.sub(" ", row.get("data-search") or "").strip()
    t = _WS.sub(" ", title or "").strip()
    rest = ds[len(t):].strip() if t and ds.startswith(t) else ds
    if " > " not in rest:
        return None
    group = rest.split(" > ")[0].strip().replace("|", "/")
    return group or None


def _visible_text(html: str) -> str:
    soup = BeautifulSoup(html, PARSER)
    for bad in soup(["script", "style", "noscript"]):
        bad.decompose()
    return _WS.sub(" ", soup.get_text(" ", strip=True)).strip()


def _name_from_url(url: str) -> str:
    stem = unquote(urlsplit(url).path.rsplit("/", 1)[-1]).rsplit(".", 1)[0]
    return _WS.sub(" ", re.sub(r"[_\-]+", " ", stem)).strip()


def _ext(url: str) -> str:
    path = urlsplit(url).path.lower()
    return "." + path.rsplit(".", 1)[-1] if "." in path.rsplit("/", 1)[-1] else ""


def _is_file(url: str) -> bool:
    return _is_doc(url) or "/assets/document" in url.lower()


def _host(url: str) -> str:
    return urlsplit(url).netloc.lower()


def _iso_date(words: str) -> Optional[str]:
    """'December 03 2026' / 'December 03, 2026' -> '2026-12-03'."""
    m = _DATE_WORDS.search(words or "")
    if not m:
        return None
    try:
        return datetime.strptime("%s %s %s" % m.groups(), "%B %d %Y").date().isoformat()
    except ValueError:
        return None


class StateBankPakistanCrawler:
    """One SBP listing; see the module docstring."""

    def __init__(
        self,
        listing: str,
        #: The listing's page, from sbp.yml.
        seed_url: str = "",
        regulator: str = REGULATOR,
        source_system: Optional[str] = None,
        #: The site's header-menu chain above the listing's folder (sbp.yml).
        parents: Optional[List[str]] = None,
        #: Notifications: the JSON file the page's script reads (sbp.yml).
        data_url: Optional[str] = None,
        #: Laws: menu pages under LAWS & REGULATIONS that other sources read.
        menu_read_elsewhere: Optional[List[str]] = None,
        #: Our Operations: areas read, and what is left out (see docstring).
        left_out: Optional[List[str]] = None,
        min_rows: Optional[int] = None,
        #: Circulars only: stop after this many listing pages (a test run).
        max_pages: Optional[int] = None,
        #: Circulars only: read each circular's page. Off, the row is the
        #: listing entry alone, hashed on reference|date|title.
        fetch_details: bool = True,
        #: One ranged GET per file for Last-Modified / length.
        fetch_stamps: bool = True,
        skip_extensions: Optional[List[str]] = None,
        timeout: float = 60.0,
        #: Our Operations: the areas the config knows (a menu area in
        #: neither this list nor left_out is read and warned about).
        areas: Optional[List[str]] = None,
    ):
        if listing not in LISTINGS:
            raise ValueError("listing must be one of %s" % sorted(LISTINGS))
        if not seed_url:
            raise ValueError("seed_url is required (config/sources/sbp.yml)")
        self.listing = listing
        self.folder = LISTINGS[listing]
        self.cur = self.folder          # the folder (and category) being written
        self.parents = list(parents or [])
        self.areas = [a.rstrip("/") for a in (areas or [])]
        self.data_url = data_url
        self.menu_read_elsewhere = {u.rstrip("/") for u in (menu_read_elsewhere or [])}
        self.left_out = [x.strip() for x in (left_out or [])]
        self.min_rows = min_rows
        self.regulator = regulator
        self.source_system = source_system or self.folder
        self.seed_url = seed_url.rstrip("/") if listing != "laws" else seed_url
        self.max_pages = max_pages
        self.fetch_details = fetch_details
        self.fetch_stamps = fetch_stamps
        self.skip_extensions = {e.lower() for e in (skip_extensions or [])}
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.session.headers["Accept-Language"] = "en"
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._notes: Dict[str, int] = {}
        self._restricted: List[str] = []
        self._refused: List[str] = []
        self._sent = 0
        self._busy: List[str] = []
        self._busy_row = 0
        self._waits = 0
        self._last_status = 0

    # ------------------------------------------------------------------ #
    def _request(self, method: str, url: str, file: bool = False,
                 tolerate_403: bool = False, **kw) -> requests.Response:
        """One paced request; one retry if the site asks us to slow down.
        A 403 on a FILE is the front refusing that file, not us: measured
        2026-12-16, CPIS-Forms-I_(1).XLS answers 403 to every GET while the
        PDF beside it keeps answering 206. The same for a circular page whose
        slug trips a firewall signature (MAX_REFUSED_PAGES). The caller
        records it; the pacer is not told, or it would end the run on one
        URL."""
        for attempt in (1, 2):
            wait_turn(url)
            self._sent += 1
            r = self._send(method, url, **kw)
            if (file or tolerate_403) and r.status_code == 403:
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
        resolve is this machine's network, not the site: MEASURED 2026-12-17
        08:49, the laptop slept during a run and the first request after it
        woke died on 'Remote end closed connection' and the next on DNS.
        Three tries, 30 / 60 / 120 s apart, then the error ends the run."""
        for i, pause in enumerate((30, 60, 120), 1):
            try:
                return self.session.request(method, url, timeout=self.timeout,
                                            allow_redirects=True, **kw)
            except (requests.ConnectionError, requests.Timeout) as e:
                self._warnings.append("network error on %s (%s); waited %ds, try %d"
                                      % (url, type(e).__name__, pause, i + 1))
                logger.warning("SBP: network error on %s (%s); waiting %ds", url,
                               type(e).__name__, pause)
                time.sleep(pause)
        return self.session.request(method, url, timeout=self.timeout,
                                    allow_redirects=True, **kw)

    def _get_soup(self, url: str, tolerate_403: bool = False,
                  tolerate_503: bool = False
                  ) -> Tuple[Optional[BeautifulSoup], str]:
        """(soup, final url). With tolerate_403, a 403 answers (None, url)
        instead of ending the run; with tolerate_503, so does a 503 that
        outlasts every wait. The caller records it; self._last_status says
        which."""
        r = self._request("GET", url, tolerate_403=tolerate_403)
        self._last_status = r.status_code
        if tolerate_403 and r.status_code == 403:
            return None, url
        for pause in _503_WAITS:
            if r.status_code != 503:
                break
            # MEASURED 2026-12-16 12:24: three 503s in a row, three minutes
            # after a run that had fetched 72 files with 4 workers; the same
            # page answered 200 two minutes later. 2026-12-17 09:26 and
            # 09:55: 503 waves on /our-operations/ pages that lasted up to
            # ten minutes (the first with two streams on the site, the
            # second with one, right after ~190 paced requests). A wave is
            # waited out, not hammered: three retries, 45 s / 2 min / 5 min
            # apart, then 10 and 15 min (2026-12-23); a 503 after that ends
            # the run, or with tolerate_503 leaves the page to the caller.
            self._waits += 1
            self._warnings.append("HTTP 503 on %s; waiting %ds and retrying" % (url, pause))
            logger.warning("SBP: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request("GET", url)
        self._last_status = r.status_code
        if tolerate_503 and r.status_code == 503:
            return None, url
        if r.status_code != 200:
            raise RuntimeError(
                "SBP page answered HTTP %d (%s) -- refusing to report an "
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
                                      "form", "iframe"]):
                el.decompose()
            for el in block.find_all(["h1", "h2", "h3", "h4", "h5", "h6"]):
                if not el.get_text(strip=True):      # an empty heading tag
                    el.decompose()
            # The returns tables' Download column is an icon inside the link;
            # the library stores no <img>. The link keeps a word instead.
            for img in block.find_all("img"):
                if img.find_parent("a") is not None:
                    img.replace_with(img.get("alt") or "Download")
                else:
                    img.decompose()
            # Cloudflare's e-mail obfuscation leaves "[email protected]".
            for a in block.select("a.__cf_email__"):
                a.replace_with("[e-mail address on the site]")
            parts.append("".join(str(c) for c in block.contents).strip())
        frag = absolutize_html("\n".join(p for p in parts if p), url)
        return frag, _visible_text(frag)

    def _content(self, soup: BeautifulSoup, url: str) -> Tuple[Tag, str, str]:
        sec = soup.select_one(_CONTENT_SEL)
        if sec is None:
            raise RuntimeError("no content section (%s) on %s -- the page "
                               "changed shape" % (_CONTENT_SEL, url))
        frag, text = self._clean([sec], url)
        if not text:
            raise RuntimeError("empty content section on %s" % url)
        return sec, frag, text

    def _stamp(self, url: str) -> Tuple[str, str]:
        """(hash key, basis) for a file, from a one-byte ranged GET."""
        if self.fetch_stamps:
            try:
                r = self._request("GET", url, file=True,
                                  headers={"Range": "bytes=0-0"}, stream=True)
                try:
                    ctype = (r.headers.get("Content-Type") or "").lower()
                    lastmod = (r.headers.get("Last-Modified") or "").strip()
                    rng = (r.headers.get("Content-Range") or "").strip()
                    length = rng.rsplit("/", 1)[-1] if "/" in rng else \
                        (r.headers.get("Content-Length") or "").strip()
                    if r.status_code in (200, 206) \
                            and any(c in ctype for c in _FILE_CTYPES) \
                            and (lastmod or length):
                        return "%s|%s" % (lastmod, length), "url|title|last-modified|length"
                    if r.status_code == 200 and "text/html" in ctype:
                        # The site answers a web page for a file it no longer
                        # has (10 chapter PDFs on the Reporting Guidelines
                        # page, 2026-12-16). Listed on the site, so a row;
                        # nothing to stamp.
                        self._note("file links answered by a web page (file missing)")
                        self._warnings.append("file missing on the site (link answers HTML): %s" % url)
                        return "", "url|title (WEAK: link answers a web page, file missing on the site)"
                    if r.status_code == 403:
                        self._restricted.append(url)
                        if len(self._restricted) > MAX_RESTRICTED:
                            raise RuntimeError(
                                "SBP: %d files refused by the site front, last %s "
                                "-- not one file's rule; stopping" % (
                                    len(self._restricted), url))
                        self._warnings.append("refused by the site front (403), "
                                              "listed but not downloadable: %s" % url)
                        return "", "url|title (WEAK: site refuses the file)"
                    self._warnings.append("stamp %s: HTTP %d, %r -- weak hash"
                                          % (url, r.status_code, ctype))
                finally:
                    r.close()
            except requests.RequestException as e:
                self._warnings.append("stamp %s failed (%s) -- weak hash"
                                      % (url, type(e).__name__))
        return "", "url|title (WEAK)"

    def _skipped(self, url: str) -> bool:
        if _ext(url) in self.skip_extensions:
            self._warnings.append("skipped (%s not stored): %s" % (_ext(url), url))
            return True
        return False

    def _menu_check(self, soup: BeautifulSoup, page_url: str) -> List[Tuple[str, str]]:
        """The header's LAWS & REGULATIONS dropdown. Returns the pages in it
        that no source reads (none on 2026-12-23); the Laws source reads each
        like a nested laws page, in a folder of its own name, and warns."""
        top = next((a for a in soup.select("li.has-dropdown > a[href]")
                    if "laws" in _text(a).lower() and "regulation" in _text(a).lower()), None)
        if top is None:
            self._warnings.append("LAWS & REGULATIONS menu not found -- the header "
                                  "changed shape")
            return []
        known = {self.seed_url.rstrip("/")} | self.menu_read_elsewhere
        new: List[Tuple[str, str]] = []
        for a in top.find_parent("li").find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("#", "javascript:")):
                continue
            url = urljoin(page_url, href).split("#")[0].rstrip("/")
            if url in known or _host(url) not in HOSTS or url in [u for _, u in new]:
                continue
            new.append((_text(a), url))
            self._warnings.append("LAWS & REGULATIONS menu lists %r (%s), which no "
                                  "source names; read as a page of its own" % (_text(a), url))
        return new

    def _path(self, folder: List[str], title: str) -> List[str]:
        return [self.regulator] + self.parents + [self.cur] + folder + [title]

    def _crumb(self, soup: Optional[BeautifulSoup]) -> str:
        """The breadcrumb the page shows, or "" (never built from folders)."""
        items = [_text(li) for li in soup.select(_CRUMB_SEL)] if soup is not None else []
        items = [i for i in items if i]
        if not items:
            self._note("pages with no breadcrumb (section_path left empty)")
        return " > ".join(items)

    def _file_doc(self, url: str, title: str, folder: List[str], found_on: str,
                  **meta) -> RegulatoryDocument:
        external = _host(url) not in HOSTS
        if external:
            # pakistancode.gov.pk pages for two laws "being updated": a row
            # that points off-site, never fetched.
            key, basis = "", "url|title (external host, not fetched)"
            self._note("external links")
        else:
            key, basis = self._stamp(url)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.cur,
            title=title,
            document_url=url,
            reference_no=meta.pop("reference_no", None),
            published_date=meta.pop("published_date", None),
            year=meta.pop("year", None),
            department=meta.pop("department", None),
            source_page_url=found_on,
            file_type="LINK" if external else _ext_type(url),
            doc_path=self._path(folder, title),
            content_hash=content_key("%s|%s|%s" % (url, title, key)),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "record_kind": "link" if external else "document",
                        "hash_basis": basis,
                        **({"file_stamp": key} if key else {}),
                        **meta},
        )

    def _page_doc(self, url: str, title: str, frag: str, text: str,
                  folder: List[str], **meta) -> RegulatoryDocument:
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self.cur,
            title=title,
            document_url=url,
            reference_no=meta.pop("reference_no", None),
            published_date=meta.pop("published_date", None),
            year=meta.pop("year", None),
            department=meta.pop("department", None),
            source_page_url=meta.pop("source_page_url", url),
            file_type="HTML",
            doc_path=self._path(folder, meta.pop("leaf", None) or title),
            document_html=frag,
            content_hash=content_key(text),
            extra_meta={"section_path": meta.pop("crumb", ""),
                        "content_text": text,
                        "record_kind": "page",
                        "content_hash_basis": "visible-text",
                        **meta},
        )

    # ------------------------------------------------------------------ #
    #  laws / regulations / guidelines
    # ------------------------------------------------------------------ #
    def _laws(self) -> List[RegulatoryDocument]:
        soup, url = self._get_soup(self.seed_url)
        rows = soup.select(_ROW_SEL)
        if not rows:
            raise RuntimeError("no %s on %s -- the page changed shape"
                               % (_ROW_SEL, url))
        crumb = self._crumb(soup)
        # The Laws source reads what is new on the page and in its menu;
        # Regulations and Guidelines read only their own rows.
        new_pages = self._menu_check(soup, url) if self.listing == "laws" else []
        # The page's own "Filter By Type" labels (value -> label).
        labels = {}
        for i in soup.select('input[id^="type-"]'):
            lab = soup.find("label", attrs={"for": i.get("id")})
            if i.get("value"):
                labels[i["value"].strip().lower()] = _text(lab) or i["value"].strip().title()
        unclaimed = sorted({(r.get("data-type") or "").strip().lower() for r in rows}
                           - set(_LAW_TYPES) - {""})
        for t in (unclaimed if self.listing == "laws" else []):
            self._warnings.append("law-rows with data-type %r, which no source names; "
                                  "read by the Laws source as folder %r"
                                  % (t, labels.get(t) or t.title()))
        mine = {self.listing} | (set(unclaimed) if self.listing == "laws" else set())
        wanted = [r for r in rows if (r.get("data-type") or "").strip().lower() in mine]
        docs: List[RegulatoryDocument] = []
        seen = set()
        for row in wanted:
            rtype = (row.get("data-type") or "").strip().lower()
            self.cur = self.folder if rtype == self.listing else (labels.get(rtype) or rtype.title())
            a = row.find("a", href=True)
            title = (_WS.sub(" ", row.get("data-title") or "").replace("|", "/").strip()
                     or _text(a))
            if a is None:
                self._warnings.append("law-row with no link: %r" % title)
                continue
            href = urljoin(url, a["href"].strip())
            if href in seen:
                self._note("duplicate rows")
                continue
            seen.add(href)
            date = (row.get("data-date") or "").strip() or None
            year = date[:4] if date and date[:4].isdigit() else None
            if "/circulars/" in href and _host(href) in HOSTS:
                # Stored once, by the circulars listing (user, 2026-12-16).
                self._note("circular links left to the Circulars listing")
                continue
            if self._skipped(href):
                continue
            group = _row_group(row, title)
            folder = [group] if group else []
            if _is_file(href) or _host(href) not in HOSTS:
                docs.append(self._file_doc(href, title or _name_from_url(href), folder,
                                           url, published_date=date, year=year,
                                           law_type=row.get("data-type"), crumb=crumb))
                continue
            docs.extend(self._nested_page(href, title, date, year, url, folder))
        self.cur = self.folder
        if self.listing == "laws":
            for name, purl in new_pages:
                self.cur = name
                docs.extend(self._nested_page(purl, name, None, None, url, []))
            self.cur = self.folder
        return docs

    def _nested_page(self, href: str, title: str, date: Optional[str],
                     year: Optional[str], found_on: str,
                     folder: Optional[List[str]] = None) -> List[RegulatoryDocument]:
        """A /laws-regulations/<slug> page: one HTML row, its files in a
        subfolder named after it."""
        folder = list(folder or [])
        page, purl = self._get_soup(href)
        crumb = self._crumb(page)
        # Link names are read before cleaning: _clean turns an image inside
        # a link into its alt text, which would repeat the name.
        sec0 = page.select_one(_CONTENT_SEL)
        shown = {id(a): _text(a) for a in sec0.find_all("a", href=True)} if sec0 is not None else {}
        sec, frag, text = self._content(page, purl)
        ptitle = title or _text(page.select_one("h2")) or href
        docs = [self._page_doc(purl, ptitle, frag, text, folder, published_date=date,
                               year=year, source_page_url=found_on, crumb=crumb)]
        seen, names = set(), set()
        for a in sec.find_all("a", href=True):
            furl = urljoin(purl, a["href"].strip())
            if not _is_file(furl) or furl in seen:
                continue
            seen.add(furl)
            if self._skipped(furl):
                continue
            name = self._link_name(a, shown.get(id(a), _text(a)), furl)
            # A chapter table ("1 | INTRODUCTORY") reads better numbered.
            tr = a.find_parent("tr")
            if tr is not None and not re.match(r"\d{1,3}\.", name):
                lead = next((_text(td) for td in tr.find_all("td") if _text(td)), "")
                if re.fullmatch(r"\d{1,3}\.?", lead):
                    name = "%s. %s" % (lead.rstrip("."), name)
            # The same annex in two formats ("Annexure - III" .pdf and .xls):
            # the second is named by its format so the folder shows both.
            if name in names:
                name = "%s (%s)" % (name, _ext(furl)[1:].upper() or "file")
            names.add(name)
            docs.append(self._file_doc(furl, name, folder + [ptitle], purl, crumb=crumb))
        if len(docs) == 1:
            self._note("nested pages with no files")
        return docs

    def _link_name(self, a: Tag, shown: str, furl: str) -> str:
        """The row title for a file link: the link's own words as the site
        shows them; for an icon or "Download" link, the name its table row
        or card gives the file; for "Click Here" / "Explore More" (user,
        2026-12-23: the title of what it opens), the subject of its table
        row, else the file's own name."""
        name = shown
        if not name or re.fullmatch(r"(?:icon|download|open|view|pdf|xlsx?|excel|word|doc)[\w\s]*",
                                    name, re.I):
            name = self._row_name(a)
        elif _CLICK.match(name):
            name = self._row_name(a) if a.find_parent("tr") is not None else ""
            self._note("link labels that name nothing, titled from what they open")
        return name or _name_from_url(furl)

    # ------------------------------------------------------------------ #
    #  our operations
    # ------------------------------------------------------------------ #
    def _operations(self) -> List[RegulatoryDocument]:
        """The Our Operations areas. MEASURED: the header mega-menu
        (`ul.mega-root > li.has-children`) lists each area with its "On this
        Page" anchors and its "Related Links" sub-pages; an area page or
        sub-page is a stack of `<section id=...>` blocks, one per anchor,
        each a heading, prose and sometimes a file table. One HTML row per
        section (url = page#id), its files in a subfolder named after the
        section; a sub-page sits in a folder named after it unless its only
        section carries the page's own name. Circular links are left to the
        Circulars listing; links into prose are not documents and are not
        rows. Every area of the menu is read unless left out (sbp.yml); one
        the config does not know is read and warned about."""
        soup, url = self._get_soup(self.seed_url)
        base = self.seed_url.rstrip("/")
        menu: Dict[str, Tuple[str, List[Tuple[str, str]]]] = {}
        for li in soup.select("ul.mega-root > li.has-children"):
            a = li.find("a", href=True)
            if a is None:
                continue
            aurl = urljoin(url, a["href"]).split("#")[0].rstrip("/")
            if not aurl.startswith(base + "/"):
                continue
            subs: List[Tuple[str, str]] = []
            for b in li.select("ul a[href]"):
                burl = urljoin(url, b["href"]).split("#")[0].rstrip("/")
                if "#" in b["href"] or burl == aurl or not burl.startswith(base + "/"):
                    continue
                if burl not in [x[1] for x in subs]:
                    subs.append((_text(b), burl))
            menu[aurl] = (_text(a), subs)
        if not menu:
            raise RuntimeError("no Our Operations areas in the header menu of %s "
                               "-- the menu changed shape" % url)
        skip_pages = {x.rstrip("/") for x in self.left_out if "#" not in x and " | " not in x}
        for a in self.areas:
            if a not in menu:
                self._warnings.append("config names Our Operations area %s, which the "
                                      "menu no longer lists" % a)
        used: set = set()
        docs: List[RegulatoryDocument] = []
        seen_files: set = set()
        for aurl, (area, subs) in menu.items():
            if aurl in skip_pages:
                used.add(aurl)
                self._note("areas left out by the config")
                continue
            if aurl not in self.areas:
                self._warnings.append("Our Operations area %r (%s) is new to the config; "
                                      "read -- add it to areas or left_out in sbp.yml"
                                      % (area, aurl))
            self.cur = self.folder
            pages = [(area, aurl, True)] + [(t, u, False) for t, u in subs]
            for ptitle, purl, is_area in pages:
                if purl.rstrip("/") in skip_pages:
                    used.add(purl.rstrip("/"))
                    self._note("pages left out by the config")
                    continue
                docs.extend(self._operations_page(area, ptitle, purl, is_area,
                                                  seen_files, used))
        for x in self.left_out:
            if x.rstrip("/") not in used and x not in used:
                self._warnings.append("left_out entry %r matched nothing on the site" % x)
        self._notes["areas read"] = sum(1 for u in menu if u not in skip_pages)
        return docs

    def _operations_page(self, area: str, ptitle: str, purl: str, is_area: bool,
                         seen_files: set, used: set) -> List[RegulatoryDocument]:
        page, final = self._get_soup(purl)
        crumb = self._crumb(page)
        here = {purl.rstrip("/"), final.split("#")[0].rstrip("/")}
        drop_ids, drop_heads = {}, {}
        for e in self.left_out:
            if " | " in e:
                u, h = e.split(" | ", 1)
                if u.strip().rstrip("/") in here:
                    drop_heads[h.strip().lower()] = e
            elif "#" in e:
                u, sid = e.split("#", 1)
                if u.rstrip("/") in here:
                    drop_ids[sid] = e
        sections = [sec for sec in page.find_all("section", id=True)
                    if (sec.get("id") or "").lower() not in _SECTION_FURNITURE
                    and len(sec.get_text(" ", strip=True)) > 80]
        if not sections:
            self._warnings.append("no content sections on %s" % purl)
            return []
        titles = []
        for sec in sections:
            h = sec.find(["h1", "h2", "h3", "h4", "h5", "h6", "strong", "b"])
            t = _text(h) if h is not None else ""
            if not t and sec.get("id"):
                t = _WS.sub(" ", sec.get("id").replace("-", " ").replace("_", " ")).strip().title()
            if not t:
                # MEASURED 2026-12-17: a few sections carry no id and no
                # heading (Financial Stability, Consumer Protection, the
                # Payments pages); the first words of the text name them.
                words = _WS.sub(" ", sec.get_text(" ", strip=True)).split()
                t = " ".join(words[:8]) + ("..." if len(words) > 8 else "")
            titles.append(t)
        folder = [area] if is_area else [area, ptitle]
        if not is_area and len(sections) == 1 and titles[0].lower() == ptitle.lower():
            folder = [area]                     # the page is its one section
        docs: List[RegulatoryDocument] = []
        names: set = set()
        for i, (sec, stitle) in enumerate(zip(sections, titles), 1):
            site_id = sec.get("id") or ""
            hit = drop_ids.get(site_id) or drop_heads.get(stitle.lower())
            if hit:
                used.add(hit)
                self._note("sections left out by the config")
                continue
            sid = site_id or "section-%d" % i
            if stitle in names:
                stitle = "%s (%s)" % (stitle, sid)
            names.add(stitle)
            # Links and their shown names are read before cleaning: _clean
            # turns an image inside a link into its alt text, which would
            # repeat the name ("NFIS 2018 NFIS 2018").
            links = [(a, urljoin(final, a["href"].strip()), _text(a))
                     for a in sec.find_all("a", href=True)]
            frag, text = self._clean([sec], final)
            docs.append(self._page_doc("%s#%s" % (final, sid), stitle, frag,
                                       text, folder, source_page_url=final,
                                       area=area, page_title=ptitle, crumb=crumb))
            fnames: set = set()
            for a, furl, shown in links:
                if "/circulars/" in furl and _host(furl) in HOSTS:
                    self._note("circular links left to the Circulars listing")
                    continue
                if not _is_file(furl) or _host(furl) not in HOSTS or self._skipped(furl):
                    continue
                if furl in seen_files:
                    self._note("duplicate file links")
                    continue
                seen_files.add(furl)
                name = self._link_name(a, shown, furl)
                if name in fnames:
                    name = "%s (%s)" % (name, _ext(furl)[1:].upper() or "file")
                fnames.add(name)
                docs.append(self._file_doc(furl, name, folder + [stitle], final,
                                           area=area, page_title=ptitle, crumb=crumb))
        return docs

    @staticmethod
    def _row_name(a: Tag) -> str:
        """The name of the file a bare icon/Download link points at: from
        the table row's subject cell ("1 | <strong>Introduction</strong><br>
        sub-items | icon" -> "1. Introduction"; "1 | INTRODUCTORY | icon"
        -> "1. INTRODUCTORY") or from the card's heading."""
        tr = a.find_parent("tr")
        if tr is not None:
            # The subject cell is the wordiest cell that is not the link's
            # own; a short cell before it ("1", "A-I") is the row's number.
            cells = [td for td in tr.find_all(["td", "th"])
                     if a not in td.find_all("a") and _text(td)
                     and not re.fullmatch(r"[\W_]+", _text(td))]
            if cells:
                subject_td = max(cells, key=lambda td: len(_text(td)))
                lead = subject_td.find(["strong", "b"])
                if lead is not None and _text(lead):
                    subject = _text(lead)
                else:
                    first = subject_td.find(string=True)
                    subject = (_WS.sub(" ", str(first)).strip()
                               if first and _WS.sub(" ", str(first)).strip()
                               else _text(subject_td))
                number = ""
                before = cells[:cells.index(subject_td)]
                if before and len(_text(before[0])) <= 6:
                    number = _text(before[0]).rstrip(".")
                if subject:
                    return "%s. %s" % (number, subject) if number else subject
        host = a.find_parent(["li", "article", "div"])
        for _ in range(3):
            if host is None:
                break
            head = host.find(["h2", "h3", "h4", "h5", "h6", "strong", "b"])
            if head is not None and _text(head) and head.find_parent("a") is None:
                return _text(head)
            host = host.find_parent(["li", "article", "div"])
        return ""

    # ------------------------------------------------------------------ #
    #  circulars
    # ------------------------------------------------------------------ #
    def _circulars(self) -> List[RegulatoryDocument]:
        docs: List[RegulatoryDocument] = []
        seen = set()
        pages = 0
        offset = 0
        while True:
            url = self.seed_url if offset == 0 else "%s//P%d" % (self.seed_url.rstrip("/"), offset)
            soup, final = self._get_soup(url)
            if offset == 0:
                self._list_crumb = self._crumb(soup)
            boxes = soup.select(_BOX_SEL)
            pages += 1
            if not boxes:
                if pages == 1:
                    raise RuntimeError("no %s on %s -- the page changed shape"
                                       % (_BOX_SEL, url))
                break
            new = 0
            for box in boxes:
                entry = self._circular_entry(box, final)
                if entry is None or entry["url"] in seen:
                    continue
                seen.add(entry["url"])
                new += 1
                docs.append(self._circular_doc(entry))
            if pages % PROGRESS_EVERY == 0:
                logger.info("SBP circulars: listing page %d, %d rows, %d 503 wait(s), "
                            "%d busy page(s), %d refused, %d requests, %.0f min",
                            pages, len(docs), self._waits, len(self._busy),
                            len(self._refused), self._sent, (time.time() - self._t0) / 60)
            if new == 0:
                break               # the pager ran past the last page
            if len(boxes) < CIRCULARS_PAGE_MIN:
                break               # the last page
            if self.max_pages and pages >= self.max_pages:
                self._warnings.append("stopped after %d listing page(s) (max_pages)" % pages)
                break
            if pages >= CIRCULARS_MAX_PAGES:
                raise RuntimeError("circulars pager did not end after %d pages" % pages)
            offset += CIRCULARS_PAGE_SIZE
        self._notes["listing pages"] = pages
        return docs

    @staticmethod
    def _circular_entry(box: Tag, page_url: str) -> Optional[dict]:
        """One listing box. MEASURED 2026-12-17 on the full listing (4,556
        boxes): the reference line is `p.mb-3` and is missing on 13 boxes;
        the date line is the `p` holding span.dept / span.type and may start
        with no date at all; one reference ends in "of " with no year, one
        box has an empty title (fe-circular-no-23-of-1995), one date reads
        "May 11 0998" (the site's typo, the URL says 1998). The row's name
        in the tree is "reference - title", as the Kenya circulars are
        named, because 1,563 of the titles repeat (EXCHANGE RATES x124,
        Public Holiday x90)."""
        a = box.select_one("h4 a[href]")
        if a is None:
            return None
        url = urljoin(page_url, a["href"].strip())
        ref_p = box.select_one("p.mb-3")
        meta_p = next((p for p in box.find_all("p")
                       if p.select_one("span.dept") or p.select_one("span.type")), None)
        ref = re.sub(r"\s+of\s*$", "", _text(ref_p)).strip() if ref_p is not None else ""
        meta = _text(meta_p)
        dept = _text(box.select_one("span.dept"))
        kind = _text(box.select_one("span.type"))
        date = _iso_date(meta)
        year = date[:4] if date else None
        if year is None:
            m = re.search(r"of (\d{4})", ref)
            year = m.group(1) if m else None
        if year is not None and not 1900 <= int(year) <= 2100:
            date, year = None, None          # the site's typo, not a date
        raw = _text(a) or ref or _name_from_url(url)
        return {"url": url, "title": raw,
                "ref": ref or None, "date": date, "department": dept or None,
                "kind": kind or ("Circular Letters" if _CIRC_LETTER.search(ref) else "Circulars"),
                "year": year, "source_page_url": page_url,
                "leaf": "%s - %s" % (ref, raw) if ref and ref != raw else raw}

    def _circular_listing_row(self, e: dict, basis: str) -> RegulatoryDocument:
        """The circular as the listing box shows it, hashed on what the box
        says. Used when the page is not read (fetch_details off) or cannot
        be read (the firewall refuses the slug)."""
        return RegulatoryDocument(
            regulator=self.regulator, source_system=self.source_system,
            category=self.folder, title=e["title"], document_url=e["url"],
            reference_no=e["ref"], published_date=e["date"], year=e["year"],
            department=e["department"], source_page_url=e["source_page_url"],
            file_type="HTML", doc_path=self._path(self._dept(e), e["leaf"]),
            content_hash=content_key("%s|%s|%s" % (e["ref"], e["date"], e["title"])),
            extra_meta={"section_path": getattr(self, "_list_crumb", ""),
                        "record_kind": "page",
                        "hash_basis": basis, "circular_type": e["kind"]})

    @staticmethod
    def _dept(e: dict) -> List[str]:
        """The circular's folder under Circulars: the department the site
        prints on its listing entry (user, 2026-12-23), or none."""
        return [e["department"]] if e.get("department") else []

    def _circular_doc(self, e: dict) -> RegulatoryDocument:
        meta = {"reference_no": e["ref"], "published_date": e["date"],
                "year": e["year"], "department": e["department"],
                "circular_type": e["kind"], "source_page_url": e["source_page_url"],
                "leaf": e["leaf"]}
        if not self.fetch_details:
            return self._circular_listing_row(e, "reference|date|title (listing only)")
        page, purl = self._get_soup(e["url"], tolerate_403=True, tolerate_503=True)
        if page is None and self._last_status == 503:
            self._busy.append(e["url"])
            self._busy_row += 1
            logger.warning("SBP: %s still answers 503 after every wait; listing row kept "
                           "(%d busy so far)", e["url"], len(self._busy))
            if len(self._busy) > MAX_BUSY_PAGES or self._busy_row >= MAX_BUSY_IN_A_ROW:
                raise RuntimeError(
                    "SBP circulars: %d pages still busy (503) after every wait, %d in a "
                    "row -- the site is down, not busy; last %s"
                    % (len(self._busy), self._busy_row, e["url"]))
            self._note("pages busy (503) after every wait (listing row kept)")
            return self._circular_listing_row(
                e, "reference|date|title (WEAK: site busy, 503 after every wait)")
        self._busy_row = 0
        if page is None and not e["url"].endswith("/"):
            page, purl = self._get_soup(e["url"] + "/", tolerate_403=True)
            if page is not None:
                self._note("pages fetched with a trailing slash (firewall refuses the slug)")
                meta["fetched_url"] = purl
        if page is None:
            self._refused.append(e["url"])
            if len(self._refused) > MAX_REFUSED_PAGES:
                raise RuntimeError(
                    "SBP circulars: %d pages refused (403) -- more than the "
                    "firewall's per-slug rule; last %s" % (len(self._refused), e["url"]))
            self._note("pages refused by the firewall (listing row kept)")
            return self._circular_listing_row(
                e, "reference|date|title (WEAK: site firewall refuses the page)")
        crumb = self._crumb(page)
        title = e["title"]
        if _CLICK.match(title):
            # "Click Here" (BID-II Circular No. 2 of 2016): the page's own
            # title is the last item of its breadcrumb.
            own = crumb.split(" > ")[-1].strip() if crumb else ""
            title = own or e["ref"] or title
            ref = e["ref"] or ""
            meta["leaf"] = ref if ref and title.lower() in ref.lower() else (
                "%s - %s" % (ref, title) if ref else title)
            meta["listing_title"] = e["title"]
            self._note("link labels that name nothing, titled from what they open")
        sec, frag, text = self._content(page, purl)
        files = []
        seen = set()
        for a in sec.find_all("a", href=True):
            furl = urljoin(purl, a["href"].strip())
            if _is_file(furl) and furl not in seen:
                seen.add(furl)
                files.append({"title": _text(a) or _name_from_url(furl), "url": furl})
        if files:
            meta["attachments"] = files
        doc_url = e["url"] if "fetched_url" in meta else purl
        return self._page_doc(doc_url, title, frag, text, self._dept(e), crumb=crumb, **meta)

    # ------------------------------------------------------------------ #
    #  notifications
    # ------------------------------------------------------------------ #
    def _notifications(self) -> List[RegulatoryDocument]:
        if not self.data_url:
            raise ValueError("notifications: data_url is required (config/sources/sbp.yml)")
        page, _ = self._get_soup(self.seed_url)
        crumb = self._crumb(page)
        r = self._request("GET", self.data_url)
        if r.status_code == 503:
            self._warnings.append("HTTP 503 on notification.json; waited 45s and retried once")
            time.sleep(45)
            r = self._request("GET", self.data_url)
        if r.status_code != 200:
            raise RuntimeError("notification.json answered HTTP %d" % r.status_code)
        try:
            items = r.json()
        except ValueError:
            raise RuntimeError("notification.json is not JSON any more")
        if not isinstance(items, list):
            raise RuntimeError("notification.json changed shape (not a list)")
        docs: List[RegulatoryDocument] = []
        for it in items:
            url = (it.get("url") or "").strip()
            title = _WS.sub(" ", it.get("title") or "").strip().replace("|", "/")
            if not url or not title:
                self._warnings.append("notification entry without url/title: %r" % it.get("entry_id"))
                continue
            date = it.get("notification_date")
            date = date if date and date != "None" else None
            year = (it.get("year") or "")[:4]
            year = year if year.isdigit() else (date[:4] if date else None)
            pdf = it.get("pdf_content") if isinstance(it.get("pdf_content"), dict) else None
            meta = {"reference_no": (it.get("notification_number") or "").strip() or None,
                    "published_date": date, "year": year,
                    "department": (it.get("department_value") or "").strip() or None,
                    "short_description": (it.get("notification_short_desc") or "").strip() or None,
                    "entry_id": it.get("entry_id"),
                    "source_page_url": self.seed_url}
            if pdf and pdf.get("url"):
                meta["attachments"] = [{"title": pdf.get("title") or pdf.get("file_name"),
                                        "url": pdf["url"],
                                        "modified_date": pdf.get("modified_date"),
                                        "file_size": pdf.get("file_size")}]
            content = (it.get("notification_content") or "").strip()
            if len(_visible_text(content)) >= 40:
                frag = absolutize_html(content, url)
                if pdf and pdf.get("url"):
                    frag += '\n<p class="attachment"><a href="%s">%s</a></p>' % (
                        pdf["url"], pdf.get("title") or pdf.get("file_name") or "PDF")
                docs.append(self._page_doc(url, title, frag, _visible_text(frag), [],
                                           crumb=crumb, **meta))
            elif pdf and pdf.get("url"):
                # The JSON carries the file's own stamp: no request needed.
                key = "%s|%s" % (pdf.get("modified_date") or "", pdf.get("file_size") or "")
                meta.pop("attachments", None)
                docs.append(RegulatoryDocument(
                    regulator=self.regulator, source_system=self.source_system,
                    category=self.folder, title=title, document_url=pdf["url"],
                    reference_no=meta["reference_no"], published_date=date, year=year,
                    department=meta["department"], source_page_url=url,
                    file_type=_ext_type(pdf["url"]), doc_path=self._path([], title),
                    content_hash=content_key("%s|%s|%s" % (pdf["url"], title, key)),
                    extra_meta={"section_path": crumb, "record_kind": "document",
                                "hash_basis": "url|title|modified-date|size (from the listing JSON)",
                                "file_stamp": key, "entry_page": url,
                                **{k: v for k, v in meta.items() if k not in ("reference_no", "published_date", "year", "department", "source_page_url")}}))
            else:
                self._warnings.append("notification with neither text nor PDF: %s" % url)
        return docs

    # ------------------------------------------------------------------ #
    #  regulatory returns
    # ------------------------------------------------------------------ #
    def _returns(self) -> List[RegulatoryDocument]:
        page, purl = self._get_soup(self.seed_url)
        crumb = self._crumb(page)
        m = _RETURNS_TAB.search(str(page))
        if m is None:
            raise RuntimeError("the Regulatory Returns page names no tables fragment "
                               "(t_inner) -- the page changed shape: %s" % purl)
        soup, url = self._get_soup(m.group(0).replace("&amp;", "&"))
        docs: List[RegulatoryDocument] = []
        seen_tables = set()
        for h in soup.find_all(["h2", "h3"]):
            name = _text(h)
            table = h.find_next("table")
            if table is None or not name:
                continue
            key = (name, _text(table))
            if key in seen_tables or name.lower() == "regulatory returns":
                continue            # the fragment repeats each table; the h2 is the page title
            seen_tables.add(key)
            rows = [tr for tr in table.find_all("tr") if len(tr.find_all("td")) >= 5]
            if not rows:
                self._warnings.append("department %r has an empty table" % name)
                continue
            wrapper = BeautifulSoup("<div></div>", PARSER).div
            wrapper.append(BeautifulSoup("<h2>%s</h2>" % name.replace("&", "&amp;"), PARSER).h2)
            wrapper.append(table.__copy__())
            frag, text = self._clean([wrapper], url)
            links = []
            for a in table.find_all("a", href=True):
                links.append({"title": _text(a) or _name_from_url(a["href"]),
                              "url": urljoin(url, a["href"].strip())})
            docs.append(self._page_doc(
                "%s#%s" % (self.seed_url, re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")),
                name, frag, text, [], source_page_url=self.seed_url,
                statements=len(rows), linked_documents=links, crumb=crumb))
        return docs

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._restricted, self._sent = [], {}, [], 0
        self._refused, self._busy, self._busy_row, self._waits = [], [], 0, 0
        self._t0 = t0
        if self.listing in _LAW_TYPES:
            docs = self._laws()
        elif self.listing == "circulars":
            docs = self._circulars()
        elif self.listing == "notifications":
            docs = self._notifications()
        elif self.listing == "operations":
            docs = self._operations()
        else:
            docs = self._returns()
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        floor = self.min_rows or MIN_ROWS.get(self.listing)
        if self.listing == "circulars" and not self.min_rows:
            floor = CIRCULARS_PAGE_MIN * (self.max_pages or 100)
            if self.max_pages is None:
                floor = 4000        # 4,560 entries on 2026-12-16
        if floor and len(docs) < floor:
            raise RuntimeError(
                "SBP %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (self.listing, len(docs), floor))
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta.get("hash_basis", ""))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "unread": 0,
                    "blocked_pages": len(self._refused), "weak_hashes": weak,
                    "requests": self._sent,
                    "restricted_files": list(self._restricted),
                    "refused_pages": list(self._refused),
                    "busy_pages": list(self._busy), "waits_503": self._waits,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("StateBankPakistanCrawler[%s] -> %d document(s), %d weak hash(es), "
                    "%d request(s), %.0fs %s", self.listing, len(docs), weak,
                    self._sent, time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
