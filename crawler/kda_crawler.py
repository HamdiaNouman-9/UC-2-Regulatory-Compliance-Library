# -*- coding: utf-8 -*-
"""Karachi Development Authority (KDA): Notifications (KDA), Orders, Circulars.

One page, https://www.kda.gos.pk/notifications/, holds every row in a single
ASP.NET GridView (Date, Description, Download). A radio filter above it splits
the rows into six categories by postback; three are in scope (user,
2026-12-17), one source each:

    listing         radio            site label            rows (2026-12-17)
    notifications   rbNotification   Notifications (KDA)   5
    orders          rbOrder          Orders                24
    circulars       rbCircular       Circulars             2

Out of scope, not crawled: Notifications (Gov. of Sindh) 33, Ordinance 0,
Notifications (Gov. of Pakistan) 0. The six partition the 64 rows of "All".

A run is one GET (for the form's __VIEWSTATE), one POST selecting the radio,
and one HEAD per file. The POST's answer must come back with that radio
checked, or the filter was not applied and the run stops rather than file
every row under the wrong category.

One row per grid row. The Description is the site's only name for an item and
is the title, verbatim. Most files are phone photos and scans (.jpg, .jpeg,
.png): no text, not OCR'd (user, 2026-12-17: the MLCU precedent, a complete
row with an empty text cell), and extra_meta["text_status"] says so. The
.docx files are read downstream by the pipeline's office extractor like any
other regulator's; the crawler extracts nothing itself. (All three are scans
pasted into Word, so they yield no text either; 2026-12-17.)

doc_path: regulator > <site label> > title, i.e. [regulator, source_system,
title] as docs/ONBOARDING.md Step 3 prescribes. The site's own location
("Notifications > <site label>": all three are filters on one Notifications
page) goes in extra_meta["section_path"], not in the library's trail.

Identity: the number every file name starts with (188279_whatsapp-image...),
extra_meta["kda_file_id"]; see config/sources/kda.yml.

Hash: url|title|Last-Modified|Content-Length from a HEAD on the file (the IIS
file server sends both). A file that answers 404 keeps a weak url|title hash,
said in extra_meta["hash_basis"]; any other failed HEAD stops the run. Pattern
copied from crawler/cbk_ke_crawler.py, not imported.

All requests go through utils.pacer: a block or a repeated throttle stops the
run instead of reporting a partial listing.
"""
from __future__ import annotations

import logging
import re
import time
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlsplit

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

REGULATOR = "Karachi Development Authority (KDA)"
BASE = "https://www.kda.gos.pk"
LISTING_URL = f"{BASE}/notifications/"
TRAIL = ["Notifications"]   # the site's location only: section_path, never doc_path

_GRID = "table#BodyContents_grdNotifications"
_RADIO_NAME = "ctl00$BodyContents$rbType"
_EVENT_PREFIX = "ctl00$BodyContents$"

#: listing -> (radio value, the site's label for it)
LISTINGS: Dict[str, Tuple[str, str]] = {
    "notifications": ("rbNotification", "Notifications (KDA)"),
    "orders": ("rbOrder", "Orders"),
    "circulars": ("rbCircular", "Circulars"),
}

_IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".gif", ".bmp", ".tif", ".tiff"}
_FILE_ID = re.compile(r"^(\d+)_")
_DATE_FMT = "%d-%b-%Y"          # 14-Nov-2025
_GONE = (404, 410)
_RETRY_WAITS = (5, 20)            # seconds before the 2nd and 3rd attempt


class _NotAFile(Exception):
    """A file link that answered with a web page."""


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder (DFPI)."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _ext(url: str) -> str:
    name = urlsplit(url).path.rsplit("/", 1)[-1]
    return "." + name.rsplit(".", 1)[-1].lower() if "." in name else ""


def _file_name(url: str) -> str:
    return unquote(urlsplit(url).path.rsplit("/", 1)[-1])


def _hidden_fields(soup: BeautifulSoup) -> Dict[str, str]:
    return {i["name"]: i.get("value", "")
            for i in soup.select("input[type=hidden][name]")}


class KDACrawler:
    """One KDA listing (a radio filter on /notifications/); see the module
    docstring."""

    def __init__(
        self,
        listing: str,
        regulator: str = REGULATOR,
        source_system: Optional[str] = None,
        seed_url: str = LISTING_URL,
        #: One HEAD per file for Last-Modified / Content-Length.
        fetch_stamps: bool = True,
        timeout: float = 60.0,
    ):
        if listing not in LISTINGS:
            raise ValueError("listing must be one of %s" % sorted(LISTINGS))
        self.listing = listing
        self.radio, self.label = LISTINGS[listing]
        self.regulator = regulator
        self.source_system = source_system or self.label
        self.seed_url = seed_url
        self.fetch_stamps = fetch_stamps
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = _UA
        self.last_result: dict = {}
        self._warnings: List[str] = []
        self._sent = 0

    # ------------------------------------------------------------------ #
    def _request(self, method: str, url: str, **kw) -> requests.Response:
        """One paced request, retried on network errors, 5xx and throttling."""
        for attempt, wait in enumerate((0,) + _RETRY_WAITS):
            if wait:
                time.sleep(wait)
            last = attempt == len(_RETRY_WAITS)
            wait_turn(url)
            self._sent += 1
            try:
                r = self.session.request(method, url, timeout=self.timeout,
                                         allow_redirects=True, **kw)
            except requests.RequestException as e:
                if last:
                    raise
                self._warnings.append("%s %s: %s, retrying" % (method, url, type(e).__name__))
                continue
            if r.status_code >= 500 and not last:
                self._warnings.append("%s %s: HTTP %d, retrying" % (method, url, r.status_code))
                continue
            body = r.text[:3000] if method != "HEAD" else ""
            try:
                check_response(url, r.status_code, r.headers, "", body)
                return r
            except SiteThrottled:
                if last:
                    raise
        return r

    def _soup(self, r: requests.Response, what: str) -> BeautifulSoup:
        if r.status_code != 200:
            raise RuntimeError(
                "KDA %s answered HTTP %d (%s) -- refusing to report an empty "
                "source. Do not retry in a loop." % (what, r.status_code, r.url))
        r.encoding = "utf-8"
        return BeautifulSoup(r.text, PARSER)

    def _filtered_page(self) -> Tuple[BeautifulSoup, str]:
        """GET the page, then post the radio filter; the filtered page."""
        r = self._request("GET", self.seed_url)
        page = self._soup(r, "listing")
        url = r.url
        form = _hidden_fields(page)
        if "__VIEWSTATE" not in form:
            raise RuntimeError("no __VIEWSTATE on %s -- the page changed shape" % url)
        form.update({"__EVENTTARGET": _EVENT_PREFIX + self.radio,
                     "__EVENTARGUMENT": "",
                     _RADIO_NAME: self.radio})
        r = self._request("POST", url, data=form, headers={"Referer": url})
        page = self._soup(r, "filter postback")
        checked = page.select_one("input[name='%s'][checked]" % _RADIO_NAME)
        if checked is None or checked.get("value") != self.radio:
            raise RuntimeError(
                "KDA: posted filter %s but the page came back with %s checked "
                "-- the filter was not applied; stopping rather than filing "
                "every row as %r" % (self.radio,
                                     checked.get("value") if checked else "nothing",
                                     self.label))
        return page, url

    def _stamp(self, url: str) -> Tuple[str, str]:
        """(hash key, basis) for a file, from its HEAD. Any file type is stamped; a
        web page answering raises _NotAFile; a HEAD that fails after its retries
        stops the run rather than move the hash."""
        if not self.fetch_stamps:
            return "", "url|title (WEAK)"
        r = self._request("HEAD", url)
        ctype = (r.headers.get("Content-Type") or "").lower()
        lastmod = (r.headers.get("Last-Modified") or "").strip()
        length = (r.headers.get("Content-Length") or "").strip()
        if r.status_code == 200 and "html" in ctype:
            raise _NotAFile(url)
        if r.status_code == 200 and (lastmod or length):
            return "%s|%s" % (lastmod, length), "url|title|last-modified|length"
        if r.status_code in _GONE:
            self._warnings.append("HEAD %s: HTTP %d -- weak hash" % (url, r.status_code))
            return "", "url|title (WEAK)"
        raise RuntimeError(
            "KDA HEAD %s: HTTP %d, %r -- refusing a weak hash that would move on "
            "the next good run" % (url, r.status_code, ctype))

    def _rows(self, page: BeautifulSoup, url: str) -> List[RegulatoryDocument]:
        grid = page.select_one(_GRID)
        if grid is None:
            raise RuntimeError("no %s on %s -- the page changed shape" % (_GRID, url))
        docs = []
        for tr in grid.find_all("tr"):
            cells = tr.find_all("td")
            if len(cells) < 3:
                continue                     # the header row is <th>
            self._read += 1
            raw_date, title = _text(cells[0]), _text(cells[1])
            a = cells[2].find("a", href=True)
            if a is None:
                self._warnings.append("row with no file: %s %r" % (raw_date, title[:80]))
                continue
            href = urljoin(url, a["href"].strip())
            fname = _file_name(href)
            m = _FILE_ID.match(fname)
            if m is None:
                # Identity rests on the id (config/sources/kda.yml). The row is
                # left out and the run flagged, so its absence is not a withdrawal.
                self._warnings.append("coverage gap: file name without the numeric id, "
                                      "row left out: %s" % href)
                continue
            try:
                published = datetime.strptime(raw_date, _DATE_FMT).date().isoformat()
            except ValueError:
                published = None
                self._warnings.append("unparsed date %r on %s" % (raw_date, fname))
            if not title:
                title = fname
                self._warnings.append("row with no description, titled by file: %s" % fname)
            ext = _ext(href)
            try:
                key, basis = self._stamp(href)
            except _NotAFile:
                self._warnings.append("coverage gap: %s answers with a web page, not a file -- row left out" % href)
                continue
            docs.append(RegulatoryDocument(
                regulator=self.regulator,
                source_system=self.source_system,
                category=self.label,
                title=title,
                document_url=href,
                published_date=published,
                year=published[:4] if published else None,
                source_page_url=url,
                file_type=ext[1:].upper() or "FILE",
                doc_path=[self.regulator, self.label, title],
                content_hash=content_key("%s|%s|%s" % (href, title, key)),
                extra_meta={
                    "section_path": " > ".join(TRAIL + [self.label]),
                    "record_kind": "document",
                    "kda_file_id": m.group(1),
                    "listing_date": raw_date,
                    **({"text_status": "no text: image file, not OCR'd (MLCU precedent)"}
                       if ext in _IMAGE_EXTS else {}),
                    "hash_basis": basis,
                    **({"file_stamp": key} if key else {}),
                },
            ))
        return docs

    def _one_per_id(self, docs: List[RegulatoryDocument]) -> List[RegulatoryDocument]:
        """First row per file id. A plain repeat is dropped; two different rows
        on one id flag the run, since one of them cannot be stored."""
        kept: Dict[str, RegulatoryDocument] = {}
        for d in docs:
            fid = d.extra_meta["kda_file_id"]
            first = kept.get(fid)
            if first is None:
                kept[fid] = d
            elif (first.document_url, first.title) == (d.document_url, d.title):
                self._warnings.append("listed twice, kept once: %s %r" % (fid, d.title[:80]))
            else:
                self._warnings.append("coverage gap: file id %s on two rows, first kept, "
                                      "%r left out" % (fid, d.title[:80]))
        return list(kept.values())

    # ------------------------------------------------------------------ #
    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._sent, self._read = [], 0, 0
        page, url = self._filtered_page()
        docs = self._rows(page, url)
        # Any count is a reading of the site; a short one is the orchestrator's
        # completeness gate to judge. Zero rows under a present grid is a broken
        # read; rows left out with a coverage gap are not.
        if not self._read:
            raise RuntimeError("KDA %s: no rows in %s on %s -- the page changed shape"
                               % (self.listing, _GRID, url))
        docs = self._one_per_id(docs)
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta["hash_basis"])
        self.last_result = {
            "run": {"seed": self.seed_url, "filter": self.radio, "links": len(docs),
                    "unread": 0, "blocked_pages": 0, "weak_hashes": weak,
                    "requests": self._sent, "warnings": list(self._warnings)},
            # CompositeCrawler forwards gap warnings to the gate only from this key.
            "coverage_gaps": [w for w in self._warnings if "coverage gap" in w.lower()],
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("KDACrawler[%s] -> %d document(s), %d weak hash(es), %d "
                    "request(s), %.0fs", self.listing, len(docs), weak,
                    self._sent, time.time() - t0)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
