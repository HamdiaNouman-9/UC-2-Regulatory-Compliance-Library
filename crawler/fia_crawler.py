# -*- coding: utf-8 -*-
"""Federal Investigation Agency (FIA), Pakistan: www.fia.gov.pk.

Onboarded 2026-12-21 on branch feature/pakistan-regulators (user: "lets
onboard fia meanwhile", https://www.fia.gov.pk/fia-new/public/laws).

One instance reads ONE landing page of the site, named in
config/sources/fia.yml, the way the US topic crawlers read one landing page
each (OCC, HHS). The page is the umbrella folder, named by its own <h1>;
every box on it (`div.list4`: a heading over a list of links) is a
subfolder named by the box's own heading, found at run time. A box the site
adds tomorrow is a subfolder tomorrow, with no change here or in the
config (user, 2026-12-21: "if there's an additional section on the main
page it is added"). Boxes the config names under `skip_boxes` are counted
and left out.

  Federal Investigation Agency (FIA)
    |- Laws, SOP & Rules                 /fia-new/public/laws
    |    |- Laws                          14 files + the FIA Act page
    |    |    |- FIA Act, 1974            its text a page row; its schedule
    |    |                                of offences, 37 PDFs, filed here
    |    |- Standing Order Procedures (SOPs)   13
    |    |- SRO                           1
    |    |- Rules                         10
    |- Information (RTI Act 2017)        /fia-new/public/infoact2019
         |- Public Information Officer under the Right of Access to
            Information Act, 2017         3 (the other boxes: skip_boxes)

Inside a box: every file it links is a row; a page of the site it links is
followed once (its text a page row when it has 200+ characters outside
links, its files in a folder named by its <h1>). Nothing below a box is
named anywhere.

section_path is the breadcrumb of the page a row was found on, exactly as
the site shows it (user, 2026-12-21): "Home > Public Information > Laws,
SOP & Rules" for the Laws page's rows, "Home > About Us > FIA Act, 1974"
for the Act page and its schedule. doc_path is the library tree above.

Titles (user, 2026-12-21: no ambiguous titles): the site's link text,
whitespace and stray punctuation tidied, an Act's name put back together
where the site split it ("Act, 2018 Offences punishable under the
Prevention of Smuggling of Migrant (...)" -> "Offences punishable under the
Prevention of Smuggling of Migrant Act, 2018 (...)"); a generic or very
short title, or a short one that names no kind of document and no year,
carries its folder's label ("Anti Corruption Wing (SOP)", "Schedule of
Costs (RTI Act 2017)"); two rows with one doc_path take the file's own name
into the leaf. An all-capitals box heading of four letters or more is shown
in title case ("LAWS" -> "Laws", "SRO" stays), as the manual library
files them.

The config may also name a menu of the site to watch (`menu_check`): each
run reads it and warns about any item that no source reads and that is not
left out by name, so a new regulatory page elsewhere is seen the day it
appears.

Measured 2026-12-21: plain GET with a browser User-Agent, no challenge;
pages send Cache-Control: no-store; a HEAD on a file answers 200 with
Content-Length and Last-Modified, the file stamp. The certificate verifies
against Python's bundled list.
"""
from __future__ import annotations

import logging
import re
import time
from typing import Dict, Iterable, List, Optional, Tuple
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

REGULATOR = "Federal Investigation Agency (FIA)"
HOSTS = {"www.fia.gov.pk", "fia.gov.pk"}

#: A page of the site linked from a box is a row of its own above this many
#: characters of text outside links (the FIA Act page: about 16,000).
MIN_PROSE = 200
#: Waits between retries of a page that answers 503.
_503_WAITS = (45, 120, 300)
TIMEOUT = 60.0

_BOX_SEL = "div.list4"
#: A box's heading: p.heading on the Laws page, a "#" link's text on the
#: RTI page.
_BOX_HEAD_SEL = "p.heading, a[href='#'] > span"
_CRUMB_SEL = "nav.fia-crumbs"
_PAGE_SEL = "main#main div.fia-content"
_MENU_SEL = "li.fia-nav__item"
#: Site-wide blocks inside the content area: the "The Agency / Wings /
#: Services and information" link panels the template repeats on every page.
_FURNITURE_HEADS = {"the agency", "wings", "services and information"}
_FILE_CTYPES = ("pdf", "officedocument", "msword", "ms-excel", "octet-stream",
                "zip", "rar", "image/")
_GENERIC = re.compile(r"^(here|click\s*here|download|view|open|pdf|link|read\s*more|"
                      r"more|file|document|details?|attachment|notification|circular|"
                      r"order|n/?a)\s*[.:!-]*$", re.I)


def _text(el) -> str:
    """Display text, pipe-free -- " | " is doc_path's separator in the
    workbook, so a pipe in a title reads back as an extra folder."""
    if el is None:
        return ""
    return _WS.sub(" ", el.get_text(" ", strip=True)).replace("|", "/").strip()


def _norm(s: str) -> str:
    return _WS.sub(" ", (s or "").strip().lower())


def _visible_text(html: str) -> str:
    soup = BeautifulSoup(html, PARSER)
    for bad in soup(["script", "style", "noscript"]):
        bad.decompose()
    return _WS.sub(" ", soup.get_text(" ", strip=True)).strip()


def _clear(title: str, context: str) -> str:
    """A title that would not stand alone in a search result carries its
    context, the folder it sits in, in brackets."""
    t = title.strip()
    if context and (len(t) < 6 or _GENERIC.match(t)) and context.lower() not in t.lower():
        return "%s (%s)" % (t, context)
    return title


def _disambiguate(docs: List[RegulatoryDocument]) -> int:
    """Two rows with one doc_path and different URLs take the date, or when
    the dates do not tell them apart the file's own name, into the leaf and
    the title. Returns how many rows were renamed. (FIA dates nothing, so
    it is the file name.)"""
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


#: "Act, 2018 Offences punishable under the Prevention of Smuggling of
#: Migrant (XXVIII of 2018)." -- the site's own link text for two schedule
#: entries, with the Act's name split around the rest.
_FRONT_ACT = re.compile(r"^(Act|Ordinance),\s*(\d{4})\s+(.+?)\s*(\([^()]*\))?\s*(\.?)$")
#: Words that say what kind of document a title is. A short title with none
#: of these and no year ("Anti Corruption Wing", "Schedule of Costs") does
#: not stand alone and carries its folder's label.
_DOC_WORD = re.compile(r"\b(act|acts|ordinance|code|rules?|regulations?|sops?|s\.?\s*o\.?|"
                       r"policy|form|notification|sro|s\.r\.o|order|circular|report|law|laws|"
                       r"compendium|guide|guidelines|manual|schedule of offences)\b", re.I)
_YEAR = re.compile(r"\b(19|20)\d{2}\b")
_SHORT_WORDS = 6


def _tidy(title: str) -> str:
    """The site's link text with its slips tidied: a space before a comma,
    a stray letter of another script glued to the last word ("Anti
    Corruption Wing" + an Urdu alif), an Act's name split around the rest,
    doubled spaces."""
    t = _WS.sub(" ", title or "").strip()
    t = re.sub(r"\s+,", ",", t)
    t = re.sub(r"(?<=[A-Za-z)])[\u0600-\u06FF]$", "", t)
    m = _FRONT_ACT.match(t)
    if m:
        kind, year, rest, bracket, dot = m.groups()
        t = "%s %s, %s%s%s" % (rest, kind, year, (" " + bracket) if bracket else "", dot)
    return t.strip()


def _label(folder: str) -> str:
    """The short name a folder goes by: the text of its trailing brackets
    ("Standing Order Procedures (SOPs)" -> "SOP", "Information (RTI Act
    2017)" -> "RTI Act 2017"), or the folder itself."""
    m = re.search(r"\(([^()]+)\)\s*$", folder or "")
    if not m:
        return folder
    lab = m.group(1).strip()
    if re.fullmatch(r"[A-Z]{2,}s", lab):
        lab = lab[:-1]
    return lab


def _standalone(title: str, chain: List[str]) -> str:
    """No ambiguous titles: a generic or very short title, or a short one
    that names no kind of document and no year, carries the label of the
    nearest folder that has one (see _label)."""
    t = _clear(title, chain[-1] if chain else "")
    if t != title:
        return t
    words = len(title.split())
    if words <= _SHORT_WORDS and not _DOC_WORD.search(title) and not _YEAR.search(title):
        labels = [_label(f) for f in reversed(chain) if re.search(r"\([^()]+\)\s*$", f or "")]
        lab = labels[0] if labels else (chain[-1] if chain else "")
        if lab and lab.lower() not in title.lower():
            return "%s (%s)" % (title, lab)
    return title


def _folder_name(heading: str) -> str:
    """A box heading as a folder: an all-capitals heading of four letters
    or more in title case ("LAWS", "RULES"), three-letter acronyms kept
    ("SRO")."""
    h = _WS.sub(" ", heading).strip()
    if h.isupper() and len(h.replace(" ", "")) > 3:
        return h.title()
    return h


def _name_from_url(url: str) -> str:
    stem = unquote(urlsplit(url).path.rsplit("/", 1)[-1]).rsplit(".", 1)[0]
    return _WS.sub(" ", re.sub(r"[_\-]+", " ", stem)).strip()


def _is_file(url: str) -> bool:
    return _is_doc(url) or "/public/files/" in url.lower()


def _file_type(url: str) -> str:
    """The shared extension map, or the file's own extension when the map
    does not know it (the RTI officer notification is a .jpeg)."""
    t = _ext_type(url)
    ext = urlsplit(url).path.rsplit("/", 1)[-1]
    if t == "DOC" and "." in ext and not ext.lower().endswith((".doc", ".docx")):
        return ext.rsplit(".", 1)[-1].upper()
    return t


def _host(url: str) -> str:
    return urlsplit(url).netloc.lower()


class FederalInvestigationAgencyCrawler:
    """One landing page of www.fia.gov.pk; see the module docstring."""

    def __init__(self, seed_url: str,
                 #: Boxes counted and left out, by their heading as the site
                 #: shows it (case and spacing ignored).
                 skip_boxes: Iterable[str] = (),
                 #: Fewer rows than this is a broken page, not a quiet
                 #: regulator.
                 min_rows: int = 1,
                 #: {"label": menu label, "read": [urls], "left_out": [urls]}
                 menu_check: Optional[dict] = None,
                 source_system: Optional[str] = None):
        self.seed_url = seed_url
        self.skip = {_norm(b) for b in skip_boxes}
        self.min_rows = min_rows
        self.menu = menu_check or {}
        self.regulator = REGULATOR
        self.source_system = source_system or ""
        self.umbrella = ""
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
                logger.warning("FIA: network error on %s (%s); waiting %ds", url,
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
            logger.warning("FIA: HTTP 503 on %s; waiting %ds", url, pause)
            time.sleep(pause)
            r = self._request("GET", url)
        if r.status_code != 200:
            raise RuntimeError(
                "FIA page answered HTTP %d (%s) -- refusing to report an "
                "empty source. Do not retry in a loop." % (r.status_code, url))
        r.encoding = "utf-8"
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

    # ------------------------------------------------------------------ #
    def _read_crumb(self, soup: BeautifulSoup) -> str:
        """The page's own breadcrumb, as the site shows it (user,
        2026-12-21: section paths are what the site shows). The group
        heading and the library's folders are not part of it."""
        crumb = soup.select_one(_CRUMB_SEL)
        text = " > ".join(s.strip() for s in crumb.stripped_strings) if crumb else ""
        if not text:
            self._note("pages without a breadcrumb (section path left empty)")
            self._warnings.append("no breadcrumb (%s) on a page -- the page changed shape" % _CRUMB_SEL)
        return text

    def _path(self, folder: List[str], title: str) -> List[str]:
        return [self.regulator, self.umbrella] + folder + [title]

    def _category(self, folder: List[str]) -> str:
        """The box the row sits in (Laws, Standing Order Procedures (SOPs),
        SRO, Rules), as FBR files Acts, Rules, ... under Legal Resources; the
        umbrella only for a row filed directly under it."""
        return folder[0] if folder else self.umbrella

    def _file_doc(self, url: str, title: str, folder: List[str],
                  found_on: str, crumb: str) -> RegulatoryDocument:
        title = _standalone(_tidy(title), [self.umbrella] + folder)
        key, basis = self._stamp(url)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self._category(folder),
            title=title,
            document_url=url,
            source_page_url=found_on,
            file_type=_file_type(url),
            doc_path=self._path(folder, title),
            content_hash=content_key("%s|%s|%s" % (url, title, key)),
            extra_meta={"section_path": crumb,
                        "record_kind": "document",
                        "hash_basis": basis,
                        **({"file_stamp": key} if key else {})},
        )

    def _page_doc(self, url: str, title: str, frag: str, text: str,
                  folder: List[str], found_on: str, crumb: str) -> RegulatoryDocument:
        title = _standalone(_tidy(title), [self.umbrella] + folder)
        return RegulatoryDocument(
            regulator=self.regulator,
            source_system=self.source_system,
            category=self._category(folder),
            title=title,
            document_url=url,
            source_page_url=found_on,
            file_type="HTML",
            doc_path=self._path(folder, title),
            document_html=frag,
            content_hash=content_key(text),
            extra_meta={"section_path": crumb,
                        "content_text": text,
                        "record_kind": "page",
                        "content_hash_basis": "visible-text"},
        )

    # ------------------------------------------------------------------ #
    def _boxes(self, soup: BeautifulSoup) -> List[Tuple[str, Tag]]:
        """(heading as the site shows it, its link list) for every box, in
        page order. Every box is read unless the config skips it."""
        out: List[Tuple[str, Tag]] = []
        for box in soup.select(_BOX_SEL):
            head = box.select_one(_BOX_HEAD_SEL)
            ul = box.find("ul")
            heading = _text(head)
            if not heading or ul is None:
                self._note("boxes without a heading or a list")
                self._warnings.append("a box on %s has no heading or no list -- "
                                      "the page changed shape" % self.seed_url)
                continue
            if _norm(heading) in self.skip:
                self._note("boxes left out by the config")
                continue
            out.append((heading, ul))
        for name in self.skip - {_norm(_text(b.select_one(_BOX_HEAD_SEL)))
                                 for b in soup.select(_BOX_SEL)}:
            self._warnings.append("skip_boxes names %r, which is no longer on the "
                                  "page" % name)
        return out

    def _menu_check(self, soup: BeautifulSoup) -> None:
        """The menu the config names, against the pages the sources read and
        the items left out: anything else is a new page nobody reads."""
        label = _norm(self.menu.get("label", ""))
        if not label:
            return
        item = None
        for li in soup.select(_MENU_SEL):
            trig = li.find(["button", "a"])
            if trig is not None and _norm(_text(trig)) == label:
                item = li
                break
        if item is None:
            self._warnings.append("%s menu not found -- the header changed shape"
                                  % self.menu["label"])
            return
        read = {u.rstrip("/") for u in self.menu.get("read", [])}
        left = {u.rstrip("/") for u in self.menu.get("left_out", [])}
        for a in item.find_all("a", href=True):
            url = urljoin(self.seed_url, a["href"]).rstrip("/")
            if url in read:
                continue
            if url in left:
                self._note("menu items left out by the config")
                continue
            self._warnings.append("%s menu lists %r (%s), which no source reads"
                                  % (self.menu["label"], _text(a)[:60], url))

    def _page_block(self, soup: BeautifulSoup, url: str) -> Tag:
        block = soup.select_one(_PAGE_SEL)
        if block is None:
            raise RuntimeError("no page container (%s) on %s -- the page "
                               "changed shape" % (_PAGE_SEL, url))
        for h in block.find_all(["h2", "h3"]):
            if _norm(_text(h)) in _FURNITURE_HEADS:
                box = h.find_parent("section") or h.parent
                if box is not None and box is not block:
                    box.decompose()
        return block

    @staticmethod
    def _clean(block: Tag, url: str) -> Tuple[str, str]:
        """(body html, visible text) of the block, furniture removed."""
        for c in block.find_all(string=lambda s: isinstance(s, Comment)):
            c.extract()
        for el in block.find_all(["script", "style", "noscript", "button",
                                  "form", "iframe", "svg"]):
            el.decompose()
        for img in block.find_all("img"):
            if img.find_parent("a") is not None:
                img.replace_with(img.get("alt") or "Download")
            else:
                img.decompose()
        frag = absolutize_html("".join(str(c) for c in block.contents).strip(), url)
        return frag, _visible_text(frag)

    def _links(self, scope: Tag, page_url: str) -> List[Tuple[str, str, bool]]:
        """(url, title, is_file) of every link in the scope, page order,
        each once; off-site links are counted, not stored."""
        out, seen = [], set()
        for a in scope.find_all("a", href=True):
            href = a["href"].strip()
            if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
                continue
            url = urljoin(page_url, href)
            if _host(url) not in HOSTS:
                self._note("off-site links (not stored)")
                continue
            if url in seen:
                self._note("duplicate links")
                continue
            seen.add(url)
            t = _text(a) or _name_from_url(url)
            out.append((url, t, _is_file(url)))
        return out

    def _subpage(self, url: str, title: str, folder: List[str],
                 found_on: str) -> List[RegulatoryDocument]:
        """A page of the site linked from a box: its text as a row when it
        has 200+ characters outside links, its files in a folder named by
        its <h1>."""
        soup, final = self._get_soup(url)
        crumb = self._read_crumb(soup)
        block = self._page_block(soup, final)
        name = _tidy(_text(soup.find("h1")) or title)
        files = [(u, t) for u, t, f in self._links(block, final) if f]
        prose = len(_visible_text(str(block))) - sum(len(t) for _, t in files)
        docs: List[RegulatoryDocument] = []
        frag, text = self._clean(block, final)
        if prose >= MIN_PROSE:
            docs.append(self._page_doc(final, name, frag, text, folder, found_on, crumb))
        else:
            self._note("linked pages with no text of their own")
        for u, t in files:
            docs.append(self._file_doc(u, t, folder + [name], final, crumb))
        self._note("linked pages followed")
        return docs

    def fetch_documents(self, limit: Optional[int] = None) -> List[RegulatoryDocument]:
        t0 = time.time()
        self._warnings, self._notes, self._sent = [], {}, 0
        soup, final = self._get_soup(self.seed_url)
        self.umbrella = _tidy(_text(soup.find("h1")))
        if not self.umbrella:
            raise RuntimeError("FIA: no <h1> on %s -- the page changed shape" % final)
        self.source_system = self.source_system or self.umbrella
        crumb = self._read_crumb(soup)
        self._menu_check(soup)
        boxes = self._boxes(soup)
        if not boxes:
            raise RuntimeError("FIA: no boxes on %s -- the page changed shape" % final)
        docs: List[RegulatoryDocument] = []
        for heading, ul in boxes:
            folder = [_folder_name(heading)]
            n0 = len(docs)
            for url, title, is_file in self._links(ul, final):
                if is_file:
                    docs.append(self._file_doc(url, title, folder, final, crumb))
                else:
                    docs.extend(self._subpage(url, title, folder, final))
            if len(docs) == n0:
                self._warnings.append("box %r on %s lists nothing" % (heading, final))
            self._note("boxes read")
        renamed = _disambiguate(docs)
        if renamed:
            self._notes["same-name rows told apart by date or file name"] = renamed
        if len(docs) < self.min_rows:
            raise RuntimeError(
                "FIA %s: %d rows, expected at least %d -- refusing to report a "
                "partial listing" % (final, len(docs), self.min_rows))
        weak = sum(1 for d in docs if "WEAK" in d.extra_meta.get("hash_basis", ""))
        self.last_result = {
            "run": {"seed": self.seed_url, "links": len(docs), "weak_hashes": weak,
                    "requests": self._sent,
                    "notes": dict(self._notes), "warnings": list(self._warnings)},
            "by_source": {self.source_system: len(docs)},
            "source": self.seed_url,
        }
        logger.info("FederalInvestigationAgencyCrawler[%s] -> %d document(s), "
                    "%d weak hash(es), %d request(s), %.0fs %s", self.umbrella,
                    len(docs), weak, self._sent, time.time() - t0, self._notes)
        docs = stamp_content_hashes(docs)
        return docs[:limit] if limit else docs
