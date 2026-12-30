# SECP (Securities and Exchange Commission of Pakistan) onboarding

Branch `feature/pakistan-regulators`. Started 2026-12-20 on the user's word
("we should start secp as well"), sections named by the user: Laws with
Acts, Ordinances, Rules, Regulations, Notifications, Directives, Guidelines,
Circulars. The manual library (screenshot, 2026-12-20) files SECP as
Pakistan > SECP > Laws > those eight headings; Drafts for discussion and
Others are in the manual tree and in the site's Laws menu but not in the
user's list.

## What was there before

`crawler/secp_crawler.py` (Playwright + a paid reCAPTCHA solver; lists the
same eight /laws/ URLs) and an enabled daily `secp_pipeline` slot in
`config/scheduler.yml`. Both target a wall the site no longer uses.
Replaced, not reused (copy the shape, never import).

## Access, measured

- 2026-12-16/17: plain GET and headless Chromium both end at Cloudflare's
  "Just a moment" interstitial (403). Two probes, then stop.
- 2026-12-20: the user confirmed the site opens in their browser "late".
  One headed persistent-Chrome probe (the DFPI recipe: profile directory,
  headless=False, automation flags removed, navigator.webdriver hidden,
  timezone Asia/Karachi) cleared the challenge on /laws/acts/ in 15 s and
  the second page in 5 s on the warm profile. Pages saved to the session
  scratchpad `secp_live/`.
- Whether the clearance cookie works outside the browser (plain requests
  with the profile's cookies and user agent) is the next measurement; it
  decides whether file downloads can leave the browser.

## Listing shape (from /laws/acts/, 2026-12-20)

WordPress with WordPress Download Manager 5.0.8. The listing is one
`table.table-downloads` with columns Date | Title | Download, every row in
the HTML (34 Acts rows; DataTables only sorts and pages client-side, no
ajax rows). Title cells carry no link; the Download link is
`/document/<slug>/?wpdmdl=<id>&refresh=<token>`, where `refresh` changes on
every page load and must be dropped from the stored URL (key = slug + id).
Breadcrumb "Home > Laws"; the Laws menu lists acts, ordinances, rules,
regulations, notifications, directives, guidelines, circulars, others and
drafts-for-discussion (with three children). The menu is the dynamic-
capture check: a Laws child that no listing reads is warned about.

Survey session 2 (2026-12-20 23:02, ten pages, 4 s apart): on four of the
ten pages the challenge reported "Verification successful" and then the
origin did not answer within the 120 s wait ("it opens late"); the next
page then loaded in seconds on the held clearance. So a page that stays on
the interstitial is retried, not given a longer wait. Pages read: Ordinances
4 rows, no pager; Regulations 20 rows in the DOM with a 13-page pager (about
250 rows); Directives 20 rows in the DOM with a 3-page pager. Each listing
has its own page template (page-wpdmacts, page-wpdmordinance,
page-wpdmregulations, page-wpdmdirectives, page-wpdmpage for the
enforcement orders page) and a length menu up to "All", i.e. the DataTable
is client-side (theme script secp-datatables.js) and trims the DOM to the
current page. The full row set is in the raw HTML, so the crawler reads the
response body (browser request context or requests with the clearance
cookie), never the rendered DOM. Regulations also carries a date-range
picker (press_daterange), a filter, not a paging device.

Session 3 (23:17): a fetch() from inside a cleared page, and Playwright's
request context, both get the no-JavaScript challenge page ("Enable
JavaScript and cookies to continue"), and plain requests with the profile's
cf_clearance cookie get it too. Each page navigation passes a fresh
JavaScript challenge in 3 to 5 s rather than reusing a clearance, so only
full-page navigations get through: listings by goto, files by goto with a
download handler. The DOM trim is undone by choosing "All" in the table's
length menu before reading the page, which costs no request. Rules,
Notifications, Circulars and Others stayed on "Waiting for www.secp.gov.pk
to respond" through four 30 s attempts and a 120 s one: the origin builds
those large tables slowly, so a long single wait (up to five minutes) is
the right shape, not a quick retry. Session 3 confirmed it: Regulations
and Acts, which cleared in seconds in session 2, timed out through four
attempts, and Guidelines cleared on the fourth; retries only queue more
slow requests at the origin. /laws/ itself redirects to the Acts page, and
Acts is paged at 20 like the others (the 34-row capture of session 1 was
taken before the table script ran).

Session 4 (23:41 to 00:05): one long wait per page, "All" chosen in the
length menu, then the DOM read. Every listing answered on the first attempt
in 145 to 151 s whatever its size, and one file (a 124 KB circular PDF)
took 144 s through a download handler on navigation. The constant 145 s is
the origin's response time for an uncached request, not a challenge delay:
the quick loads of sessions 1 and 2 were Cloudflare cache hits on pages
opened shortly before.

| listing | rows | years |
|---|---|---|
| Acts | 34 | 1974-2026 |
| Ordinances | 4 | 1969-2018 |
| Rules | 78 | 1971-2026 |
| Regulations | 257 | 2008-2026 |
| Notifications | 1,161 | 1986-2026 |
| Directives | 51 | 2014-2025 |
| Guidelines | 52 | 2002-2025 |
| Circulars | 124 | 1999-2026 |

1,761 rows, 1,714 distinct download ids (47 documents sit in two sections,
mostly SROs in Rules and Notifications); every row has a dd/mm/yyyy date
and exactly one link, all on www.secp.gov.pk; no row links a page. Ten
Notifications titles carry mis-encoded punctuation. The breadcrumb reads
Home > Laws > <listing> on every page, so section_path is read, not built.

Files: at 145 s a request, the 1,714 files are 69 hours one at a time per
run. Whether four tabs at once each still take 145 s (origin latency, so
parallel downloads are fine) or serialise is not yet measured; the test
script is in the scratchpad (secp_parallel.py). The row design (listing
metadata only, or file bytes too) is the user's call and waits on that
number.

## Enforcement orders (user, 2026-12-21: "in")

The user's second link is one of 22 per-law pages under Enforcement >
Orders Issued Under (side menu `li.page_item` children of
/enforcement/orders/), each the same Date | Title | Download table;
breadcrumb Home > Enforcement > Orders Issued Under > Orders Issued Under
<law>. The crawler reads the side menu each run and follows every child, so
a new law needs no config change. Tree: SECP > Enforcement > Orders Issued
Under > <law>. Survey session 5 (2026-12-21 00:12 to 01:08): the landing
redirects to the Stock Exchanges Act page (answered in 5 s, cached); every
one of the 21 law pages answered on the first attempt in 141 to 154 s.

| law page | rows |
|---|---|
| Companies Act 2017 | 3,931 |
| Companies Ordinance 1984 | 1,646 |
| Insurance Ordinance 2000 | 323 |
| SECP Act 1997 | 319 |
| Securities Ordinance 1969 | 316 |
| Securities Act 2015 | 289 |
| Brokers and Agents Rules 2001 | 179 |
| Anti-Money Laundering Act 2010 | 142 |
| the other 13 | 1 to 17 each, 74 together |

7,219 rows, every one dated with one link; 258 same-name rows told apart
by date or slug (orders against one company issued more than once). With
Laws, SECP is 8,980 rows. Floor for the orders listing: 5,800.

Some titles carry Windows-1252 punctuation mis-declared as UTF-8 (shown as
replacement characters); normalise before storing.

The user's second link, `/enforcement/orders/stock-exchanges-...-act-2012/`,
is the same table shape under Enforcement > Orders (one row). Whether
Enforcement orders are a section to read is an open question for the user.

## Build (2026-12-21)

`crawler/secp_crawler.py` rewritten (class
SecuritiesExchangeCommissionPakistanCrawler, one listing per instance, nine
listings: the eight Laws pages and `orders`). Copied from the NAB crawler's
shape and the DFPI browser recipe; nothing imported from either. What it
does per run: a headed persistent Chrome (profile `~/.cache/secp_profile`),
each page a navigation waited out on the interstitial for up to 300 s and
asked a second time at most, "All" chosen in the table's length menu, the
Date | Title | Download rows read, the breadcrumb banner read as
section_path, the Laws side menu checked against the eight listings and the
five items the user left out (a new item warns), the orders landing's side
menu followed to every law page (a new law is read, not warned about).
A row is a file: document_url without the refresh token, published_date
from dd/mm/yyyy, file_type PDF (the Download Manager serves PDFs; one was
fetched and checked, the rest are not fetched), hash url|title|date with
hash_basis saying so, download_id in extra_meta. Title rules as for SBP,
NAB and FBR: generic or short titles carry the folder, same-leaf rows take
the date or slug, pipes become slashes, the site's mis-encoded character
becomes a dash or a quote (counted). Row floors at about four fifths of the
measured counts refuse a partial listing.

Offline test (scratchpad secp_offline_test.py, the session 4 and 5 pages,
no network): the nine listings give 8,980 rows (Laws 1,761, orders 7,219), 0 duplicate keys,
every row with a hash, a date and a section path; Notifications repairs 10
titles and tells 22 same-name rows apart, Regulations 17, Circulars 6.
Orders: the landing redirects to one law page, so its rows are read through
that page only; the side menu yields 21 law pages, 7,219 rows, 0 duplicate keys.

Files changed or added for SECP:
  crawler/secp_crawler.py (rewritten), config/sources/secp.yml (new),
  config/countries.yml (SECP under Pakistan), config/change_signals.yml
  (nine crawl entries), jobs/monitor_jobs.py (CRAWL_AS_SIGNAL entry,
  monitor_secp), config/scheduler.yml (monitor_secp slot disabled;
  secp_pipeline turned off: it drove the old class), scheduler/scheduler.py
  (monitor_secp mappings; the unused import of the old SECPCrawler
  removed), docs/secp_onboarding_2026-12-20.md. jobs/secp_job.py still
  names the old class and is dead with its slot; it goes with the old SBP
  code when the user decides.

Export command (a Chrome window opens for about 80 minutes; the laptop must
stay awake and unlocked):
  python -m tools.workbook export secp -o output/workbooks/secp.xlsx

## Checklist

[x] manual library shape read (screenshot)
[x] access measured: headed Chrome clears the wall
[x] all eight listings surveyed (1,761 rows, no sub-pages, one host)
[x] clearance outside the browser measured: none; everything by page navigation
[x] crawler `crawler/secp_crawler.py` (replacing the old file), `config/sources/secp.yml`, offline-tested on the cached pages
[ ] export, check, second export, diff, live audit
[x] file text: BLOCKED, Cloudflare refuses every file download outside the browser (see below)
[x] change signal, monitor job, scheduler slot disabled (old secp_pipeline off)
[ ] Pakistan artifact
[ ] user commits

## Rebuild to the common rules (2026-12-23)

Review of secp.xlsx (2026-12-21 14:41, 8,980 rows) against the rules every
regulator follows, and the changes made (user, 2026-12-23):

- **Section path:** every row already carried the page's breadcrumb banner
  (29 values). The fallback that built one from folders when a page had no
  banner (never used) now leaves it empty.
- **Titles:** the site's; the bracketed folder context for short titles
  (never applied) is removed. Same-name rows in one folder (146 groups,
  305 rows) take the date when it tells them apart, else the site's
  download number, "(ID 44848)", replacing the file slug (131 rows, 6 pairs
  of which shared the slug and still collided).
- **Sources:** two, one per landing page named in secp.yml (`seed_url`):
  Laws (/laws/) and Orders Issued Under (/enforcement/orders/). Each Laws
  side-menu item is a folder read at run time; `sections` lists the eight
  the config knows and `left_out` the Drafts and Others pages. A new menu
  item is read and warned about; a known one missing from the menu, or a
  stale left_out entry, is warned about. Rows keep their section in
  `category`; source_system is "Laws" or "Orders Issued Under"; the tree
  is unchanged. change_signals.yml has the two entries.

Offline test on the cached pages: 8,980 rows, the same URLs, tree and
content hashes as secp.xlsx; 127 titles change from slug to download-number
suffixes; no duplicate tree paths (6 before). Injected: an unknown menu
item is read (51 rows) and warned; a section removed from the menu is
warned; a page without its banner gives an empty section path. A new
export (headed Chrome, about 80 minutes) is owed, on the user's word.

## File downloads blocked (2026-12-24)

SECP's file text is not captured. Cloudflare refuses every file download
made outside the browser.

- **How it shows:** the crawl reads the listings through headed Chrome and
  stores one row per file, with its URL, title, date, section path and
  hash. The pipeline's text stage then downloads each file with a plain
  request (`_download_and_extract_pdf`). Cloudflare answers 403 every time.
  Each file is tried three times (about 7 s), and the row is kept with no
  text ("SKIP — nothing reached 200 chars").
- **Measured:**
    - In secp.xlsx (2026-12-21), the processing log shows 8,978 of
      8,980 rows skipped for want of text. The 2 rows with text are web
      pages, not files.
    - The export secp2 (started 2026-12-23 21:56) shows a 403 on every file
      from the start of the text stage. At document 4,733 after 16 h 20 min,
      none had downloaded.
- **Effect:**
    - Rows, titles, tree paths, section paths and change detection are
      complete, because they come from the crawl. The row hash is
      url|title|date and does not depend on the file.
    - Missing: the text of every SECP PDF. A change inside a file that
      keeps its URL, title and date is not detected (already stated by
      hash_basis).
- **Cost:** the text stage adds about 13 hours to an export (8,980 files,
  three refused attempts each) and returns nothing.
- **Not done:** fetching each file through the crawl's own Chrome session,
  the only route Cloudflare lets through. This would be a crawler change,
  to be decided by the user. Matches the earlier measurement: no clearance
  outside the browser (Checklist).
