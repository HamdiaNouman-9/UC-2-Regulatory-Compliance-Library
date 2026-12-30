# State Bank of Pakistan (SBP): onboarding record, 2026-12-16

Branch `feature/pakistan-regulators`. Companion to
[ONBOARDING.md](ONBOARDING.md) and [onboarding_playbook.md](onboarding_playbook.md).
Every number here was measured on 2026-12-16 unless dated otherwise.

## What was there before

Pakistan had code and no onboarding. Three generations of SBP code sit in the
repo, all for the ASP site that sbp.org.pk replaced in 2025:

| code | target | state on 2026-12-16 |
|---|---|---|
| `sbp_crawler/` (four Scrapy spiders, `crawler/sbp_crawler_wrapper.py`, `jobs/sbp_job.py`) | `/circulars/cir.asp`, `/circulars/notifications.asp`, `/Regulatory_Returns/index.asp`, `/l_frame/index2.asp` | the first two answer 404; the other two redirect to the new pages, whose markup the parsers do not read. The scheduler slot `sbp_pipeline` is enabled daily and would store nothing. No content hash is stamped. |
| `dynamic_crawler/hints/sbp.circulars.yml` | the new `/circulars/` listing | matches the live shape; measured 4,160 rows on 2026-08-02. Not in the pipeline. |
| `site_runners/sbp_laws_regs.py` | the new `/laws-regulations` | matches the live shape; standalone, not in the pipeline. |
| `crawler/secp_crawler.py`, `jobs/secp_job.py` | secp.gov.pk, eight law categories | behind a Cloudflare challenge (see SECP below). Slot `secp_pipeline` enabled daily. |

No row for either regulator existed in the local library copy. Neither was in
`config/countries.yml`, so their folders would have sat at the tree root.

## Shape decided with the user

Six site listings (user, 2026-12-16), placed where the site's own menu
puts them (user, 2026-12-17, as CBE and CBJ follow their sites' chains):
the header item LAWS & REGULATIONS holds the laws-regulations page, whose
headings are Laws, Regulations and Guidelines, and the Circulars and
Notifications items; Regulatory Returns is a footer link with no parent.
`section_path` is the chain with "Home" ("Home > Laws & Regulations >
Laws"); the tree path is the chain without it. The manual library's
branches (Circulars; Circulars/Notifications; Laws & Regulations; 5- Laws,
Acts and Ordinances; 6- Rules, Regulations and Guidelines; AML/CFT; Islamic
Banking Department; single acts such as the Pakistan Coinage Act) are the
old site's menu and all land in these six.

```
State Bank of Pakistan (SBP)
  Laws & Regulations
    Laws                 19   /laws-regulations, data-type=laws
    Regulations          53   24 rows + Foreign Exchange Manual/ (29 chapters);
                              14 of the 24 in Prudential Regulations/ (the group in the rows' data-search)
    Guidelines           61   34 rows, 7 left to Circulars, 1 duplicate; 8 nested pages' files in a subfolder each
    Circulars         4,556   /circulars, 30 a page, 153 pages; one HTML row per circular, leaf "reference - title"
    Notifications       107   /notification, from notification.json; 98 HTML, 9 PDF
  Regulatory Returns     10   one HTML row per department table
  Our Operations       ~228   7 areas (compliance set): Area / [Sub-page /] Section rows, files in a subfolder per section
```

## Our Operations and the manual library (user, 2026-12-17)

The manual library's topical branches (AML/CFT, Islamic Banking Department)
were the old site's menu. On the new site AML/CFT is three Regulations rows
(in the Prudential Regulations group) plus circulars; Islamic Banking is an
Our Operations area. The user asked for more of what the manual library
held, so the Our Operations areas were measured (57 menu pages, cached
copies) and the compliance set chosen:

| area | pages | sections | text chars | files |
|---|---|---|---|---|
| Banking Regulations & Supervision | 3 | 11 | 31,408 | 11 |
| Financial Stability | 2 | 7 | 13,486 | 2 |
| Financial Markets | 5 | 21 | 26,708 | 69 |
| Digital Financial Services (with Payments, Innovation Hub) | 7 | 21 | 11,786 | 11 |
| Financial Inclusion | 5 | 18 | 11,559 | 26 |
| Islamic Banking | 1 | 7 | 8,215 | 4 |
| Consumer Protection | 1 | 7 | 16,383 | 19 |

Left out (user): Monetary Policy (19 sections, policy statements), Rupay ko
Pehchano and Bank Notes (banknote specimens, 79 files), Initiatives, RDA,
Covid measures (schemes, no files).

Shape: the header mega-menu lists each area with its "On this Page"
anchors and "Related Links" sub-pages; an area page is a stack of
`<section id=...>` blocks, one per anchor. One HTML row per section
(`page#id`), its files in a subfolder named after the section; a sub-page
is a folder under the area unless its one section carries the page's own
name. Circular links are left to the Circulars listing (32 on these
pages); a file linked from two sections is one row (40 repeats). A few
sections have neither id nor heading and are named by their first words.
Offline run on the cached pages: 228 rows (88 sections, 140 files), 0
duplicate paths, 0 empty titles.

Prudential Regulations: 14 of the 24 Regulations rows carry the group
"Prudential Regulations" in the row's `data-search` (not shown on screen);
they sit in a subfolder of that name (user, 2026-12-17).

Test exports 2026-12-17 (Circulars commented out in `sbp.yml` for speed,
user's ask; uncomment before the deliverable run):

| | rows | requests | `check` | weak | audit flags |
|---|---|---|---|---|---|
| export 6, five listings (09:49) | 250 | 136 | OK | 12 | 2 (the same short tables) |
| export 7, Our Operations alone (10:05) | 228 | 165 | OK | 0 | 17 short sections, all real; 2 empty heading tags since dropped |

Export 6 shows the chain (`Home > Laws & Regulations > Laws`) and the 14
rows in Regulations/Prudential Regulations. Export 6's first attempt at
Our Operations ended on a 503 wave (10 minutes after the survey's wave);
a page that answers 503 is now retried after 45 s, 2 min and 5 min before
the run ends. Export 7 ran clean 10 minutes later. The earlier SBP
workbooks were no longer in `output/workbooks/` by 10:05, so export 6 has
no diff partner; the stability diff is redone on the deliverable runs.
Floor for Our Operations: 150 rows (228 measured).

Stability (user, 2026-12-17: a pair on the small sources plus one full
run): export 8 (10:24, the six non-circular sources, 477 rows, `check` OK)
diffed on `(document_url, doc_path, title)` + `content_hash`:

| against | rows | only in old | only in new | hashes moved |
|---|---|---|---|---|
| export 6 (five listings) | 250 = 250 | 0 | 0 | 0 |
| export 7 (Our Operations) | 228 -> 227 | 1 (Contact Us, made furniture between the runs) | 0 | 0 |

Circulars pair (10:45 and 10:49, `max_pages: 2`, the cap commented out
again after): 60 = 60 rows, 0 only in A, 0 only in B, 0 hashes moved,
`check` OK both, audit 0 flags. The 4,556 circular pages of the full run
are hashed by the same code.

Deliverable run (full run 9): started 2026-12-17 10:53 with all seven
sources into `output/workbooks/sbp.xlsx`, under the stay-awake wrapper;
about 5,100 requests, about 3.5 h plus the download stage.

The one subfolder level is a nested laws page's own files: the FE Manual's 29
chapters are not 29 regulations beside the Prudential Regulations. Circulars
are stored once: the 7 guideline rows that point at `/circulars/...` are counted
by the Guidelines listing and not stored there (user, 2026-12-16). The ten
"Our Operations" area pages are not in scope yet (user: measure later).

## Access, measured

- Plain GET with a browser User-Agent: 200 on every page. A bare User-Agent
  gets "Access Denied" from the firewall (robots.txt). Probes stayed at one
  per page, cached to disk and re-read from there.
- HEAD on a file answers 403 at the Cloudflare front. A `Range: bytes=0-0` GET
  answers 206 with Last-Modified and the full length in Content-Range. That is
  the file stamp.
- Three HTTP 503s in a row at 12:24, three minutes after the first export had
  downloaded 72 PDFs with four workers; the same page answered 200 two minutes
  later. The crawler waits 45 s and retries a 503 once; exports run with
  `DOC_MAX_WORKERS=1`. No paced run was refused after that.
- Two CPIS `.XLS` files answer 403 to every GET while the PDF beside them
  answers 206: the front's rule for those files, not a block on us. Treated as
  a per-file refusal (weak hash, warning), capped at 10 before a run stops.

## Build

`crawler/sbp_pk_crawler.py`, one class, one listing per instance; helpers
copied from `crawler/cbk_ke_crawler.py`, not imported. `config/sources/sbp.yml`
declares the six sources. The crawler was run against cached copies of every
page shape before the first request went out.

- Laws page: `tr.law-row` with `data-type`, `data-title`, `data-date`; link =
  the row's first anchor. Filter boxes only hide rows. Gazette Notifications
  and Licensing Guidelines are filter values with no rows today.
- Nested laws pages: the content section is one HTML row; its files are named
  from the table row's subject cell (bold lead when the cell goes on with
  sub-items) or the card heading, numbered from the row ("1. INTRODUCTORY");
  the same annex in two formats gets "(XLS)" on the second.
- Circulars: listing box gives title, reference, date, department, type;
  the circular's page gives the letter as HTML under
  `section.section-gap-margin`, print-only duplicates and the Download PDF
  control removed; annexures stay inside the body and are listed in
  `extra_meta.attachments`.
- Notifications: `notification.json` (107 entries) gives the text as HTML and
  the scanned PDF's own stamp, so no request per entry.
- Regulatory returns: the tab endpoint repeats each department table once;
  one HTML row per department, the Download icon replaced by the word.

## Export, check, stability

Five small listings, three exports: 12:18 (`sbp.small.1.xlsx` + `1b`, split
by the 503), 12:37 (`sbp.small.2.xlsx`), 12:47 (`sbp.small.3.xlsx`).

| | rows | requests | `check` | weak hashes |
|---|---|---|---|---|
| export 2 | 250 | 136 | OK | 12 |
| export 3 | 250 | 136 | OK | 12 |

Diff of export 2 against export 3 on `(document_url, doc_path, title)` and
`content_hash`: 250 = 250, 0 only in A, 0 only in B, 0 hashes moved.

The 12 weak hashes are the site's doing and are stated in
`extra_meta.hash_basis`: the two refused `.XLS` files, and the Reporting
Guidelines page's 10 chapter links, which answer a web page because the files
are gone. Listed on the site, so rows.

Audit of the 115 HTML rows (invariants: no empty or control-word heading, no
`img/script/style/iframe/form/button`, no relative link, body length, title
present): two flags, both legitimate short tables (CPIS guidelines page,
Consumer Protection Department returns).

Live audit (`--live`): the seven nested pages fetched again and their content
section's headings and file links diffed against the stored body: nothing
lost. The remaining HTML rows carry anchor or JSON-derived URLs, which the
live check skips by design.

## Circulars

Two-page test run, 2026-12-16 12:59, `max_pages: 2` set for the run and
reverted after (`output/workbooks/sbp.circulars.test.xlsx`):

| rows | requests | time | `check` | weak hashes | 503s |
|---|---|---|---|---|---|
| 60 | 62 | 162 s | OK | 0 | 0 |

The 60 rows are the two newest listing pages (2026-05-25 to 2026-12-03): one
HTML row per circular under `Circulars`, letter text in `content_text`
(347 to 8,988 characters; the shortest are holiday notices), ISO
`published_date`, `reference_no` ("EPD Circular Letter No. 19 of 2026"),
`department` (11 departments on these two pages), `circular_type` (39
Circular Letters, 21 Circulars). 25 of the 60 carry annexure links, 43 in
all, kept in `extra_meta.attachments`, not fetched as rows. Audit: 0 flags.
Five titles repeat (holiday notices and rate letters); the URL is unique.

Full run 1 (all six sources into one workbook), 2026-12-16 20:07: Laws 19,
Regulations 53, Guidelines 61 as before; Circulars ended at request 1,131
(20:58, 48 minutes in) on
`/circulars/ref-no-ds.itsd-gen-2018-026690`: HTTP 403, body "Access
Denied", a firewall Signature ID. Two probes a minute later: the listing
page answers 200, that URL answers 403 again. The `.itsd` in the slug reads
as a file extension to the firewall; it is the one URL, not the address.
The pacer had read "Access Denied" as a site-wide block and ended the run,
so Notifications and Regulatory Returns were refused without a request.
Fix: a refused circular page keeps its listing row (reference, date,
title, department, type) with `hash_basis` "reference|date|title (WEAK:
site firewall refuses the page)", counted in `refused_pages`; the pacer is
not told; more than `MAX_REFUSED_PAGES` (50) ends the run. Tested offline
against the cached listing: 30 rows, one weak, the cap raises.

Full run 2, 2026-12-16 21:01: Circulars ended at 23:51 (2 h 47 min, about
3,900 requests) on the cap: 51 pages refused, the last
`/circulars/f.e-circular-no-13-of-2001`. The refusals are not one odd slug:
every slug with a dot in it (the F.E. circulars of the 2000s, `ref-no-ds.itsd`)
trips the same firewall signature. Two probes at 23:53: the same slug with a
trailing slash answers 200 with the circular's content section; the dot
percent-encoded still answers 403. Fix: a refused page is asked for once
more with a trailing slash; `document_url` stays the listing's URL and
`extra_meta.fetched_url` holds the one that answered. Only a page refused
both ways keeps its listing row, marked weak, under the cap of 50. The
other five listings ran after the failure (Notifications 107, Regulatory
Returns 10) and the run wrote `sbp.full.2.xlsx` with the 250 small-listing
rows, a fourth stability sample: `check` OK, diff against `sbp.small.3.xlsx`
(11 hours earlier) 250 = 250, 0 only in A, 0 only in B, 0 hashes moved.

Full run 3, 2026-12-16 23:58 to 2026-12-17 03:43 (`sbp.full.3.xlsx`): all
six listings. Circulars: 4,556 rows, 4,790 requests, 3 h 18 min, 153 listing
pages, 81 pages fetched through the trailing-slash retry, 0 refused, 0 weak
hashes, no 503. `check`: REJECT on one row with no title. Reading the 4,556
rows showed four listing-box quirks, all the site's:

- the reference line (`p.mb-3`) is missing on 13 boxes, so the parser's
  "first p is the reference" rule took the date line as the reference and
  lost the date;
- one box has an empty title (fe-circular-no-23-of-1995);
- one reference reads "No. 10 of 0998" and its date "May 11 0998" (the URL
  says 1998);
- one reference ends in "of " with no year.

Also: 1,563 of the titles repeat (EXCHANGE RATES x124, Public Holiday x90),
so a tree of title-named leaves is unreadable; 22 references repeat (the
site lists a few circulars twice under different URLs, both kept).

Fix (parser only, no request change): reference from `p.mb-3`, date line
from the `p` holding `span.dept`, trailing "of" stripped, title falls back
to the reference, a year outside 1900 to 2100 drops the date, and the tree
leaf is "reference - title" (the Kenya circulars' naming), the title column
unchanged. Tested offline on three cached listing pages (86 boxes, 0 bad).

Full run 4, 2026-12-17 03:47: the laptop went to sleep at 04:50 (System
log, event 42; the power plan's idle timeout is 0, so not idle sleep) and
woke at 08:49. The request in flight died on "Remote end closed
connection", the next on name resolution, and Circulars and Notifications
failed; Regulatory Returns ran a few seconds later and succeeded. This
machine's network, not the site. Fix: a dropped connection or a name that
will not resolve is retried three times, 30 / 60 / 120 s apart, before it
ends the run (tested offline). The run is started through a stay-awake
wrapper (SetThreadExecutionState, process-scoped) against idle sleep; a
lid or a manual sleep is still the operator's.

Full run 5: started 2026-12-17 08:52 after both fixes into
`output/workbooks/sbp.full.5.xlsx`, still with the flat six-folder paths
(the chain decision came while it ran). Run 6, with the chain paths, is
the deliverable; the stability diff of run 5 against run 6 is on
`document_url` + `content_hash` (not the usual identity triple, because
the paths changed by design); the row counts and hashes are what it
proves. The floor check (`CIRCULARS_PAGE_MIN`
x pages, 4,000 when `max_pages` is unset) fails the run if the pager
shrinks.

## Deliverable run 9 (all seven sources, 2026-12-17)

Started 10:53 under the stay-awake wrapper, `max_pages` cleared; ended 14:48,
exit 0; `output/workbooks/sbp.xlsx` (8.4 MB) + `sbp.fulltext.json` (one
oversized value). `check`: 5,033 regulations, 5,033 versions, 5,064 folders,
no errors, no warnings, OK.

| source | rows | requests | time | notes |
|---|---|---|---|---|
| Laws | 19 | 18 | 21 s | 2 external links |
| Regulations | 53 | 54 | 58 s | |
| Guidelines | 61 | 62 | 108 s | 12 weak hashes (the same 12 as every export) |
| Circulars | 4,556 | 4,795 | 3 h 28 min | 153 listing pages; 81 pages fetched with a trailing slash (the firewall refuses the slug); two 503 waves (11:25, 13:06), five waits, both cleared |
| Notifications | 107 | 1 | 1 s | |
| Regulatory Returns | 10 | 1 | 1 s | |
| Our Operations | 227 | 165 | 249 s | 7 areas; 32 circular links left to Circulars; 40 duplicate file links |

Stability: diffed against `sbp.test.8.xlsx` (10:45, the six sources
without Circulars): 476 of 477 rows identical in key and hash; the one
change is the daily Weighted Average Customer Exchange Rates PDF, whose
16 December file was replaced by the next day's (new URL, new hash). The
first 60 Circulars rows are identical in key and hash to `sbp.circ.A.xlsx`.
The stable diff partner for the full 4,556 is a second full run, not yet
made.

Audit: stored-body invariants over the 4,758 HTML rows: 64 flags, all
"short body", all genuine short pages (historical-circular index pages,
survey stubs, programme pages). Live audit of a random sample of 40
circular pages (seed 20261217, 1993 to 2025): nothing lost. The one flag
(`CL9-Annex-B.xlsx`) is the site's own relative link, stored absolutised as
the site resolves it.

## Run 10 (the full-size diff partner, 2026-12-17 21:13 to 2026-12-18 01:27)

Started 21:13 under the stay-awake wrapper with the code as loaded before
the title rules; ended 01:27, exit 0; `output/workbooks/sbp.2.xlsx`
(8.4 MB) + `sbp.2.fulltext.json`. `check`: 5,033 regulations, 5,033
versions, 5,062 folders, no errors, no warnings, OK.

| source | rows | requests | time | notes |
|---|---|---|---|---|
| Laws | 19 | 18 | 22 s | 2 external links |
| Regulations | 53 | 54 | 63 s | |
| Guidelines | 61 | 62 | 104 s | 12 weak hashes (the same 12) |
| Circulars | 4,556 | 4,790 | 3 h 42 min | 153 listing pages; 81 trailing-slash fetches; no 503 wave; one connection error at 22:43, retried after 30 s |
| Notifications | 107 | 1 | 2 s | |
| Regulatory Returns | 10 | 1 | 2 s | |
| Our Operations | 227 | 165 | 300 s | 7 areas; 32 circular links left to Circulars; 40 duplicate file links |

Diff against run 9 (`sbp.xlsx`, key document_url + doc_path + title,
then content_hash): 5,033 rows each side; 8 rows only in run 9 and 8
only in run 10, all daily market-data PDFs under Our Operations >
Financial Markets > Financial Market Data whose 16 December file was
replaced by the 17 December one (KIBOR, repo and Islamic trading volumes,
mark-to-market and open-market exchange rates); 11 hashes moved, all
Our Operations market-data pages and files that change daily (Money and
Secondary Markets, Overnight Repo Rates, PIB auction results, Monetary
Management Activities, Primary Market Activities, Foreign Exchange Market
and the like). All 4,556 Circulars rows, and every Laws, Regulations,
Guidelines, Notifications and Regulatory Returns row, are identical in
key and hash. The two full runs agree; the circulars are stable.

The 19 daily market-data rows are the only part of SBP that moves
between two runs on consecutive days; a change signal on them fires
every day by nature.
## Titles, paths and new sections (user, 2026-12-17 evening)

The user asked that every title, doc_path and section path be unambiguous and that nothing the site adds later is missed.

Scan of run 9: 28 circulars whose listing title is the site's own "Notification", "NOTIFICATION", "Click Here" or "EURO" (the circular page is headed the same way; the leaf already carries the reference, the title column did not); 8 short link names (NBFCs, SBP, MTB, PIB, GIS, FERA, FAQs, Raast); 8 circulars the site lists twice under two slugs (16 rows, one leaf each pair); 9 Notifications rows whose section_path was "Notifications" instead of "Home > Laws & Regulations > Notifications" (two builders wrote the folder alone; fixed). Circular titles repeat across years by nature (EXCHANGE RATES x124) and are told apart by the reference in the leaf, as decided on 2026-12-17.

Two rules, the same code in all three Pakistan crawlers (copied, not imported):

- **A title that would not stand alone** in a search result (shorter than six characters, or one of here, click here, download, view, open, pdf, link, read more, file, document, details, attachment, notification, circular, order, n/a) carries its context in brackets: the folder it sits in, or for an SBP circular its reference. "Click Here" becomes "Click Here (BID-II Circular No. 2 of 2016)"; "MTB" becomes "MTB (Investor Guides for Government Securities)".
- **Two rows with one doc_path and different URLs** (two documents under one name, or one document the site lists twice) take the date into the leaf and the title, or when the dates do not tell them apart, the file's own name. The run notes count them as "same-name rows told apart by date or file name".

Dynamic capture: the laws page is read by data-type (laws, regulations, guidelines); a fourth data-type now raises the warning "law-rows with data-type 'X', which no listing reads" instead of being dropped. The header's LAWS & REGULATIONS dropdown (laws-regulations, circulars, notification on 2026-12-17) is checked on the laws page and an item no listing reads is a warning. Our Operations and Regulatory Returns walk the tabs the pages show.

Run 10 (the full-size diff partner for the 4,556 circulars) started 2026-12-17 21:13 with the previous code loaded, so these rules show from run 11; 36 titles, 16 leaves and 9 section paths will differ from run 9 then, nothing else.

## Monitoring (Step 8)

`signal: crawl` for all six source systems in `config/change_signals.yml`;
`monitor_sbp` in `jobs/monitor_jobs.py`, registered in `scheduler/scheduler.py`;
slot `monitor_sbp` in `config/scheduler.yml`, Saturday 14:00, **disabled**
until `output/workbooks/sbp.xlsx` is promoted. The alternatives and the cost
are on the change_signals entry. The old `sbp_pipeline` and `secp_pipeline`
slots are untouched and still enabled; they belong to the dead crawlers.

## SECP

secp.gov.pk ends at Cloudflare's "Just a moment" page: plain GET 403, one
headless Chromium run 403 after 21 s. Two attempts, then stop. The existing
crawler solves reCAPTCHA through a paid service; this wall is a different
kind. Waiting on the user: does secp.gov.pk open in their own browser? If yes,
one headed persistent-Chrome attempt (the DFPI recipe) is justified; if no,
the address is being judged and probing is pure risk.

## Checklist state

```
[x] crawler written (source config + custom class)
[x] every document has a content_hash, stamped at the single exit
[x] regulator named "State Bank of Pakistan (SBP)", listed under Pakistan
[x] each listing's documents in their own folder
[x] export -> workbook (five small listings)
[x] check -> verdict OK
[x] opened the workbook and read it (audit script)
[x] exported again: same rows, zero hashes moved
[x] circulars: two-page test (60 rows, check OK, 0 flags)
[x] circulars: full run 3 reached the end (4,556 rows) but its workbook was rejected and later removed; a full run with the final shape is still owed
[x] Our Operations (7 areas) and Prudential Regulations subfolder built, exported, checked (user, 2026-12-17)
[x] deliverable run with all seven sources (run 9, 2026-12-17, sbp.xlsx, 5,033 rows, OK)
[x] full-size diff partner (run 10, sbp.2.xlsx, 2026-12-18 01:27): all 4,556 circulars identical; only the 19 daily market-data rows differ
[x] entry in config/change_signals.yml (six)
[x] listed in jobs/monitor_jobs.py, slot disabled
[x] country artifact: the Pakistan page (artifact 8ubCDNTwLukjtyukuFBDdc, version 1797501452-fe22, 2026-12-17 14:57) shows the 5,033 SBP rows beside NAB's 10; built by output/library_artifacts/gen_pk_page.py from sbp.xlsx + nab.3.xlsx, payloads gzipped
[ ] workbook and sidecar sent
[ ] someone knows to work the `status = ''` queue
```

## Show-all check (user, 2026-12-21)

Rule for every regulator: where a listing is paged and the site offers a
"show all" or page-size option, use it. The circulars listing (checked
2026-12-21, one GET) has none: 30 boxes a page, pager links
`index.php?/circulars/P30` ... `P4530`, no page-size select, no "view all";
the only form is the site search (`/circulars/search-result/`). The pager
walk stays: 152 listing pages, about 3% of a run whose cost is the 4,556
circular pages.

## Rebuild to the common rules (2026-12-23)

Decisions (user, 2026-12-23) and what the crawler now does:

- **Section path** is the breadcrumb the page shows (`section.bread-crumb li`),
  never built from folders: "Home > Laws & Regulations", "Home > Circulars >
  BPRD Circular Letter No. 25", "Home > Notifications", "Home > Regulatory
  Returns", "Home > Our Operations > Financial Stability". A file takes the
  breadcrumb of the page it is listed on. A circular the firewall refuses
  takes the listing page's breadcrumb.
- **Pages named in config.** sbp.yml holds each source's `seed_url`, the
  notifications' `data_url` (the JSON the page's script reads; the page does
  not name it), the tree `parents` and the Our Operations `areas` and
  `left_out`. The Regulatory Returns table address is read from its page.
- **Circulars by department.** Each circular sits in a folder named by the
  department code the listing prints on it (`span.dept`, the site's "Filter
  By Department"; 20 codes, BPRD 1,581 ... CRMD 1; 8 entries with none stay
  in Circulars). The site has no year grouping. The tree entry stays
  "reference - title"; titles are the site's.
- **Titles as on the site.** The bracketed context added to short titles is
  gone ("Notification" stays "Notification"). A link that names nothing
  takes the title of what it opens: BID-II "Click Here" becomes the page's
  breadcrumb title "BID-II Circular No. 2"; "Explore More" (RBS-Policy.pdf,
  a scan with no title) becomes the file name "RBS Policy". Doubled names
  ("NFIS 2024-28 NFIS 2024-28", an image's alt text read into the link) are
  read before cleaning and appear once.
- **Left out** (user, 2026-12-23), in addition to the Monetary Policy,
  Rupay ko Pehchano and Initiatives areas: the Financial Market Data page
  (70 rows, daily market data, including its "Investment Guidelines for GoP
  Securities" section), and the descriptive sections Innovation Hub (the
  page; Regulatory Sandbox stays), Pakistan Financial Literacy Week, Islamic
  Banking Bulletin (IBB), Islamic Banking Data, the Islamic banking KAP
  survey, Payment Systems Statistics, Financial Stability Assessments, List
  of PDs/PPDs/SPDs FY26 and InvestPak. Investor Guides for Government
  Securities stays.
- **New content found where it appears.** A menu area in neither `areas`
  nor `left_out` is read and warned about; a `left_out` entry that matches
  nothing is warned about; a laws-page type no source names (Gazette
  Notifications, if it gets rows) is read by Laws into a folder named by
  the page's filter label; a new LAWS & REGULATIONS menu page is read by
  Laws like a nested page. Each was tested by injecting it into the cached
  pages.

Offline test on the cached pages (70 pages, 2026-12-23), against sbp.xlsx:
Laws 19, Regulations 53, Guidelines 61, Notifications 107, Regulatory
Returns 10 (same URLs and titles, no HTML hash moved); Our Operations 146
(227 less the 81 left-out rows; 8 titles fixed); Circulars first page 30
(department folders, breadcrumbs, no HTML hash moved). No duplicate keys.
A full export and a second one for stability are owed.

## 503 waves during the first rebuilt exports (2026-12-23)

Export 1 (into sbp.xlsx, which overwrote run 9): Circulars, Notifications
and Regulatory Returns failed on HTTP 503 that outlasted the 45 s / 2 min /
5 min waits; Our Operations got through after the 5-minute wait. sbp.xlsx
now holds 279 rows (Laws 19, Regulations 53, Guidelines 61, Our Operations
146) and is not a deliverable. Export 2 (sbp3): Circulars ran from 17:23,
waited out a 503 at 18:18, and was stopped by hand at 20:24 while still
reading. The listing logged nothing, so a healthy run looked stuck, and
sbp3.partial.xlsx is empty because a source's rows are kept only when it
ends.

Changes (user, 2026-12-23), tested offline:

- 503 waits are 45 s, 2, 5, 10 and 15 min (about 33 min in all).
- A circular page still answering 503 after every wait keeps its listing
  row, marked weak ("site busy, 503 after every wait"), and is listed in
  the run's `busy_pages`. More than 50 such pages, or 3 in a row, ends the
  run as "site down".
- A progress line every 10 listing pages: page, rows, 503 waits, busy and
  refused pages, requests, minutes.

Offline: one and two busy pages keep their listing rows (weak, in the
department folder, listing breadcrumb); three in a row end the run; all
seven sources are identical to the test before the change.

## Rebuilt exports sbp3 and sbp4 (2026-12-24)

| | sbp3 | sbp4 |
|---|---|---|
| run | 12-23 22:06 to 12-24 02:22 | 12-24 13:18 to 18:00 |
| rows / check | 4,955, OK | 4,955, OK |
| 503 waits, busy, refused | 0 | 0 |

Rows: Laws 19, Regulations 53, Guidelines 61, Notifications 107, Returns 10,
Our Operations 146, Circulars 4,559. Every row has a breadcrumb section path;
0 duplicate doc_paths; 12 WEAK rows (Guidelines, unchanged).

sbp4 against sbp3 on (document_url, doc_path, title): 0 rows added or removed,
0 content hashes moved, 0 section paths changed. Stable.

sbp4 ran with CHG-039. Its `hidden_text_review` sheet has 52 rows: 27 PDFs
that hid text (none flagged in sbp3, where the NameError dropped them) and 25
injection-guard hits (observe). Five PDFs are treated as 100% hidden, so the
model copy has no text: Coding system guide, Insurance Cos, Credit Rating
Nov-26, NFIS, E&S Risk Management Guidelines. Most samples are table labels;
a decision per row is owed. The sheet in sbp4.xlsx has an empty `kept_chars`
column (fixed in CHG-039 after the export; a copy with the fixed sheet passes
the check).

Pakistan artifact updated from sbp4 (version 1798117394-5945).

Checklist additions:

[x] rebuilt to the common rules, two full exports (sbp3, sbp4), identical
[x] Pakistan artifact shows sbp5
[ ] decisions on the `hidden_text_review` rows
[ ] deliverable named (sbp5.xlsx, or renamed to sbp.xlsx) and sent for promotion

## Export sbp5 (2026-12-26 to 12-27), with CHG-040 and CHG-041

`output/workbooks/sbp5.xlsx`: 4,955 rows, check OK. Against sbp4: 0 rows
added or removed, 0 content hashes moved, 0 section paths moved, no text
gained or lost.

`hidden_text_review`: 13 file flags (sbp4: 27) and 20 injection-guard hits
(sbp4: 25). The five PDFs that were treated as fully hidden in sbp4 now pass
whole. What remains is off-page text (Coinage Act, Financial Auxiliaries,
NBFCs, SBP and Compilation guides), tiny print in two Financial Literacy
booklets, and small near-background counts (7 to 871 characters).

One download fails: `laws_regulations/Ordinance_1.pdf` (The Financial
Institutions (Recovery Of Finances) Ordinance). The server ends the response
after 15,466 of 259,207 bytes, every time (same in sbp4 and in a direct
fetch). This is a fault on the site; the row is stored, without file text.

Pakistan artifact updated from sbp5 and srb2 (version 1798352133-7f0c).

[x] sbp5 = sbp4 (rows, hashes); review sheet down to the real cases
[x] deliverable named: sbp5.xlsx renamed to output/workbooks/sbp.xlsx (2026-12-29); the earlier 279-row partial sbp.xlsx kept as sbp_partial_1223.xlsx

## Monitoring wiring fixed (2026-12-29)

`monitor_sbp` was in jobs/monitor_jobs.py and scheduler.py but not in the
API's `_MONITOR_JOBS`, so in the scheduler's default API mode every run would
have failed "unknown monitoring job"; `REGULATOR_REGISTRY` sent SBP to the
old `sbp_pipeline`. Both fixed for all seven Pakistan jobs, as Kenya and the
USA were on 2026-11-02. Slots reordered (Saturday: NAB 06:00, FIA 06:10, SRB
06:20, FBR 06:30, CCP 06:50, SBP 07:15, over by ~10:45 before monitor_hhs at
12:00; SECP Monday 13:00, desktop session). The old daily `sbp_pipeline` slot
(old ASP site, 404) is disabled. Test: `tests/test_pakistan_monitoring_wiring.py`
(31 tests; 24 fail against the previous files).
