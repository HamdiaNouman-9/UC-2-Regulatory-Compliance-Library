# Federal Board of Revenue (FBR), Pakistan: onboarding record

Branch `feature/pakistan-regulators`, 2026-12-17. Third Pakistan regulator
after SBP and NAB. Read `docs/onboarding_playbook.md` first.

## What was there before

Nothing. No FBR code, config or workbook in the repository.

## The site today against the manual library

The manual library's FBR branch is **Legal Resources** with eight children:
Acts, Ordinance, Rules, SROs / Notifications, Orders / Circulars, Tax Forms,
Publication / Brochures, Taxpayers Audit. That is the site's own menu.
Measured on 2026-12-17 from one cached copy of each listing and a sample of
every kind of page below them:

| Child | On the site | Files |
|---|---|---|
| Acts | `/act-rules-ordinances/131226`, "Acts" group: 15 files + 4 category pages (Customs Act 23 versions, Sales Tax Act 20, Federal Excise Act 18, Finance Acts 21) | ~97 |
| Ordinance | same page, "Ordinance" group: Income Tax Ordinance 17, ICT (Tax on Services) 9, Assets Declaration 2, 15 files | ~43 |
| Rules | same page, "Rules" group: 9 category pages (Income Tax Rules 7, Sales Tax Rules 10, Recruitment Rules 8, ...) + 12 files | ~50 |
| SROs / Notifications | `/sros`: Inland Revenue (Income Tax 1,093, Sales Tax 1,535, Federal Excise 273), Customs (Active SROs Import 710, Export 35, Amending/Archived 1,982 of which ~750 repeat the Active lists), UNSC Resolution 27 | ~5,600 |
| Orders / Circulars | `/orders`: 11 tables (Income Tax Circulars 775, Jurisdiction Orders Income Tax 1,021, Sales Tax Circulars 165, Customs General Orders 162, seven of 1 to 19) | 2,188 |
| Tax Forms | not among the URLs given; the menu's Income Tax Return Form page (9 spreadsheets) and Withholding Tax Forms (3 category pages, 11 files). Added with the user's word. | 20 |
| Publication / Brochures | `/publications-brochures/131209`: ten publication sub-pages (Year Books 33, Tax Expenditure 7, Annual Performance 8, Biannual Reviews: 25 year pages, ...), Brochures (Income Tax 1, Customs 2, 4 files), Economic Survey 3 | ~110 |
| Taxpayers Audit | `/taxpayers-audit/131228`: Audit Policy 8, a judgment. Eight "NTNs of cases selected for audit" pages are lists of taxpayer numbers, **left out** (user, 2026-12-17) | 9 |

Every version of an act is its own file ("as amended up to 30.06.2026",
"... 2025", ...). The user chose everything, the site's chain as the folder
chain, the NTN lists out and Tax Forms in.

## Access

* Plain GET with a browser User-Agent: 200 on every page, no challenge, no
  cookie wall. `Cache-Control: private`; no ETag or Last-Modified on pages;
  a conditional GET answers 200. robots.txt 404. sitemap.xml has 500 URLs,
  every `lastmod` 2019-07-15.
* The SRO and Orders pages are empty HTML; their tables are DataTables fed
  by `POST /Home/LoadSROs` (`department=...`, server-side paging, 2,000
  rows answered in one page) and `POST /Home/ShowOrdersFiltered`
  (`CategoryID=<id>&Parent=true`, every year's rows at once). The crawler
  posts to those the way the page's own script does.
* Files sit on `download1.fbr.gov.pk` (`/Docs/`, `/SROs/`, `/sros/`,
  `/MediaManager/`). HEAD answers 200 with Content-Length, Last-Modified and
  ETag. `/Downloads/?id=N&Type=Docs|SROs` links are 301s to the same host.
* 178 of the 2,188 Orders rows link files the server does not serve (404,
  or an HTML answer on an extensionless name). They are rows; the download
  stage will report them.
* The Sales Tax SRO groupings page embeds a Google sheet; nothing to read
  but its disclaimer.

## Monitoring signal

| Signal | Measured | Verdict |
|---|---|---|
| crawl | about 110 requests (8 listings, ~70 sub-pages, 16 JSON posts), no file HEADs; a few minutes | **chosen**: the crawl is itself the cheap question |
| stored-inventory (HEAD per file) | works on download1.fbr.gov.pk, but 8,100 files at the pacer's 1.5 to 3.5 s is about six hours | no |
| page validators | none; conditional GET answers 200 | no |
| sitemap | lastmod frozen at 2019 | no |

## What was built

| File | Change |
|---|---|
| `crawler/fbr_crawler.py` | new. One class, `listing` kwarg (acts, ordinance, rules, sros, orders, tax-forms, publications, audit). Dynamic walk: a listing's links under their headings; site pages followed two levels down; files become rows under the page's name; JSON tables for the SRO and Orders pages; a page's own text is a row above 200 characters outside links and tables. Hash = url, title, reference, date, detail; no HEAD. |
| `config/sources/fbr.yml` | new. Eight `mode: custom` sources, one per Legal Resources child. |
| `config/change_signals.yml` | eight `crawl` entries with the measured alternatives. |
| `config/countries.yml` | Pakistan gains "Federal Board of Revenue (FBR)". |
| `jobs/monitor_jobs.py` | `CRAWL_AS_SIGNAL` entry; `monitor_fbr` / `_monitor_fbr_impl`. |
| `scheduler/scheduler.py` | import and two map entries for `monitor_fbr`. |
| `config/scheduler.yml` | `monitor_fbr`, `enabled: false`, Saturday 14:00. |
| `docs/fbr_onboarding_2026-12-17.md` | this record. |

Copied from `crawler/nab_crawler.py`, not imported; no other regulator's code
was touched.

## Offline parse test (cached pages and JSON, 2026-12-17)

4,591 rows from the cached subset (Sales Tax, Federal Excise and UNSC SRO
tables and five publication sub-pages were not cached): Acts 97, Ordinance
43, Rules 50, SROs 2,076 (Income Tax limited to its first 100), Orders
2,188, Tax Forms 20, Publications 108, Audit 9. No duplicate
(document_url, doc_path, title) key, no pipe in any path, every row hashed,
two page rows (the SRO groupings disclaimer, the Research and Analysis
page), 750 Active-list SROs stored once.

## Exports

### Export 1 (2026-12-17, landed 16:47)

`output/workbooks/fbr.xlsx`: 7,503 rows, `tools.workbook check` OK (0 errors, 0 warnings, every run-history row PASS).

| Source | Rows | Against the survey |
|---|---|---|
| Acts | 97 | as measured |
| Ordinance | 43 | as measured |
| Rules | 50 | as measured (12 of them are SRO files also in the SROs listing: a row in each place) |
| SROs / Notifications | 4,902 | Income Tax 1,093, Sales Tax 1,533, Federal Excise 273, UNSC 27, Customs 1,975 (Active Import 709, Export 34, Archived 1,232 after the active files were stored once) |
| Orders / Circulars | 2,188 | as measured, eleven tables |
| Tax Forms | 20 | as measured |
| Publication / Brochures | 194 | as measured |
| Taxpayers Audit | 9 | as measured |

File types: PDF 5,665, DOC 1,622, ZIP 199, XLS/XLSX 12, DOCX 3, HTML 2 (the two pages with text of their own). No duplicate `(document_url, doc_path, title)` key, no empty hash, no pipe in a title.

Three things the first export showed that the survey had not:

1. **581 rows titled by a date.** The Active SROs Import table nests, in each active SRO's "Amending SROs" cell, a small table of `SRO number | date`, where the date is the link to the amending SRO's file. The link walker took those links as rows titled by their link text ("Aug 13 2026"). Every one of those files but three is also a row of the Amending/Archived listing (the JSON table), with its full title, and the walker reached the nested link first, so the titled copy was dropped as a duplicate. Fixed in the crawler: a link in a nested row is not a row; it is appended to the active SRO's `detail` as "Amending SROs: 1349(l)2026 (Aug 13 2026); ...", which is in that row's hash, so a new amending SRO changes the active SRO's row. The amending files are rows of the archive listing with their titles. Offline re-test: Active rows 162 (Import 128, Export 34), none titled by a date, all dated, 64 with an amending list.
2. **Three off-site papers stored as rows.** The Research and Analysis page links sixteen papers, three of them on other sites (a university repository, a journal, an institute). The file test accepted any URL with a document extension. Fixed: a file row has to be on an fbr.gov.pk host; the three are counted under "off-site links (not stored)" like the page's other outside links.
3. **One URL with a CRLF inside it.** The site's own record for SRO 780(I)/2005 (Customs) has `...2005sro780.zip\r\n2005sro780.zip` as its file URL. Fixed: tab, CR and LF inside an href are dropped, as a browser drops them. The link is dead on the site either way; the row stays, with a stable hash.

Export 2 will therefore differ from export 1 by design in the SROs branch (the 581 date-titled rows gone, their archive copies present with titles, 3 nested files that are not in the archive gone) and by 4 rows elsewhere (3 off-site, 1 URL), before any change the site makes.

### Audit of export 1 against the live site (2026-12-17 17:20, 38 requests, one paced stream)

Every file link on the seven seed listings, the two Active SROs tables and 12 of the 55 sub-pages (random, seed 20261217): a row. Every row of the five LoadSROs tables and the eleven ShowOrdersFiltered tables: a row, by record id or by URL, except three documents the site uploaded after the export read those listings (upload stamps 13:12 and 14:12 on 2026-12-17: SRO 2394(I)/2026 and two jurisdiction orders). Income Tax now 1,094 rows live against 1,093 in the workbook; Jurisdiction Orders Income Tax 1,023 against 1,021. Nothing lost; the site adds documents daily, which is what the crawl signal is for. Script: `fbr_live_audit.py WB [sample]` (scratchpad).

### Export 2

_(pending: the user runs it; diff against export 1 with the changes above expected)_

## Export 2 (2026-12-20 22:22 to 00:54, the first under the final code)

Run on the user's word ("run and check fbr yourself") under the stay-awake
wrapper. `output/workbooks/fbr.2.xlsx`: 7,500 rows (Acts 97, Ordinance 43,
Rules 50, SROs 4,900, Orders 2,190, Tax Forms 20, Publications 191,
Taxpayers Audit 9), 92 requests in about two minutes of crawl, `check` OK
(7,500 regulations, 7,500 versions, 7,596 folders, no errors or warnings);
no menu warning. Notes: 19 off-site links not stored, 8 NTN pages left out,
178 duplicate file links, 6 same-name rows told apart.

Diff against export 1 (7,503 rows), every difference accounted for:

| rows | cause |
|---|---|
| 581 gone | titled by a date: the nested amending-SRO links of the Active tables, now folded into the active SRO's detail |
| 578 new | the same files as proper Amending/Archived SROs rows: in export 1 the date row had claimed the URL first and the archive row was dropped as a duplicate |
| 64 moved | Active SROs Import rows whose detail now lists their amending SROs (in the hash) |
| 66 + 66 | same-name rows renamed by the date-or-file-name rule (33 pairs) |
| 3 gone | off-site papers (now not rows) |
| 1 gone | the URL carrying a CRLF inside it (stripped) |
| 4 new | documents the site added since 17 December: SRO 2394(I)/2026, SRO 2371 under Customs, two jurisdiction orders |

Export 3 (2026-12-21 00:56 to 02:38, `fbr.3.xlsx`): 7,500 rows, `check` OK,
identical to export 2 in every key and hash (0 rows only on one side, 0
hashes moved). FBR is stable under the final code.

Pakistan artifact: rebuilt 2026-12-21 from sbp.xlsx, nab.3.xlsx and
fbr.3.xlsx by output/library_artifacts/gen_pk_page.py (12,543 rows,
4.9 MB; template gained FBR notes and shape sections and the SBP run 10
result), artifact 8ubCDNTwLukjtyukuFBDdc version 1797802747-63d1.

## Titles, paths and new sections (user, 2026-12-17 evening)

The user asked that every title, doc_path and section path be unambiguous (no "here", "click") and that nothing the site adds later is missed.

Scan of export 1: no generic title; 581 rows titled by a date (the amending SROs, fixed above); 21 Jurisdiction Orders sharing a title within one folder (11 pairs differ by date, 10 share one, the site uploaded two files under one notification number) and 8 such pairs elsewhere; every section_path equals the doc_path chain with "Home" in front of it; the "here" in three SRO titles is the SRO's own wording.

Two rules, the same code in all three Pakistan crawlers (copied, not imported):

- **A title that would not stand alone** in a search result (shorter than six characters, or one of here, click here, download, view, open, pdf, link, read more, file, document, details, attachment, notification, circular, order, n/a) carries its context in brackets: the folder it sits in, or for an SBP circular its reference. "Click Here" becomes "Click Here (BID-II Circular No. 2 of 2016)"; "MTB" becomes "MTB (Investor Guides for Government Securities)".
- **Two rows with one doc_path and different URLs** (two documents under one name, or one document the site lists twice) take the date into the leaf and the title, or when the dates do not tell them apart, the file's own name. The run notes count them as "same-name rows told apart by date or file name".

Dynamic capture: the walk below each of the eight listings follows every link the pages show, under the heading it sits under, with nothing named in advance (a new category page, a new group on /sros or /orders, a new year of SROs all arrive without a code change). What is named is the eight listings themselves, so the crawler now reads the home page's "Legal Resources" list once per listing run (seven items on 2026-12-17, all read) and warns "Legal Resources menu lists 'X', which no listing reads" when the site adds one. A page deeper than MAX_DEPTH is counted in the run notes ("page links below depth 2"), not followed silently.

## Rebuild to the common rules (user, 2026-12-21)

Checked against the rules every regulator follows. What changed:

- **Pages named in the config.** `config/sources/fbr.yml` names each
  source's page (`seed_url`, or `pages` for Tax Forms' two pages), the
  heading kept on the shared Acts/Ordinance/Rules page (`group`), the row
  floor (`min_rows`) and the pages not followed (`skip_pages`: the NTN
  lists, on Taxpayers Audit). The crawler holds no page list.
- **Section path = the site's breadcrumb.** Every FBR page shows one
  (`ol.breadcrumb`), measured 2026-12-21 on 11 sample pages: "Home >
  Acts/Ordinance/Rules", "Home > Finance Act", "Home > SROs > Customs",
  "Home > Orders > Circulars", "Home > Income Tax > Income Tax Return Form",
  "Home > FBR Year Books". It was built from the folders ("Home > Legal
  Resources > SROs / Notifications > Customs > ..."). A page with none
  leaves the field empty. The 16 JSON-fed pages (/Orders/.., /ShowSROs?..)
  are loaded once each for their breadcrumb (16 more requests).
- **Menu check once.** The home page's Legal Resources menu was read by all
  eight sources; now only by Acts (`menu_check`), with every item named as
  read or left out, and a stale exclusion warns. Tax Forms is not in that
  menu (added on the user's word).
- **No ambiguous titles.** Besides generic and very short titles, a title
  of six words or fewer that names no kind of document and no year carries
  its folder: "Capital Value Tax Deposits (Withholding Tax Forms)",
  "15 - Agreed Assessments (Income Tax Circulars)", "Baramdat Asaan Schemes
  (Brochures)".
- **Show-all** was already in use: the SRO and Orders JSON tables are asked
  for every row at once.
- No hidden blocks in the content area of any sample page.

Offline test (11 sample pages, the rest and the JSON stubbed): every
source builds from the yml, section paths come from the breadcrumbs, the
menu check is quiet on the real menu and warned on an injected "Customs
Tariff" item and a stale exclusion. Exports 1 to 3 predate this; two new
exports are needed. Doc paths, categories and hashes do not change except
for the relabelled titles.

## Checklist

- [x] manual library shape compared with the site
- [x] access measured (two probes, no wall)
- [x] shape decided with the user
- [x] crawler built, nothing unused in it
- [x] offline parse test
- [x] change signal measured and recorded
- [x] monitor job and disabled scheduler slot
- [x] countries.yml
- [x] first export checked and audited; export 2 (final code) checked and diffed, every difference explained (2026-12-17; three crawler fixes came out of it, see Exports)
- [x] second export stable (export 3 identical to export 2, 2026-12-21)
- [x] Pakistan artifact updated (version 1797802747-63d1, 2026-12-21)
- [x] rebuilt to the common rules 2026-12-21, offline-tested on samples
- [ ] two new exports identical
- [ ] Pakistan artifact rebuilt with them
- [ ] committed by the user

## Umbrella folder renamed (2026-12-22)

The umbrella folder is the home page box's own heading in full, "Legal
Resources / Publications" (user, 2026-12-22), not the manual library's
shorter "Legal Resources". The `umbrella` default in `crawler/fbr_crawler.py`
changed; section paths are untouched (the breadcrumbs never include it).
The export of 2026-12-21 20:23 (renamed fbr2.xlsx by the user) has the old
name; the next export has the new one, so the diff compares doc_path with
the umbrella normalised.

## Updates box (2026-12-22)

The home page's "Updates" button jumps to a box listing the five newest
documents, each a `/Downloads/?id=<record id>&Type=SROs|Docs` link that
redirects (301) to the file on download1.fbr.gov.pk; the id is the SROID or
DocumentID of the JSON tables. Against `fbr2.xlsx` (home page cached
2026-12-21 12:54): the three SROs were held (SRO 2375, 2388, 2394 of 2026);
Sales Tax General Orders No. 43 and 44 of 2026 were not: the Orders page's
Sales Tax General Orders table holds 12 orders and stops in 2023.

User's choice: warn and store. The SROs and Orders sources carry
`updates_check: {type: SROs | Docs}`: each run reads the box (one home page
load), compares its items with the source's rows by record id, and for an
item no table holds adds a warning and a row: filed under the source's
folder whose name the title carries (Inland Revenue > Sales Tax General
Orders), else "Updates"; section_path empty (the home page shows none);
URL the file the link redirects to. Items are remembered in
`output/cache/fbr/updates_<type>.json`, so a row stays after the item
leaves the box, until a table holds it. Offline test: held items pass;
STGO 43 and 44 become two rows with two warnings; kept when the box no
longer shows them; dropped from the box rows once a table holds one.

The monitoring signal stays `crawl`: the box is part of the crawl (two home
page loads, a HEAD per new item), not a replacement for it.

## Embedded Google Sheet (2026-12-22)

"Chronological and Subject Wise Grouping of ST SROs"
(/sales-tax-sros-groupings/153046, under SROs / Notifications > Inland
Revenue) shows a published Google Sheet in an iframe. The crawler removed
iframes, so the row held only the page's 321-character disclaimer. The
sheet has 16 tabs: "Final SROs Merged" (1,395 Sales Tax SROs: S.No, SRO No,
Subject, Subject (new), Nature, Date, Remarks, the SRO number linking the
PDF) and 15 filtered views of it (6 to 282 lines). 1,382 of its 1,388 links
are files the workbook already holds.

A re-read of all 66 site pages the crawl visits (2026-12-22) found no other
iframe and no other content left out: the Active SROs tables are stored as
rows; Recruitment Rules' short text repeats its file links; the Research
and Analysis Publication page's 19 off-site links are staff papers on
journal sites (its text is stored); the 2002-03 Quarterly Review page links
the 2001-02 file, stored once.

User's choice: each tab a subfolder under the page, holding one row, the
tab's table. The crawler reads the tab list from the sheet's pubhtml page
and each tab from `pubhtml/sheet?headers=false&gid=<id>`, which applies the
tab's filter; Google splits a long tab into tables of 200 rows and all are
read; links are unwrapped from Google's redirect (its per-load token would
otherwise move the hash). doc_path: ... > Chronological and Subject Wise
Grouping of ST SROs > <tab> > <tab>; section_path the page's breadcrumb;
record_kind "sheet tab"; hashed on the table's text. A tab added later is a
new subfolder without a code change; any other iframe in a content block is
a warning. The main tab's text is over Excel's cell limit, so the export
writes `fbr.fulltext.json` beside the workbook; the two travel together.

Offline test (cached page, tab list and 16 tabs): 16 tab rows, line counts
equal to the visible rows of the sheet's xlsx download plus title and
header (1,397 on the main tab); hashes unchanged with new Google tokens; an
injected tab became a subfolder; an injected YouTube iframe gave a warning.

### Sheet tab display (2026-12-23)

Export `fbr.xlsx` (2026-12-22 23:03): 7,520 rows, `check` OK; against the
17:43 export, none lost, 0 hashes moved, the 16 tab rows added. In the
library view each tab's title row (a cell Google merges across 7 columns)
showed squeezed into the first column. `_sheet_table` now keeps the merged
cell's `colspan` in the stored html; the tab's text lines, and so its hash,
are unchanged (offline: all 17 hashes identical to the 23:03 export). The
next export carries the merged title.

Stability, 2026-12-23: `fbr.xlsx` (12:04, the 23:03 export renamed by the
user to `fbr2.xlsx`): 7,520 rows each, `check` OK, every source PASS; none
lost or added, 0 content hashes moved. Only the 16 tabs' stored tables
differ (the title cell's `colspan`), plus the SRO 208(I)/2002 hidden-text
note that comes and goes between exports. Ready for promotion with its
`fbr.fulltext.json` sidecar beside it.
