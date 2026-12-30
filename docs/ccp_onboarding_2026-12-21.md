# CCP (Competition Commission of Pakistan) onboarding

Branch `feature/pakistan-regulators`. Started 2026-12-21 on the user's word
("lets onboard https://www.cc.gov.pk/ for these tabs: Act, Rules,
Regulations, Notification, Guidelines"); widened the same day to
everything under the THE LAW menu, and whatever is added there later (see
"Whole THE LAW menu" below).

## The site against the manual library

The manual library files CCP under three branches: Legislation (Early
Competition Law in Pakistan, The Competition Act 2010, Rules, Amendments,
Guidelines); Laws (MRTPO Laws, Competition Act 2010, Commission's Mandate,
Rules, Regulations, Notifications); and Rules, Regulation and Guidelines
(Notifications, Amendments, Guidelines, Decisions and Opinions, Advocacy).
The site today has one menu, THE LAW: MRTPO Law, Competition Act 2010,
Commission's Mandate, Rules, Regulations, Notifications, Guidelines. The
five pages asked for are the sources; MRTPO Law and Commission's Mandate are
left out by name. The tree follows the site:

    Competition Commission of Pakistan (CCP) > The Law >
        Competition Act, 2010 | Rules | Regulations > <heading> |
        Notifications > <heading> | Guidelines > title

| Page | Rows | Notes |
|---|---|---|
| Competition Act, 2010 (/home/func_comp_act) | 2 | the page's own text (about 6,300 characters), the Act PDF |
| Rules (/home/rules_new) | 6 | one table |
| Regulations (/home/regulations) | 16 | 8 headings: Merger Control, General Enforcement, Leniency, Conduct of Business, Service, Expenditure & Investment, Reward Payment to Informants, Duties and Responsibilities of Registrar, Exemption |
| Notifications (/home/notifications) | 46 | 7 headings: Service Regulations 12, Merger Regulations 9, General Enforcement Regulations 7, Leniency Regulations 3, Conduct of Business 2, Exemption Regulations 1, Miscelleanous 12 |
| Guidelines (/home/guidelines) | 12 | one table |

82 rows. Two Regulations rows (Conduct of Business, Gazetted and Amended)
link the same file; both are rows, as the site shows them.

## Access, measured 2026-12-21

Plain GET with a browser User-Agent: 200, no challenge, Apache. Pages send
Cache-Control: no-store, no ETag or Last-Modified. HEAD on a file: 200,
application/pdf, Content-Length and Last-Modified. No listing is paged and
no table is a DataTable: every row is in the page's HTML. Probe cost: the
home page, the five pages, 2 HEADs.

## What was built

| File | Change |
|---|---|
| `crawler/ccp_crawler.py` | new. One page per source (`seed_url`). Reads everything between the page-title band and the footer: h2 headings outside tables as subfolders, every table row (title cell, date cell, its file), files linked outside tables, site pages linked from the content (followed once; header-menu pages are their own section), the page's own text above 200 characters. Hidden blocks dropped. Header-menu check from config. HEAD stamp per file. Copied from `crawler/fia_crawler.py` and `crawler/nab_crawler.py`, not imported. |
| `config/sources/ccp.yml` | new. Five `mode: custom` sources; the THE LAW menu check on the Competition Act source. |
| `config/change_signals.yml` | five `crawl` entries. |
| `config/countries.yml` | Pakistan gains "Competition Commission of Pakistan (CCP)". |
| `jobs/monitor_jobs.py` | `CRAWL_AS_SIGNAL` entry; `monitor_ccp`. |
| `scheduler/scheduler.py` | import and two map entries for `monitor_ccp`. |
| `config/scheduler.yml` | `monitor_ccp`, `enabled: false`, Saturday 14:15. |
| `docs/ccp_onboarding_2026-12-21.md` | this record. |

## Rules applied

- Pages named in the config; nothing inside a page named in code; a new
  heading, row or file is read with no change.
- section_path is the page's breadcrumb (`ol.breadcrumb`): "THE LAW > RULES",
  "THE LAW > REGULATIONS", "THE LAW > NOTIFICATIONS", "THE LAW > GUIDELINES".
  The Competition Act page shows none: its two rows leave it empty.
- Titles: the row's title cell. Notifications under one heading share a
  title ("Amendments in Competition Commission (Service) Regulations,
  2007."), so each takes the date the site shows ("(08 May 2025)"). The Act
  page and the Act PDF share a name: "Competition Act, 2010 (page)" and
  "Competition Act, 2010 (PDF)". A short title naming no kind of document
  and no year would carry its folder (none today).
- Dates: "08 May 2025" is a published date; "Sep 2020" and "2020" give the
  year only; blank cells give none.
- Menu check: THE LAW items read or left out by name; a new item warns, and
  a left-out item the menu no longer lists warns.

## Offline test (cached pages, HEADs faked)

82 rows, 0 duplicate keys, no warnings; 2 menu items counted as left out.
Detection: a "Draft Guidelines" heading with a file added to the cached
Guidelines page became a subfolder and a row; an "Ordinances" item added
to the cached menu warned.

## Monitoring

`signal: crawl`. Nothing cheaper covers a new row: the pages give no
validator, and a HEAD sweep of stored files cannot see a new one. The crawl
is 5 page loads and about 80 HEADs, a minute or two.

## Export

    python -m tools.workbook export ccp -o output/workbooks/ccp.xlsx
    python -m tools.workbook export ccp -o output/workbooks/ccp2.xlsx

## Whole THE LAW menu (2026-12-21)

The user: everything under THE LAW, "and any that is later added under the
Law should be then also included". The five sources became one:

- `config/sources/ccp.yml`: one source, "The Law", `seed_url` the home
  page, `menu_label: "THE LAW"`, `min_rows: 65`, `left_out: []`. No page of
  the menu is named in the config any more.
- `crawler/ccp_crawler.py`: reads the THE LAW menu on every run; each item
  is a folder and the category, read as before. A new item is read on the
  next run; an item that gives no rows warns; a left-out URL the menu no
  longer lists warns; no menu ends the run. A page whose title band shows
  only "THE LAW" (MRTPO Law) takes its first heading as the page row's
  title.
- `config/change_signals.yml`: one `crawl` entry, source "The Law".
- Folder names are the menu's own: "Competition Act 2010" (was
  "Competition Act, 2010"), "MRTPO Law", "Commission's Mandate".

New rows: "Monopolies and Restrictive Trade Practices Ordinance, 1970"
(MRTPO Law, the page's text, section_path "THE LAW > MRTPO") and
"Commission's Mandate" (the page's text; the site's breadcrumb there is
"ABOUT CCP > COMMISSION's MANDATE", kept as shown). Neither page links a
file. Offline: 84 rows, 8 page loads, 0 duplicate keys, no warnings. An
"Ordinances" item added to the cached menu became a folder with its rows;
a stale left-out URL warned.

## Enforcement / Orders (2026-12-21)

The user asked whether the ENFORCEMENT / ORDERS menu belongs too. The
manual library's "Rules, Regulation and Guidelines" branch has "Decisions
and Opinions > Orders" (created, no data) and "Advocacy"; they match the
site's Orders and Policy Notes & Opinions. Key Concepts (explanatory
pages), Enquiry Reports, Mergers & Acquisitions and Exemption Certificates
have no match and are left out by URL. The four per-section order lists
(Sections 3, 4, 10, 39) are left out: Section 3's 21 orders and the
Appellate Bench's 7 (a page the menu no longer shows) are all in All Orders
By Commission. The site's own ADVOCACY menu (press releases, annual
reports, events, gallery) is not read.

Survey, 2026-12-21: four pages and one HEAD. All Orders: one page, 18
accordion folds by year (2026 to 2008, no 2023), 180 orders, each with
title, order date ("01- Dec- 2026"), nature of violation, a View page and a
PDF on appadminccp.cc.gov.pk (http, 301 to https, then Last-Modified and
length). Policy Notes & Opinions: three headings (Policy Notes 35,
Opinions 9, Comments 1), 45 PDFs. No paging, no show-all needed: every row
is in the HTML.

Built: a second source "Enforcement / Orders" in `ccp.yml` (`menu_label:
"ENFORCEMENT / ORDERS"`, `min_rows: 170`, eight `left_out` URLs); the
crawler reads nested menus from the raw markup, takes accordion fold titles
as subfolders, parses "01- Dec- 2026", accepts the PDF server; a second
change-signal entry. The Policy Notes page's intro (over 200 characters)
gives one HTML row for the page, as on every page with text.

Offline: 226 rows (All Orders 180 in 18 year folders, Policy Notes &
Opinions 46), 3 page loads, no warnings; both sources together 310 rows, 0
duplicate keys. A menu item added under ENFORCEMENT / ORDERS was read; a
new 2027 fold in All Orders became a folder with its order.

## Checklist

- [x] manual library shape compared with the site
- [x] access measured (no wall)
- [x] crawler built, offline-tested (82 rows), detection tested
- [x] whole THE LAW menu, items read at run time (84 rows offline)
- [x] change signal, monitor job, disabled scheduler slot, countries.yml
- [x] Enforcement / Orders source, offline-tested (226 rows)
- [ ] two exports identical (ccp.xlsx of 15:26 predates the menu rebuild;
      both to be exported again)
- [x] Pakistan artifact updated (version 1797927242-fb22)
- [ ] committed by the user

## Export 1 and the artifact (2026-12-22)

`ccp.xlsx` (2026-12-21 22:08): 310 rows (The Law 84, Enforcement / Orders
226), `check` OK (310 regulations, 310 versions, 361 folders), both sources
PASS, 0 weak hashes, 0 duplicate keys. 133 rows have no text (SKIP): 109
orders, 13 notifications, 5 policy notes, 3 regulations, 2 rules, the Act
PDF; three opened (Act 34 pp., Appellate Tribunal Rules 20 pp., order of
2026-12-01 41 pp.) are scans with no text layer. Added to the Pakistan
artifact, version 1797927242-fb22 (12,935 rows with sbp, Pakistan/nab,
fbr2, Pakistan/fia). Second export for stability pending.

## Page presentation and images (2026-12-22)

Every page the crawl visits (cached copies of the 11 pages) was checked
against the site as shown: no iframes, embeds, background images or
lazy-loaded images in the content; the only hidden elements are the tables'
"No matching records found" rows. The four page rows hold every image their
live pages show (MRTPO Law 2, Commission's Mandate 5: a heading icon, the
MRTPO illustration and the numbered badges 1-4, all decorative, no text).

The images were missing from the library artifact, not from the workbook:
the artifact's security policy loads no image from another host. The
Pakistan page generator (`output/library_artifacts/gen_pk_page.py`) now
draws each stored `<img>` from a data: URI, fetched once into
`output/library_artifacts/img_cache/`. The workbook keeps the site's image
URLs. Artifact version 1797952656-4835.

## Amendments: withdrawn by the site (2026-12-22)

The manual library has an Amendments folder; the site's menu does not. The
THE LAW menu's Amendments item is commented out of the header markup, but
/home/amendments still answers 200 (breadcrumb "THE LAW > AMENDMENTS"). Its
table has one row, "Amendments in the Competition (Service) Regulations,
2007" (`/assets/images/amendment/service_regulations_20_06_2013.pdf`),
hidden with `display:none`: a visitor sees an empty table. The document is
not listed anywhere else on the site (Notifications > Service Regulations
skips 20 June 2013).

Decision (user, 2026-12-22): left out. The site shows neither the page nor
the row, and pages are captured as the site presents them. The manual
library's Amendments content is covered by the "Amendments in ..." rows
under Notifications. If the site restores the menu item, the crawl reads it
on the next run with no change; if it only unhides the row, nothing in the
crawl sees it.

## Export 2: stable (2026-12-22)

`ccp2.xlsx` (2026-12-22 23:40): 310 rows, `check` OK (310 regulations, 310
versions, 361 folders), both sources PASS. Against `ccp.xlsx` (2026-12-21
22:08), keyed on (document_url, doc_path, title): 0 lost, 0 added, 0
duplicate keys, and no field differs on any row but ids and timestamps
(content_hash, category, section_path, file stamps all equal). Ready for
promotion.
