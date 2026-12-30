# FIA (Federal Investigation Agency) onboarding

Branch `feature/pakistan-regulators`. Started 2026-12-21 on the user's word
("lets onboard fia meanwhile", https://www.fia.gov.pk/fia-new/public/laws).

## The site against the manual library

The manual library (screenshot, 2026-12-21) files FIA under three branches:
Laws, Acts and Ordinances > Laws (FIA Act 1974, Emigration Ordinance 1979,
Trafficking and Smuggling Acts, Anti-Money Laundering Act 2010, ...);
LAWS, SOP & RULES > Laws | Standing Order Procedures (SOPs) | SRO | RULES;
and Rules and Regulations > Laws, SRO and SOPs | SRO. The site today has one
page, "Laws, SOP & Rules" (breadcrumb Home > Public Information > Laws, SOP
& Rules), with the four groups of the second branch. The other two branches
are older arrangements of the same documents. The tree follows the site:

    Federal Investigation Agency (FIA) > Laws, SOP & Rules >
        Laws | Standing Order Procedures (SOPs) | SRO | Rules > title

| Group | Rows | Notes |
|---|---|---|
| Laws | 52 | 14 files; the FIA Act, 1974 page (/fia-new/public/act) as a page row (about 16,000 characters) with its schedule of offences, 37 PDFs, in a folder "FIA Act, 1974" |
| Standing Order Procedures (SOPs) | 13 | files |
| SRO | 1 | SRO 7(1)2014, merger of NARA with NADRA |
| Rules | 10 | files |

76 rows. Two schedule entries are the same files the Laws list links (the
Trafficking in Persons Act 2018 and Smuggling of Migrants Act 2018, English)
and are stored in both places, as the site shows them. The menu's "Law" item
(/law_) is the Law Wing's description page with no documents; not read.

## Access, measured 2026-12-21

Plain GET with a browser User-Agent: 200, no challenge, Apache. Pages send
Cache-Control: no-store and no ETag or Last-Modified. HEAD on a file: 200
with Content-Length and Last-Modified (the file stamp). The certificate
verifies against Python's bundled list. Probe cost: 3 GETs and 2 HEADs.

## What was built

| File | Change |
|---|---|
| `crawler/fia_crawler.py` | new. One landing page per source (`seed_url`); see "Umbrella and subfolders" below. HEAD stamp per file; breadcrumb read from `nav.fia-crumbs`; title rules as for SBP, NAB, FBR, SECP plus the FIA ones below; row floor (`min_rows`). Copied from `crawler/nab_crawler.py`, not imported. |
| `config/sources/fia.yml` | new. Two `mode: custom` sources, one per landing page: "Laws, SOP & Rules" (with the menu check) and "Information (RTI Act 2017)" (with `skip_boxes`). |
| `config/change_signals.yml` | two `crawl` entries. |
| `config/countries.yml` | Pakistan gains "Federal Investigation Agency (FIA)". |
| `jobs/monitor_jobs.py` | `CRAWL_AS_SIGNAL` entry; `monitor_fia`. |
| `scheduler/scheduler.py` | import and two map entries for `monitor_fia`. |
| `config/scheduler.yml` | `monitor_fia`, `enabled: false`, Saturday 13:45. |
| `docs/fia_onboarding_2026-12-21.md` | this record. |

## Section paths (user, 2026-12-21)

"Section paths are what is shown on site": `section_path` is the breadcrumb
of the page a row was found on, read from `nav.fia-crumbs`, with nothing
appended. The 24 files of the SOPs, SRO and Rules groups and the 14 Laws
files: "Home > Public Information > Laws, SOP & Rules". The FIA Act page and
its 37 schedule files: "Home > About Us > FIA Act, 1974" (the first build
had given them the Laws page's trail with the folders added). `doc_path`
stays the library tree (... > Laws > FIA Act, 1974 > title), as the manual
library files it. A page with no breadcrumb leaves the field empty and warns.

## Offline test (cached pages, HEADs faked)

Laws 52, SOPs 13, SRO 1, Rules 10: 76 rows, 0 duplicate keys, no warnings,
section paths read from the site's breadcrumb.

## Export

    python -m tools.workbook export fia -o output/workbooks/fia.2.xlsx
    python -m tools.workbook export fia -o output/workbooks/fia.3.xlsx

3 page loads and about 80 HEADs per export, a minute or two.

## Umbrella and subfolders (user, 2026-12-21)

"Whatever comes under this link (e.g. SRO) becomes another subfolder within
the umbrella one; if there is an additional section on the main page it is
added", as the US regulators are built (one source per landing page). Each
source names only its landing page. The umbrella folder is the page's own
heading; every box on it (`div.list4`, heading `p.heading` or the box's
title link) becomes a subfolder, found at run time, so a box the site adds
later is read with no change to the crawler or the yml. Only boxes the yml
names in `skip_boxes` are left out; a skip name the page no longer has
warns. All-capitals headings are put in title case ("LAWS" -> "Laws"),
acronyms ("SRO") kept.

    FIA > Laws, SOP & Rules > Laws | Laws > FIA Act, 1974 |
          Standing Order Procedures (SOPs) | SRO | Rules > title
    FIA > Information (RTI Act 2017) > Public Information Officer under the
          Right of Access to Information Act, 2017 > title

`source_system` is the umbrella and `category` the box the row sits in
(user, 2026-12-21: "why isn't the category SROs, Rules etc?"), as FBR files
Acts, Rules, ... under Legal Resources: Laws 52 (the FIA Act page and its
schedule included), Standing Order Procedures (SOPs) 13, SRO 1, Rules 10;
the RTI rows take their box's heading. Exports fia and fia2 predate this
(category was the umbrella); keys and hashes do not change with it.

## Titles (user, 2026-12-21: no ambiguous titles)

The site's link text, tidied: a space before a comma, a stray Urdu letter
after the last English word, doubled spaces. Two schedule entries on the FIA
Act page split the Act's name around the rest ("Act, 2018 Offences
punishable under the Prevention of Smuggling of Migrant (XXVIII of 2018).");
the name is put back together ("Offences punishable under the Prevention of
Smuggling of Migrant Act, 2018 (XXVIII of 2018)."). A short title (six words
or fewer) that names no kind of document and no year carries its folder's
label: "Anti Corruption Wing (SOP)", "Inadmissible Passenger (SOP)",
"Issuance of Visa on Arrival (SOP)", "Central Crime Record Office (CCRO)
(SOP)", "Schedule of Costs (RTI Act 2017)". Generic titles ("click here",
"download") take the folder's name as before; two rows with one doc_path
take the file's name into the leaf.

## RTI page and the menu check (user, 2026-12-21)

Asked whether to include tenders and the RTI Act 2017: tenders out
(procurement notices, not regulation; NAB's were left out the same way);
RTI in. The site's "Information (RTI Act 2017)" page (/fia-new/public/
infoact2019, breadcrumb Home > Public Information > Information (RTI Act
2017)) does not hold the Act itself. It has four boxes; one is read:

| Box | Read? |
|---|---|
| Public Information Officer under the Right of Access to Information Act, 2017 | yes: RTI request form, schedule of costs, notification of the officer (a JPEG): 3 rows |
| FIA Employees Directory | no: staff lists by zone, personal data |
| Budgets, Salaries, Perks and Privileges | no: expenditure statements |
| Information/ Data related to Enquiries/ Cases | no: annual reports and bulletins |

The three left-out boxes are named in `skip_boxes` in fia.yml so they are
counted; any other box on the page is read. Source "Information (RTI Act
2017)", its own top folder under FIA, with a change signal.

Menu check: every run reads the site's "Public Information" menu and warns
about any item no source reads and that is not left out by name (press
releases and publications, news, gallery, tenders, important links, the
OPF link, the pensioner's guide). Tested: a "New Regulations" item added to
the cached menu produced the warning. A fixed set of entry pages is how
every listing works; the menu check is what catches a new page elsewhere.

Offline test after the umbrella and title changes (both sources read from
fia.yml): Laws, SOP & Rules 76 (Laws 15, Laws > FIA Act, 1974 37, SOPs 13,
SRO 1, Rules 10), RTI 3 = 79 rows, 0 duplicate keys, no warnings; 7 menu
items and 3 RTI boxes counted as left out. Section paths: "Home > Public
Information > Laws, SOP & Rules" 38, "Home > About Us > FIA Act, 1974" 38,
"Home > Public Information > Information (RTI Act 2017)" 3.

## Export 1 (user, 2026-12-21 09:43)

`output/workbooks/fia.xlsx`: 76 rows (Laws 52, SOPs 13, SRO 1, Rules 10),
`check` OK, every run-history row PASS. Two weak hashes, both on the site:
two schedule entries on the FIA Act page link files that answer HTTP 404
(files/act/13.pdf, National Registration Act 1973; files/act/27_2.pdf,
Prevention of Electronic Crime Ordinance). Their rows stay, hashed on url
and title, and say so. This export was made before the section-path fix, so
its section paths carry the appended folders, and it predates the umbrella
folders, the RTI source and the title rules; the next export (fia.2) is the
first of the stable pair.

## Exports 2 and 3 (2026-12-21 10:09 and 10:11)

`output/workbooks/fia.2.xlsx` and `fia.3.xlsx`, the first under the final
code: 79 rows each (Laws, SOP & Rules 76, Information (RTI Act 2017) 3),
`check` OK with 0 errors and 0 warnings, every run-history row PASS.
Diffed on (document_url, doc_path, title) and content_hash: none only on one
side, 0 hashes moved. Section paths 38 / 38 / 3 as in the offline test; the
two weak hashes are the two site 404s. Stable.

The user then exported twice more, to `fia.xlsx` (10:19, replacing export 1)
and `fia2.xlsx` (10:40); fia.2 and fia.3 are no longer on disk. Both: 79
rows, `check` OK, identical in every key and hash, inventory hash
1ec0f37c4a42 per run history, the same hash the Pakistan page shows. These
two are the stable pair kept.

## Exports after the category change (2026-12-21 11:16 and 11:20)

`fia.xlsx` and `fia2.xlsx` (user), re-exported after `category` became the
box: 79 rows each, `check` OK, identical in every key, hash, category and
section path; inventory hash 1ec0f37c4a42 as before. Categories: Laws 52,
Standing Order Procedures (SOPs) 13, SRO 1, Rules 10, the RTI box 3. These
are the stable pair; the Pakistan page is built from fia2 (version
1797834054-219f).

## Checklist

- [x] manual library shape compared with the site
- [x] access measured (no wall)
- [x] crawler built, offline-tested; rebuilt as umbrella + subfolders, titles made unambiguous
- [x] change signal, monitor job, disabled scheduler slot, countries.yml
- [x] first export checked (2026-12-21 09:43, 76 rows, OK); section paths fixed after it
- [x] exports 2 and 3 identical (79 rows, OK)
- [x] Pakistan artifact updated (version 1797834054-219f: SBP run 9, NAB nab.3, FBR fbr.3, FIA fia2, 12,622 rows)
- [ ] committed by the user
