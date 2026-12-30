# National Accountability Bureau (NAB), Pakistan: onboarding record, 2026-12-17

Branch `feature/pakistan-regulators`, beside the SBP onboarding
([sbp_onboarding_2026-12-16.md](sbp_onboarding_2026-12-16.md)). Companion to
[ONBOARDING.md](ONBOARDING.md) and [onboarding_playbook.md](onboarding_playbook.md).
Every number here was measured on 2026-12-17.

## What was there before

No NAB code, no rows, no entry in `config/countries.yml`. The manual library
holds an NAB branch, Public Information, with six children: Annual Report 2025,
NAB Quarterly UPDATE, Publication of Closed EBM Cases, Complaint Filing, Case
Studies, IMPORTANT DOCUMENTS. That branch is the menu of the old nab.gov.pk.

## The site today

nab.gov.pk is a WordPress/Elementor build from March 2025 (all 239 pages and
300 posts are dated from that month on). Against the manual library's branch:

| manual library child | on the site, 2026-12-17 |
|---|---|
| Annual Report 2025 | post under Public Information, PDF shown in a flipbook (152 MB, dated 2026-01-28). The "NAB Biennial Report 2023-24" link on Downloads redirects to this post. |
| NAB Quarterly UPDATE | gone |
| Publication of Closed EBM Cases | gone |
| Complaint Filing | `/complaints/`: instructions and specimen affidavit, English and Urdu, four PDFs |
| Case Studies | gone |
| IMPORTANT DOCUMENTS | gone as a page. `/downloads/` has the Mega Cases list (PDF) and the Contract Evaluation Form (.docx); `/nao/` has the ordinance summary and the updated NAO 1999 PDF |

Public Information itself lists two posts: Annual Report 2025 (2026-01-27) and
NAB Employees Service Rules 2025 (2025-04-11). Everything else on the site is
press releases (English and Urdu), regional office activity galleries and
procurement tenders (28 posts, paged).

Access: plain GET with a browser User-Agent answers 200 on every page; no
challenge. HEAD on a file answers 200 with Content-Length and Last-Modified
(seven files checked), so that is the file stamp.

**TLS.** The server sends its certificate without the intermediate ("GoGetSSL
RSA DV SSL CA 2"). Browsers and curl fetch the intermediate from the
certificate's AIA URL and verify; Python's bundled CA list cannot build the
chain and fails. The crawler module calls `truststore.inject_into_ssl()` at
import, which makes every TLS context in the process use the operating
system's certificate store. Verification is never switched off. The pipeline's
download stage runs in the same process, so it verifies the same way.

**Not read, on purpose.** The site's WordPress REST API (`/wp-json/`) is open.
Its media listing exposes complainants' own uploads (affidavits, identity
documents; several hundred files with random-prefixed names). The survey
skipped them, kept only an aggregate count and deleted the raw listing. The
crawler reads the four pages and the two post pages only, and only the files
those pages link. The exposure should be reported to the regulator.

## Monitoring signal

`crawl`, as for SBP, measured against the alternatives on 2026-12-17:

| signal | what it would see | cost | verdict |
|---|---|---|---|
| crawl | everything: new posts, new links, replaced files, page text | 6 page loads + 10 HEADs, about a minute | chosen |
| stored-inventory | a replaced file (HEAD answers 200 with Last-Modified, no ETag; a conditional GET answers 304) | 10 HEADs | blind to a new post or link; saves 6 requests |
| page headers | nothing: Cache-Control no-store, no ETag, no Last-Modified, conditional GET answers 200 in full | | none |
| RSS feed `/category/public-information/feed/` | a new Public Information post (one item per post, pubDate; ETag and Last-Modified on the feed) | 1 GET | blind to a replaced PDF and to the other three pages |
| sitemap `wp-sitemap.xml` | posts with lastmod; the pages part answers 404 | 2 GETs | same blind spots |
| REST API `/wp-json/` | posts and pages with modified dates | | not used: the media listing exposes complainants' uploads |

## Shape decided with the user

The four pages as the site shows them (user, 2026-12-17: "Four small
listings"); tenders and press releases left out. Each page is a top-level
page of the site, so each listing sits directly under the regulator;
`section_path` is "Home > <listing>".

```
National Accountability Bureau (NAB)
  Public Information   2   /public-information/, one row per post: the PDF the
                           post's flipbook shows, titled and dated as the post
  Complaints           4   /complaints/, one row per PDF
  NAO                  2   /nao/, the ordinance page (HTML) + the NAO 1999 PDF
  Downloads            2   /downloads/, Mega Cases + Contract Evaluation Form
```

The Contract Evaluation Form is linked from Public Information too; it is
stored once, under Downloads (the SBP precedent: a row stored by the listing
whose page it belongs to, counted by the other in its run notes).

## What was built

| file | what |
|---|---|
| `crawler/nab_crawler.py` | `NationalAccountabilityBureauCrawler(listing)`, one instance per listing. Pages parsed from `div[data-elementor-type='wp-page']`; the post grid from `div.xpro-post-grid-item`, every page of it through the widget's Next link (`nav.xpro-elementor-post-pagination a.next`, measured on /tenders/); a post's document from the PDF Poster block's `data-attributes` JSON. Every file a page links is a row; a page's own text is a row when it holds 200 characters beyond its link names (user, 2026-12-17 13:10: pager and prose rule added so nothing is fixed by name). Pacer, 503 waits (45 s / 2 min / 5 min), network retries and the row floors copied from the SBP crawler. |
| `config/sources/nab.yml` | four `mode: custom` sources |
| `config/change_signals.yml` | four `crawl` entries, alternatives stated |
| `config/countries.yml` | Pakistan gains "National Accountability Bureau (NAB)" |
| `jobs/monitor_jobs.py`, `scheduler/scheduler.py`, `config/scheduler.yml` | `monitor_nab`, Saturday 13:30, slot **disabled** |

Offline test against the cached pages (stamps faked): 10 rows, titles as the
site names them, 6 page loads. Live export left to the user:

```
python -m tools.workbook export nab -o output/workbooks/nab.xlsx
python -m tools.workbook check output/workbooks/nab.xlsx
```

The first export downloads the 152 MB Annual Report once for the text stage.

## First export (user, 2026-12-17 12:25)

`output/workbooks/nab.xlsx`, 2 min 20 s end to end. `check` verdict OK: 10
regulations, 10 versions, 16 folders, no errors or warnings. Every file row
carries a real stamp (Last-Modified and length), 0 weak hashes. The NAO page
row holds 2,047 visible characters; against the cached live page the only
words not stored are "Loading Viewer", the flipbook placeholder. Dates: the
two Public Information rows carry the grid's dates (2026-01-27, 2025-04-11);
the file rows have none on the page, their Last-Modified sits in
`extra_meta.file_stamp`.

Text stage: eight rows yielded text (the Service Rules 42,739 characters,
Mega Cases 43,927, the forms and instructions 518 to 9,458, the NAO page
2,047). Two yielded none: the updated NAO 1999 PDF is a scan (49 pages, one
image each, no text layer; checked with pypdf), and the 152 MB Annual Report
gave nothing in 112 s. Both need OCR, which this machine does not have
(tesseract missing, PyMuPDF blocked by Smart App Control). The rows, hashes
and change detection are unaffected; the text is the analysis side's concern.

**Second export (user, 12:43) `nab.2.xlsx`:** `check` OK, 10 rows. Diff
against the first on `(document_url, doc_path, title)` and `content_hash`:
10 = 10 rows, 0 only in either, 0 hashes moved, every file stamp identical,
0 weak. Stable.

**Third export (user, 13:23) `nab.3.xlsx`**, after the grid pager and the prose rule were added: `check` OK, 10 = 10 against both earlier exports, 0 hashes moved, stamps identical. The two changes altered nothing on today's site, as intended.

## Title rules (user, 2026-12-17 evening)

The user asked that every title, doc_path and section path be unambiguous. Scan of the third export: all ten titles are the site's own names, no generic ones, every section_path equals the doc_path chain with "Home" in front. The two rules were still copied in, so a later post or file named "here" or listed twice is handled the same way as on SBP and FBR:

Two rules, the same code in all three Pakistan crawlers (copied, not imported):

- **A title that would not stand alone** in a search result (shorter than six characters, or one of here, click here, download, view, open, pdf, link, read more, file, document, details, attachment, notification, circular, order, n/a) carries its context in brackets: the folder it sits in, or for an SBP circular its reference. "Click Here" becomes "Click Here (BID-II Circular No. 2 of 2016)"; "MTB" becomes "MTB (Investor Guides for Government Securities)".
- **Two rows with one doc_path and different URLs** (two documents under one name, or one document the site lists twice) take the date into the leaf and the title, or when the dates do not tell them apart, the file's own name. The run notes count them as "same-name rows told apart by date or file name".

## Rebuild to the common rules (user, 2026-12-21)

Checked against the rules every regulator follows (pages named in the
config, everything under them found at run time, section path as the site
shows it, no ambiguous titles). Found on the live site (5 page GETs, the 3
post pages, 1 redirect check):

- The NAO page's text ("Salient features of the NAO", "Why", "How", "What
  do you get in return") sits in blocks Elementor hides on every device
  (`elementor-hidden-desktop/-tablet/-mobile`); no visitor sees it. The
  crawler stored it as a page row titled "SALIENT FEATURES OF THE NAO".
- The NAO page shows the ordinance in a viewer, file
  `Updated_NAO_1999_Sept24-2.pdf`; the crawler read viewers on posts only
  and stored just the button's file, `Updated_NAO_1999_Sept24.pdf`.
- Links from a page to another page of the site were counted, not
  followed. Downloads links "NAB Biennial Report 2023-24"; that address
  answers 301 to the Annual Report 2025 post, so no document was lost, but
  a new linked page would have been.
- No header-menu check. Header menu: Home, About us, NAO, Gallery,
  Achievements, Leadership, Complaints, Press Release, Contact us.
- The Downloads page is not in the menu and no page links it; it is read
  by its address.
- No page shows a breadcrumb. section_path is now left empty (user,
  2026-12-21: "if the site doesn't have a section path don't make it up";
  it was "Home > <page>", built from the folder). The crawler reads a
  breadcrumb if a page gains one. The Downloads page is reached by address
  only; no page links it.

Rebuilt `crawler/nab_crawler.py` (same class name) and `config/sources/
nab.yml`: each source names its page (`seed_url`, `source_system`,
`min_rows`); every page is read for its post grid (every page of it), its
viewers, its files, its linked site pages (followed once; a header-menu
item is its own section; a redirected page is named by the page it
reaches; `skip_pages` leaves out the online complaint form) and its own
prose; blocks hidden on desktop are dropped; the header menu is checked on
the Public Information source (`menu_check`: NAO and Complaints read; Home,
About us, Gallery, Achievements, Leadership, Press Release, Contact us left
out by name). Titles: `names` spells out "NAO" as "National Accountability
Ordinance, 1999"; a file link whose text names nothing takes the page's
name and "(download)"; a short title naming no kind of document and no
year carries its folder ("Mega Cases (Downloads)").

Offline test (cached pages, HEADs faked), 13 rows, 0 duplicate keys, no
warnings, section_path empty on every row:

| Source | Rows |
|---|---|
| Public Information | 3: Annual Report 2025, NAB Employees Service Rules 2025 (posts), Contract Evaluation Form (the page's file link, stored before only under Downloads) |
| Complaints | 4: unchanged; the online complaint form left out by name |
| NAO | 2: National Accountability Ordinance, 1999 (the viewer's file); National Accountability Ordinance, 1999 (download) (the button's file). The hidden-text page row is gone |
| Downloads | 4: Contract Evaluation Form, Mega Cases (Downloads), Annual Report 2025 (via the redirected Biennial link), NAB Employees Service Rules 2025 (linked post) |

Detection test: a "Laws" item added to the cached header menu warned; a
file and a linked page added to Downloads became rows. Cost: 8 page loads
and 13 HEADs. Exports nab, nab.2, nab.3 and the user's nab.xlsx of
2026-12-21 11:49 predate this; two new exports are needed.

## Checklist

- [x] manual library shape compared with the live site
- [x] two access probes (curl, Python), TLS cause found and handled
- [x] survey from cached copies; the media API finding recorded
- [x] crawler, config, change signals, monitor job, disabled slot
- [x] offline parse test, 10 rows
- [x] live export, `check` OK (10 rows, 0 weak)
- [x] second export 12:43 and third 13:23 (after the pager and prose rule), diff 10 = 10, 0 moved
- [x] Pakistan country artifact, NAB rows (2026-12-17 12:49); generator `output/library_artifacts/gen_pk_page.py` + `pk_template.html`, SBP rows to be added when its workbook lands
- [x] rebuilt to the common rules 2026-12-21, offline-tested (13 rows)
- [x] two new exports identical: nab.xlsx (12:34) and nab2.xlsx (12:44), 13 rows each, `check` OK, 0 weak, identical in key, hash, category, section path (empty) and file stamp
- [x] Pakistan artifact rebuilt (version 1797839159-f470: SBP sbp, NAB nab2, FBR fbr.3, FIA Pakistan/fia, 12,625 rows)
- [ ] commit (user)
