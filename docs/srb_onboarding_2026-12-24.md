# SRB (Sindh Revenue Board) onboarding

Started 2026-12-24 on branch `feature/pakistan-regulators`. Request: "lets
onboard Sindh Revenue Board (SRB)"; sheet: "Act, Rules, Amendments,
Notifications, Restoration, Suspension, Circular, Forms",
https://www.srb.gos.pk/srb/.

## Manual library

Pakistan > Sindh Revenue Board (SRB) has ten folders: Acts, Rules and
Amendments; Notifications; Suspensions; Circulars; Restoration;
Publications; SRB Service; FORMS; SRB Archive; Judgements. Each folder holds
its documents directly, with no subfolders.

## Access, measured (2026-12-24)

- A plain GET with a browser User-Agent gets 200 on the home page and all
  eight Downloads pages. There is no challenge.
- A HEAD on a file answers 200 with Content-Length only (no ETag, no
  Last-Modified).
- WordPress, theme `egovt`. No breadcrumb on any listing page.

## Survey (cached in the session scratchpad `srb_live/`)

The Downloads menu has no page of its own; its eight items are listing
pages. Each page is one `table.display` with every row in its HTML (the
site pages it in the browser only), one file link per row.

| Page | Rows | Columns |
|---|---|---|
| Acts, Rules & Amendments | 64 | S.No, Title, Download |
| Notifications | 733 | S.No, Title, Subject, Date, Download |
| Restorations | 427 | S.No, Title, Subject, Date, Download |
| Suspensions | 1,436 | S.No, Name, SNTN, Reason of Suspension, Date of Suspension, Download |
| Forms | 26 | S.No, Title, Subject, Download |
| Circulars | 104 | S.No, Title, Subject, Date, Download |
| Publications | 20 | S.No, Title, Subject, Category, Download |
| Judgements | 44 | S.No, Title, Subject, Date, Download |

- All files are PDFs on www.srb.gos.pk.
- Many recent files are phone scans ("CamScanner-…"). They carry no text
  layer, and this machine has no OCR language data, so they give no text.
- Exceptions:
    - One Notifications row links two files (a notification and its
      amendment).
    - One Suspensions row has text glued after ".pdf".
    - One Suspensions row has no link.
- The Title column is often a reference number only
  ("No. SRB-OPS/T&P/67/2026"). Subject says "NOTIFICATION" on 122
  Notifications rows.
- Suspensions and Restorations are orders against named businesses, with
  their SNTN. They are public orders published by the regulator.
- The manual library's "SRB Service" and "SRB Archive" are not on the
  site's menu.

## Decisions (user, 2026-12-24)

- **Scope:** the six listings on the sheet. Publications and Judgements
  are left out. (Reversed 2026-12-29: both added; see below.)
- **Titles:** the site's Title (or Name) column " - " its Subject (or
  Reason), as SBP's circulars. The subject is left off when it only names
  the kind of document or repeats the title, and stands alone when it
  already contains the title.

## Build

- **Crawler:** `crawler/srb_crawler.py`, class `SindhRevenueBoardCrawler`.
  Logic copied from the FIA crawler; nothing imported from another
  regulator's crawler.
- **Instances:** one per listing page. The page's `<h1>` is the folder and
  the rows sit directly in it: `Sindh Revenue Board (SRB) | Notifications |
  <title>`. Columns are found by their header text.
- **Row fields:**
    - `published_date` in ISO form.
    - `reference_no` from the Title/Name column when it is a reference.
    - `extra_meta`: the site's title, subject and SNTN.
    - `section_path`: empty.
- **Row hash:** file URL + the row's cells. The basis is stated in
  `hash_basis`.
- **Exceptions handled:**
    - A row with two files gives two rows.
    - A glued link is repaired, with a warning.
    - A row with no link is kept with a weak basis and the page URL plus a
      fragment.
    - Rows sharing a doc_path take the date, else the file name.
- **Row floors:** about four fifths of the measured counts.
- **Menu check:** the first source reads the Downloads menu.
    - An item no source reads and that is not left out is read into a
      folder of its own, with a warning.
    - A configured page no longer in the menu is warned about.

### Offline test (scratchpad `srb_offline.py`, `srb_inject.py`)

- **Rows:** 2,791 rows from 6 requests: 64, 734, 427, 1,436, 26, 104.
  Notifications is 734 because of the two-file row.
- **Paths:** 0 duplicate doc_paths. 14 same-name rows were told apart.
- **Weak rows:** 1, the Suspensions row with no link.
- **Injections:**
    - Publications no longer left out: read (20 rows, folder
      "Publications") and warned.
    - A stale left-out entry: warned.
    - Table missing: the run stops.
    - Below the floor: the run stops.
    - A new table row: picked up.

## Monitoring

- `config/change_signals.yml`: eight entries, `signal: crawl`. There are
  no validators on files or pages, and the crawl is eight page loads.
- `jobs/monitor_jobs.py`: `CRAWL_AS_SIGNAL` entry and `monitor_srb`.
- `config/scheduler.yml`: `monitor_srb`, disabled until the workbook is
  promoted.
- `scheduler/scheduler.py`: the two mappings.

## Files changed or added

- New:
    - `crawler/srb_crawler.py`
    - `config/sources/srb.yml`
    - `docs/srb_onboarding_2026-12-24.md`
- Edited:
    - `config/countries.yml`
    - `config/change_signals.yml`
    - `config/scheduler.yml`
    - `jobs/monitor_jobs.py`
    - `scheduler/scheduler.py`

## Export

```
python -m tools.workbook export srb -o output/workbooks/srb.xlsx
python -m tools.workbook check output/workbooks/srb.xlsx
```

The crawl is six page loads. The text stage then downloads each of about
2,790 PDFs.

## Checklist

- [x] manual library shape read (screenshot)
- [x] access measured: plain requests, no wall
- [x] all listings surveyed, counts above
- [x] crawler and config, offline-tested on the cached pages
- [x] change signal, monitor job, scheduler slot disabled
- [ ] export, check, second export, diff
- [ ] every visited page against the site as presented
- [x] Pakistan artifact (srb2, version 1798352133-7f0c)
- [ ] user commits

## Exports (2026-12-24 to 12-27)

| Workbook | When | Rows | File text |
|---|---|---|---|
| srb.xlsx (first) | 12-24 18:32 | 2,791 | none: every PDF refused (byte-order mark, fixed in CHG-040) |
| srb.xlsx (re-export) | 12-25 01:01 | 2,792 | 675 rows |
| srb2.xlsx | 12-26 21:56 to 12-27 08:55 | 2,792 | 677 rows |

The extra row against the offline test is a notification published after
2026-12-24, picked up by the crawl.

srb.xlsx (12-25) against srb2.xlsx: 0 rows added or removed, 0 content hashes
moved. The text of the 673 files read in both is the same size in both. The
differences are network failures only: 4 files failed in the first export,
2 in the second (FORM-S and FORM-B, whose downloads stalled for about two and
three hours, most of the 11-hour run).

File text by source (srb2): Acts 45 of 64, Notifications 315 of 735,
Restorations 45 of 427, Suspensions 225 of 1,436, Forms 8 of 26, Circulars 39
of 104. The rest have no text layer (scans; no OCR on this machine).

Form-1.pdf and Form-2.pdf return an HTML page instead of a file: broken links
on the site.

`hidden_text_review`: 113 rows, almost all small counts of text under 4 points
in scans. One large: Suspensions, UNIT-13 order of 25-07-2017
(25-07-2017-compressed-1.pdf), 55,502 characters. Page 1 is the order; the
annexure lists 4,339 suspended persons printed at about 3 points, so the list
is removed from the model's copy as tiny text. Decision (user, 2026-12-27):
the tiny-text rule stays and the annexure stays out of the model's copy.

[x] two full exports with file text, identical rows and hashes
[x] UNIT-13 annexure: left out, tiny-text rule kept (user, 2026-12-27)
[x] Pakistan artifact (srb2, version 1798352133-7f0c)
[x] deliverable named: srb2.xlsx renamed to output/workbooks/srb.xlsx (2026-12-29); the first export (12-25, same rows and hashes) kept as srb_1225.xlsx; superseded by the Publications and Judgements change below

## Publications and Judgements added (2026-12-29)

Request (user): "yes add publications and judgements". The manual library
has both folders; the first scope (the six on the sheet) left them out.

- `config/sources/srb.yml`: two sources, Publications (min_rows 16) and
  Judgements (min_rows 35); both pages moved from the menu check's
  `left_out` to `read`. No crawler change.
- `config/change_signals.yml`: two entries, `signal: crawl`.
- `jobs/monitor_jobs.py`: comment only (eight page loads).

Offline test on the pages saved 2026-12-24 (scratchpad `srb_offline.py`,
`srb_inject2.py`):

- The six existing sources: identical rows, titles, paths and hashes.
- Publications: 20 rows (annual reports). The Category column holds
  "Publications" on every row and is not stored.
- Judgements: 44 rows, dated; the Subject holds the Title, so the title is
  the Subject.
- No duplicate doc_paths, no duplicate titles, no warnings.
- Menu check: Judgements dropped from `read` is read into its own folder
  and warned; a stale `read` entry is warned.

The delivered srb.xlsx (2,792 rows) lacks the 64 rows. Two new exports and
a diff are owed before promotion.

[x] config, change signals, offline test

### Export srb3 (2026-12-29, ended 18:14)

`output/workbooks/Pakistan/srb3.xlsx`: 2,859 rows, check OK. Against
srb.xlsx: 0 rows removed, 0 hashes moved, 0 section paths moved; 67 rows
added:

- Publications 20 and Judgements 44, as in the offline test.
- 3 documents the site posted after 12-27: Notification
  No.SRB-Ops/T&p/69/2026 (2026-12-28) and two Suspensions orders
  (uploaded 2026-12).

No duplicate doc_paths, blank titles or empty hashes. Hidden-text review
sheet: 124 rows, with the `action` column (CHG-042): 122 "kept for review",
1 "removed" (UNIT-13, the one reviewed entry in
config/hidden_text_review.yml), 1 guard hit. Of the 122, 10 are in the new
folders (5 Publications, 5 Judgements: annual-report cover text near the
background colour; small print in scanned judgements); none is removed.

[x] srb3: check OK, +67 rows, nothing moved
[x] second export srb4 (ended 2026-12-29 21:48): 2,859 rows, check OK; identical to srb3 (0 rows added or removed, 0 hashes or section paths moved, same 124 review rows); ready for promotion
[x] Pakistan artifact (srb, version 1798608377-fb99, 15,736 rows)
[x] deliverable named: srb4.xlsx renamed to output/workbooks/Pakistan/srb.xlsx (2026-12-30); the previous 2,792-row srb.xlsx kept as srb_1227.xlsx
[x] UNIT-13 stays on the reviewed list (user, 2026-12-30: "keep it removed"): the order is kept, the 4,339-name annexure is not in the model's copy; the row and file are unchanged

### Monitoring slot (2026-12-29)

`monitor_srb` moved to Saturday 06:20 (Pakistan slots reordered, cheapest
first, SBP last) and registered in the API (`_MONITOR_JOBS`,
`REGULATOR_REGISTRY` key SRB). Test: `tests/test_pakistan_monitoring_wiring.py`.
