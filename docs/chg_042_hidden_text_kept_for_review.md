# CHG-042: hidden text is kept for review, not removed on detection (2026-12-29)

Made in the working tree of `feature/pakistan-regulators`; not yet committed.
Follows CHG-006 (hidden text removal), CHG-039 (review sheet) and CHG-041
(table borders).

## What was wrong

CHG-006 removed hidden text from the model's copy as soon as the detector
found it. Removal happened before anyone saw the file, and the detector
can be wrong. Faults found on 2026-12-28 by opening flagged files:

- **Rotated pages.** On a page turned 90°, span positions are compared with
  the rotated page box, so visible text reads as off the page. SBP: 2,646
  characters in 5 files (the Coinage Act's section numbers, table headings in
  the reporting guides).
- **Misplaced spans.** ZATCA's VAT Refund for Donors Regulations: the
  visible Arabic cover title is reported outside the page (2,640 characters).
- **OCR text layers.** Scanned SRB orders and notifications carry an OCR
  layer whose lines are sometimes set at about 3 pt. The tiny-text rule
  removed them although the scan shows them at full size, for example a tariff
  row in notification No. SRB-3-4/45/2025.
- **Table borders**, fixed in CHG-041 (231,325 characters in 24 SBP files).

## Change

Hidden text is never removed on detection alone. `HIDDEN_TEXT_MODE`:

| Value | Effect |
|---|---|
| `review` (default; also any unknown value) | Text stays in the model's copy; counts and samples are recorded with `action: "kept for review"` |
| `remove` | Removed wherever found (CHG-006 as first built) |

In `review` mode, text is removed only for a URL listed under `remove:` in
`config/hidden_text_review.yml`, added after a person opened the file. A
missing or unreadable list removes nothing. The list ships with one entry:
the SRB UNIT-13 annexure (user's decision, 2026-12-27).

Files:

- `processor/hidden_text.py`: `removal_mode()`, `reviewed_removals()`,
  `should_remove(url)`, `action_label()`; `visible_pdf_page_text(...,
  keep_hidden=True)` counts hidden spans and leaves them in place.
- `processor/Text_Extractor.py`: `extract_text_from_pdf_smart(pdf_path,
  remove_hidden=None)`; None follows the mode. The crawler-specific callers
  (CBI, LMRA, MLCU, MLSD, NBR, the API) pass nothing, so they follow the mode.
- `orchestrator/orchestrator.py`: a downloaded PDF and a live-fetched page
  are passed through `should_remove(url)`; the processing-log line gives
  characters removed and characters kept for review separately.
- `dynamic_crawler/formfill/textinput.py`: `prepare_page(html, text, url)`
  returns the page unchanged unless the URL is listed; `decide()` passes
  `document_url`.
- `apis/pipeline_api.py`: re-analysis passes the row's `document_url`.
- `dynamic_crawler/formfill/excel_repo.py`: `hidden_text_review` sheet gains
  an `action` column.

## Not changed

- What the detector finds: rules, `PT_MIN`, `COLOUR_TOL`, counts, samples.
- Duplicates (an exact copy of text visible elsewhere) are still left out:
  their text is already in the copy.
- The injection guard (CHG-008): still observe mode; it still reads the
  hidden-text counts.
- Pages and files where nothing is hidden: byte for byte as before.
- Rows, titles, paths, content hashes: set by the crawlers before the text
  step.

## Effect on every regulator

The only effect is that text the detector found is kept instead of
removed. No text is removed that was kept before. A page that hid
something now goes to analysis as stored, so its analysis input hash returns
to its pre-CHG-006 value (95 of 42,448 stored pages in the CHG-006
measurement).

Security: text hidden on purpose now reaches the model's copy until a person
lists the file. The counts, samples and the `hidden_text_review` sheet show
every case. The injection guard records any instruction-like phrase.

## Tests

`tests/test_chg042_hidden_text_kept.py` (17):

- the default is review; an unknown value means review; remove removes;
- only a listed URL is removed; an unreadable list removes nothing; the
  shipped list holds the SRB decision;
- PDF: hidden text kept and counted by default, removed when told; the kept
  text is the removed text plus the hidden span;
- crawl path: an unlisted file is kept and flagged; a listed file is
  removed;
- page: handed on unchanged and flagged; the crawler's content text kept; a
  listed page is pruned; a clean page untouched;
- the processing log separates removed from kept; the review sheet shows
  the action.

Against the code before this change all 17 fail (the switch does not exist).

The CHG-006 and CHG-039 tests that check removal now set
`HIDDEN_TEXT_MODE=remove` (`test_hidden_text_gate.py`,
`test_hidden_text_recording.py`, `test_hidden_text_api_reanalysis.py`, one test
in `test_chg039_hidden_text_review.py`); their assertions are unchanged.

Full suite (excluding `test_db`, `test_vol`, `test_crawl`, `test_rulebook`,
`test_staged_analyzer_offline`, `test_versioning_live`): 1,101 passed,
19 failed, 29 errors; the failure list is the one before the change
(browser, JS-snippet, identity and staging tests).

Real files, 57 PDFs (25 from CBE, CBJ, KDIPA, MISA, MOH, QFC, SAMA, ZATCA,
MHRSD, Reg DD, FIA, CCP, FBR; SBP's 27 flagged files; SRB scans):

- `remove` mode gives exactly the text and counts of the code before this
  change, in all 57;
- `review` mode keeps every visible character, in order, in all 57, plus
  9,082 characters that were being removed.

## Earlier exports

sbp5.xlsx and srb2.xlsx were made with removal. Their rows and hashes do not
change; their review sheets record removal (no `action` column). The next
export or analysis run keeps the text, except UNIT-13.
