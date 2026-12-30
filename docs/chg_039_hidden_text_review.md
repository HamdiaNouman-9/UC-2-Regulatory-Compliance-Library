# CHG-039: PDFs that hide text are flagged for review (2026-12-24)

Made in the working tree of `feature/pakistan-regulators`; not yet committed.
Follows CHG-006 (hidden text removal) and CHG-008 (injection guard).

## What was wrong

1. `_download_and_extract_pdf` in `orchestrator/orchestrator.py` recorded a
   file's hidden text under the name `url`, which is not defined there (the
   argument is `pdf_url`). Every PDF that hid text raised a NameError after
   a successful extraction. The text was thrown away and the file was never
   flagged. Present on `main` since CHG-006 (1e4273a, 2026-11-04). Found in
   the SBP export of 2026-12-24: 27 PDFs failed with
   "name 'url' is not defined". The FBR exports of 2026-12-22 and 12-23 show
   the same error.
2. The per-document state passed between the text decision and the
   hidden-text record (`_page_hidden`, `_files_hidden`, `_last_decision`)
   was held as plain attributes, shared by all `DOC_MAX_WORKERS` threads
   (4 by default). One document's hidden-text record or guard input could be
   written to another document processed at the same time.
3. Nothing gathered the flags in one place for a person to decide on.

## Changes

- `orchestrator/orchestrator.py`
    - `url` is replaced by `pdf_url`, and each file's flag also carries its
      full URL.
    - The three per-document values are properties backed by
      `threading.local`, so each worker thread has its own.
    - The text decision starts each document with an empty file-flag list.
- `dynamic_crawler/formfill/excel_repo.py`
    - Every exported workbook gets a `hidden_text_review` sheet, built at
      save time from `extra_meta`. It has one row per file that hid text and
      one row per injection-guard hit.
    - Each row shows the document, the file, the hidden and kept character
      counts, the reasons, sample snippets, and blank `decision` and
      `reviewer_note` columns.
    - Pages that only hid text are left out: collapsed menus and tabs put
      2,157 of 4,955 SBP pages in that group.
    - The sheet is not a table. Promotion (`promote.SHEETS`) and the API's
      workbook reload never read it.
- `tests/test_chg039_hidden_text_review.py`: 7 tests.

## Not changed

- The model's copy still has hidden text removed. The stored HTML and files
  are untouched, as under CHG-006.
- The injection guard stays in `observe` mode (`config/injection_patterns.yml`).
- Nothing reads the `decision` column yet. Acting on keep or drop is a
  later change.

## Tests

- The new tests fail on the previous code. The PDF test reproduces
  "name 'url' is not defined", and the thread test shows the shared state.
  All pass after the change.
- The CHG-006 and CHG-008 suites pass: 117 tests including the new ones.
- Full suite, without the files that need a browser, a database or the
  network: 1,062 passed before and after. The same 19 failures and
  29 errors occur in both runs (Playwright and database fixtures).
- `output/workbooks/sbp3.xlsx` reloaded into the new writer and saved:
  20 review rows (all guard hits on SBP circular pages whose hidden share is
  the site menu), and `tools.workbook check` is OK.

## Effect on earlier exports

- Workbooks made before this change lack the text of every PDF that hid
  text: 27 in the SBP export of 2026-12-24, and some in FBR.
- Workbooks made with more than one worker thread may carry a hidden-text
  record or guard result on the wrong row.
- A new export is needed to correct either.
