# CHG-040: PDFs served with a byte-order mark are read (2026-12-24)

Made in the working tree of `feature/pakistan-regulators`; not yet committed.
Follows CHG-039 in the same file.

## What was wrong

`_download_and_extract_pdf` in `orchestrator/orchestrator.py` refuses any
download whose first five bytes are not `%PDF-`, on the grounds that such a
response is a block or error page. srb.gos.pk serves every PDF with a UTF-8
byte-order mark (`EF BB BF`) before `%PDF-`. In the first SRB export
(2026-12-24) all 2,790 files were refused as "Not a real PDF" and no row had
file text. Rows, titles, folders and content hashes were unaffected.

The refusal is not recorded in `processing_log`: the text decision calls the
download without a regulation id, so only the console log shows it.

## Change

- `orchestrator/orchestrator.py`
    - New `_strip_pdf_preamble(path, head)`. When `%PDF-` is within the first
      1,024 bytes and every byte before it is a byte-order mark, whitespace
      or NUL, the file is rewritten without those bytes and treated as a PDF.
    - Called only when the first five bytes are not `%PDF-`. Any other
      preamble (HTML, text, a mark followed by other bytes) is refused as
      before.

## Not changed

- Files that start with `%PDF-` take the same path as before.
- Content hashes are set by the crawlers before the text step and do not
  depend on file text.
- No new `processing_log` entries.
- Scanned PDFs still give no text on a machine without Tesseract.

## Tests

`tests/test_chg040_pdf_preamble.py` (10):

- a PDF with no preamble, a byte-order mark, whitespace or NULs is read;
- a PDF behind HTML, text, or a mark followed by other bytes is refused;
- an error page with a mark and no PDF is refused;
- `%PDF-` beyond the first 1,024 bytes is refused;
- a normal PDF is left byte-for-byte unchanged.

Against the code before this change, 4 fail (the three accepted preambles and
the missing helper); the refusal cases pass both before and after.

Full suite (excluding `test_db`, `test_crawl`, `test_rulebook`,
`test_staged_analyzer_offline`, `test_versioning_live`): 1,062 passed,
19 failed, 29 errors before and after, with the same failure list
(browser and database fixtures).

Live check: the Sindh Sales Tax on Services Act, 2011 gives 433,508 characters
(238 of 243 pages) through the changed code; before, none.

## Effect on earlier exports

`output/workbooks/srb.xlsx` (2026-12-24 18:32) has no file text and needs a
new export. Other regulators are affected only if a server sent such a
preamble; their rows gain text and keep their hashes.
