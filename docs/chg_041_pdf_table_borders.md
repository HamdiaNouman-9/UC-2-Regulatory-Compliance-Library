# CHG-041: a table's border lines no longer hide the table's text (2026-12-26)

Made in the working tree of `feature/pakistan-regulators`; not yet committed.
Follows CHG-006 (hidden text removal) and CHG-039 (review sheet).

## What was wrong

The PDF rule in `processor/hidden_text.py` removes a span whose colour is
within `COLOUR_TOL` of the fill drawn under it. It took each drawing's
enclosing box as the fill. PyMuPDF reports a table's border lines, drawn
together, as one drawing made of several thin rectangles; its enclosing box
covers the whole table. Black text inside a table with black borders read as
black on black and was removed from the model's copy.

Found in sbp4 (2026-12-24), the first export with CHG-039, whose review sheet
listed 27 SBP PDFs. All 27 were downloaded and measured on 2026-12-26:
231,325 characters in 24 files were removed this way. The worst case was the
Prudential Regulations for Microfinance Banks: 144,196 of 144,621 characters
gone, so the model's copy was effectively empty. Present since CHG-006
(1e4273a, 2026-11-04); not seen earlier because the CHG-006 NameError (fixed
in CHG-039) discarded every flagged file.

The CHG-006 tests used one solid rectangle per page and no tables.

## Change

- `processor/hidden_text.py`, `_fills_and_images`
    - A drawing made only of rectangles is tested rectangle by rectangle.
    - A drawing with curves keeps its enclosing box, as before. Splitting
      those too was measured and rejected: dropping a curved shape makes the
      background white, and white text on coloured shapes in the SBP
      financial literacy booklets read as hidden (counts rose, 142 to 2,054
      characters in one booklet).

## Not changed

- Off-page and tiny text rules, `COLOUR_TOL`, `PT_MIN`.
- A fill that really sits under the text (one solid rectangle, or a solid
  cell inside a grid drawing) still removes text of its colour.
- Content hashes: set by the crawlers before the text step.

## Tests

`tests/test_chg041_pdf_table_borders.py` (5):

- a grid of borders is one drawing of rectangles (the shape the fix relies on);
- black text inside black borders is kept;
- black text on a solid black cell of the same grid is still removed;
- white text on a dark oval is kept;
- white text on a white page beside a table is still removed.

Against the detector before this change, 3 fail (the visible table text is
removed); the oval test passes before and after.

All hidden-text tests (`test_hidden_text*`, CHG-039, CHG-040, CHG-041):
76 passed.

Full suite (excluding `test_db`, `test_crawl`, `test_rulebook`,
`test_staged_analyzer_offline`, `test_versioning_live`): 1,062 passed,
19 failed, 29 errors before and after, with the same failure list.
`tests/test_vol.py`, like `test_db.py`, makes a live request at import and
can interrupt collection when the network fails.

The 27 SBP PDFs through the changed detector: 237,548 hidden characters
before, 7,608 after; no file's count rose. What remains is off-page text
(margin notes, tables past the page edge), text under 4 points in
illustrations, white dot leaders and a few form labels. The Microfinance
Prudential Regulations now give 151,495 characters (29 hidden).

## Effect on earlier exports

Every workbook exported since CHG-039 may have lost table text from PDFs; the
`hidden_text_review` sheet lists the files. Before CHG-039 the same files
failed extraction outright. A new export restores the text; rows and hashes
do not change.
