"""CHG-041: a table's border lines do not hide the table's text.

PyMuPDF reports border lines drawn together as one drawing made of several
rectangles. The detector tested that drawing's enclosing box, so black text
inside a table with black borders read as black on black and was removed
(sbp4, 2026-12-24: 231,325 characters in 24 PDFs). Each rectangle is now
tested on its own; a drawing with curves keeps its enclosing box.
"""
from __future__ import annotations

import pytest

fitz = pytest.importorskip("fitz")

from processor.hidden_text import visible_pdf_page_text  # noqa: E402

CELL = "Licensees shall report"


def _page():
    doc = fitz.open()
    return doc, doc.new_page(width=595, height=842)


def _borders(page, x0, y0, x1, y1, fill=(0, 0, 0), extra=()):
    """A table's grid as ONE drawing of thin filled rectangles."""
    sh = page.new_shape()
    w = 0.7
    for x in (x0, (x0 + x1) / 2, x1):
        sh.draw_rect(fitz.Rect(x, y0, x + w, y1))
    for y in (y0, (y0 + y1) / 2, y1):
        sh.draw_rect(fitz.Rect(x0, y, x1, y + w))
    for r in extra:
        sh.draw_rect(r)
    sh.finish(color=None, fill=fill)
    sh.commit()


def test_borders_are_one_drawing_of_rectangles():
    doc, page = _page()
    _borders(page, 60, 100, 500, 300)
    dr = [d for d in page.get_drawings() if d.get("fill") is not None]
    assert len(dr) == 1 and len(dr[0]["items"]) == 6
    assert all(it[0] == "re" for it in dr[0]["items"])


def test_black_text_inside_black_borders_is_kept():
    doc, page = _page()
    _borders(page, 60, 100, 500, 300)
    page.insert_text((80, 150), CELL, fontsize=10)
    page.insert_text((300, 250), "Sector", fontsize=10)
    v = visible_pdf_page_text(page)
    assert CELL in v.text and "Sector" in v.text
    assert v.removed_chars == 0


def test_black_text_on_a_black_cell_of_the_grid_is_still_removed():
    doc, page = _page()
    _borders(page, 60, 100, 500, 300, extra=[fitz.Rect(70, 110, 270, 190)])
    page.insert_text((80, 150), "SECRET black", fontsize=10)
    page.insert_text((300, 250), "Sector", fontsize=10)
    v = visible_pdf_page_text(page)
    assert "SECRET" not in v.text and "Sector" in v.text
    assert v.reasons == {"near_background": len("SECRET black")}


def test_white_text_on_a_dark_curved_shape_is_kept():
    doc, page = _page()
    sh = page.new_shape()
    sh.draw_oval(fitz.Rect(60, 100, 400, 220))
    sh.finish(color=None, fill=(0.1, 0.2, 0.5))
    sh.commit()
    page.insert_text((120, 165), "GLOSSARY", fontsize=14, color=(1, 1, 1))
    v = visible_pdf_page_text(page)
    assert "GLOSSARY" in v.text
    assert v.removed_chars == 0


def test_white_text_on_a_white_page_is_still_removed():
    doc, page = _page()
    _borders(page, 60, 100, 500, 300)
    page.insert_text((80, 150), CELL, fontsize=10)
    page.insert_text((80, 400), "SECRET white", fontsize=10, color=(1, 1, 1))
    v = visible_pdf_page_text(page)
    assert CELL in v.text and "SECRET" not in v.text
    assert v.reasons == {"near_background": len("SECRET white")}
