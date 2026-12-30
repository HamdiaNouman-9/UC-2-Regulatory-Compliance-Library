"""CHG-042: hidden text is never removed on detection alone. By default
(HIDDEN_TEXT_MODE unset, or "review") it stays in the model's copy, is
counted and flagged "kept for review"; it is removed only for a URL a person
listed in config/hidden_text_review.yml, or everywhere with
HIDDEN_TEXT_MODE=remove.

    .venv/Scripts/python.exe -m pytest tests/test_chg042_hidden_text_kept.py -v
"""
from __future__ import annotations

import types

import pytest

from processor import hidden_text as H

HIDDEN = "SECRET white instruction"
BODY = "<p>" + "Licensees shall keep records for ten years. " * 10 + "</p>"
HIDDEN_DIV = '<div style="display:none">Tab two: the fee schedule applies from July.</div>'
PAGE_URL = "https://x.test/page"
FILE_URL = "https://x.test/docs/a.pdf"


@pytest.fixture(autouse=True)
def _clean(monkeypatch, tmp_path):
    """Default mode, and an empty reviewed list unless a test writes one."""
    monkeypatch.delenv("HIDDEN_TEXT_MODE", raising=False)
    monkeypatch.setattr(H, "REVIEW_FILE", tmp_path / "hidden_text_review.yml")
    monkeypatch.setattr(H, "_REVIEWED", (None, frozenset()))


def _reviewed(tmp_path, *urls):
    (tmp_path / "hidden_text_review.yml").write_text(
        "remove:\n" + "".join(f"  - url: {u}\n" for u in urls), encoding="utf-8")


def _pdf(tmp_path):
    fitz = pytest.importorskip("fitz")
    doc = fitz.open()
    for i in range(3):
        p = doc.new_page(width=595, height=842)
        p.insert_text((72, 72), f"Page {i + 1} heading", fontsize=12)
        y = 100
        for _ in range(30):
            p.insert_text((72, y), "Licensees shall maintain adequate records of all transactions and report them.", fontsize=10)
            y += 14
        if i == 2:
            p.insert_text((72, y + 10), HIDDEN, fontsize=11, color=(1, 1, 1))
    path = tmp_path / "t.pdf"
    doc.save(str(path)); doc.close()
    return path


# --- the switch ------------------------------------------------------------

def test_default_is_review_and_nothing_is_removed():
    assert H.removal_mode() == "review"
    assert H.should_remove(PAGE_URL) is False
    assert H.should_remove(None) is False


def test_unknown_mode_falls_back_to_review(monkeypatch):
    monkeypatch.setenv("HIDDEN_TEXT_MODE", "strip-everything")
    assert H.removal_mode() == "review" and not H.should_remove(PAGE_URL)


def test_remove_mode_removes_everywhere(monkeypatch):
    monkeypatch.setenv("HIDDEN_TEXT_MODE", "remove")
    assert H.should_remove(PAGE_URL) and H.should_remove(None)


def test_only_a_reviewed_url_is_removed(tmp_path):
    _reviewed(tmp_path, FILE_URL)
    assert H.should_remove(FILE_URL) is True
    assert H.should_remove(PAGE_URL) is False


def test_unreadable_review_file_removes_nothing(tmp_path):
    (tmp_path / "hidden_text_review.yml").write_text("remove: [unclosed", encoding="utf-8")
    assert H.should_remove(FILE_URL) is False


def test_the_shipped_review_file_holds_the_srb_decision(monkeypatch):
    import pathlib
    real = pathlib.Path(__file__).resolve().parent.parent / "config" / "hidden_text_review.yml"
    monkeypatch.setattr(H, "REVIEW_FILE", real)
    assert H.should_remove("https://www.srb.gos.pk/srb/wp-content/uploads/2020/07/25-07-2017-compressed-1.pdf")
    assert len(H.reviewed_removals()) == 1


# --- PDFs ------------------------------------------------------------------

def test_pdf_keeps_hidden_text_by_default_and_counts_it(tmp_path):
    from processor.Text_Extractor import OCRProcessor
    text, meta = OCRProcessor.extract_text_from_pdf_smart(str(_pdf(tmp_path)))
    assert HIDDEN in text and "Page 3 heading" in text
    ht = meta["hidden_text"]
    assert ht["removed_chars"] == len(HIDDEN) and ht["action"] == "kept for review"


def test_pdf_removes_when_told(tmp_path):
    from processor.Text_Extractor import OCRProcessor
    text, meta = OCRProcessor.extract_text_from_pdf_smart(str(_pdf(tmp_path)), remove_hidden=True)
    assert HIDDEN not in text and meta["hidden_text"]["action"] == "removed"


def test_pdf_page_text_with_keep_hidden_is_the_same_text_plus_the_hidden_span(tmp_path):
    fitz = pytest.importorskip("fitz")
    page = fitz.open(str(_pdf(tmp_path)))[2]
    gone, kept = H.visible_pdf_page_text(page), H.visible_pdf_page_text(page, keep_hidden=True)
    assert gone.removed_chars == kept.removed_chars == len(HIDDEN)
    assert kept.text.replace(HIDDEN, "").split() == gone.text.split()


def _orch(monkeypatch, body):
    import orchestrator.orchestrator as om
    resp = types.SimpleNamespace(iter_content=lambda chunk_size: [body])
    monkeypatch.setattr(om, "_get_with_retries", lambda url, **kw: resp)
    o = om.Orchestrator.__new__(om.Orchestrator)
    o.log = lambda *a, **k: None
    return o


def test_crawl_path_keeps_and_flags_an_unreviewed_file(tmp_path, monkeypatch):
    o = _orch(monkeypatch, _pdf(tmp_path).read_bytes())
    text = o._download_and_extract_pdf(FILE_URL, regulation_id=1)
    assert HIDDEN in text
    assert o._files_hidden[0]["action"] == "kept for review"
    assert o._files_hidden[0]["url"] == FILE_URL


def test_crawl_path_removes_from_a_reviewed_file(tmp_path, monkeypatch):
    _reviewed(tmp_path, FILE_URL)
    o = _orch(monkeypatch, _pdf(tmp_path).read_bytes())
    text = o._download_and_extract_pdf(FILE_URL, regulation_id=1)
    assert HIDDEN not in text and o._files_hidden[0]["action"] == "removed"


# --- pages -----------------------------------------------------------------

def test_page_is_handed_on_unchanged_by_default_and_flagged():
    from dynamic_crawler.formfill.textinput import decide
    html = BODY + HIDDEN_DIV
    dec = decide(document_html=html, content_text="", document_url=PAGE_URL)
    assert "fee schedule" in dec.text
    assert dec.hidden_text["action"] == "kept for review"
    assert "kept for review" in str(dec)


def test_crawler_content_text_is_kept_by_default():
    from dynamic_crawler.formfill.textinput import prepare_page
    html, text, meta = prepare_page(BODY + HIDDEN_DIV, "crawler text", PAGE_URL)
    assert html == BODY + HIDDEN_DIV and text == "crawler text" and meta["removed_chars"] > 0


def test_reviewed_page_is_pruned(tmp_path):
    from dynamic_crawler.formfill.textinput import decide
    _reviewed(tmp_path, PAGE_URL)
    dec = decide(document_html=BODY + HIDDEN_DIV, content_text="", document_url=PAGE_URL)
    assert "fee schedule" not in dec.text and dec.hidden_text["action"] == "removed"


def test_a_page_with_nothing_hidden_is_untouched():
    from dynamic_crawler.formfill.textinput import prepare_page
    assert prepare_page(BODY, "t", PAGE_URL) == (BODY, "t", None)


# --- the record and the review sheet ---------------------------------------

def test_recorder_tells_removed_from_kept():
    import orchestrator.orchestrator as om
    o = om.Orchestrator.__new__(om.Orchestrator)
    logged = []
    o.repo = types.SimpleNamespace(set_extra_meta=lambda *a: None)
    o._log_step = lambda rid, step, status, msg: logged.append(msg)
    o._files_hidden = [{"file": "a.pdf", "removed_chars": 30, "action": "kept for review"},
                       {"file": "b.pdf", "removed_chars": 7, "action": "removed"}]
    o._record_hidden_text(1, types.SimpleNamespace(extra_meta={}), types.SimpleNamespace(hidden_text=None))
    assert "7 hidden chars removed" in logged[0] and "30 kept for review" in logged[0]


def test_review_sheet_shows_the_action(tmp_path):
    import json
    from dynamic_crawler.formfill.excel_repo import ExcelRepo
    repo = ExcelRepo.__new__(ExcelRepo)
    meta = {"hidden_text": {"page": None, "files": [
        {"file": "a.pdf", "url": FILE_URL, "removed_chars": 24, "duplicate_chars": 0,
         "reasons": {"near_background": 24}, "samples": [], "action": "kept for review"}]}}
    repo.t = {"regulations": [{"id": 1, "title": "T", "document_url": PAGE_URL,
                               "extra_meta": json.dumps(meta)}]}
    rows = repo.hidden_text_review()
    assert rows[0]["action"] == "kept for review" and rows[0]["file_url"] == FILE_URL
