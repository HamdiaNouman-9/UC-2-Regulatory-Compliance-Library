"""CHG-039: a PDF that hides text keeps its text and is flagged; the flag lands
on its own document when documents run on several threads; the workbook gets
a hidden_text_review sheet that promotion never reads.

    .venv/Scripts/python.exe -m pytest tests/test_chg039_hidden_text_review.py -v
"""
from __future__ import annotations

import json
import threading
import types

import pytest

HIDDEN = "SECRET white instruction"


def _pdf_bytes(tmp_path, hidden=True):
    fitz = pytest.importorskip("fitz")
    doc = fitz.open()
    for i in range(3):
        p = doc.new_page(width=595, height=842)
        p.insert_text((72, 72), f"Page {i + 1} heading", fontsize=12)
        y = 100
        for _ in range(30):
            p.insert_text((72, y), "Licensees shall maintain adequate records of all transactions and report them.", fontsize=10)
            y += 14
        if hidden and i == 2:
            p.insert_text((72, y + 10), HIDDEN, fontsize=11, color=(1, 1, 1))
    path = tmp_path / "t.pdf"
    doc.save(str(path)); doc.close()
    return path.read_bytes()


def _orch(monkeypatch, body):
    import orchestrator.orchestrator as om
    resp = types.SimpleNamespace(iter_content=lambda chunk_size: [body])
    monkeypatch.setattr(om, "_get_with_retries", lambda url, **kw: resp)
    o = om.Orchestrator.__new__(om.Orchestrator)
    o.log = lambda *a, **k: None
    return o


def test_pdf_that_hides_text_keeps_its_text_and_is_flagged(tmp_path, monkeypatch):
    """The 2026-12-24 SBP export: `url` undefined here failed 27 PDFs."""
    monkeypatch.setenv("HIDDEN_TEXT_MODE", "remove")    # CHG-042: removal is opt-in
    o = _orch(monkeypatch, _pdf_bytes(tmp_path))
    text = o._download_and_extract_pdf("https://x.test/docs/a.pdf", regulation_id=1)
    assert text and "Page 3 heading" in text
    assert HIDDEN not in text
    assert len(o._files_hidden) == 1
    f = o._files_hidden[0]
    assert f["file"] == "a.pdf" and f["url"] == "https://x.test/docs/a.pdf"
    assert f["removed_chars"] == len(HIDDEN)


def test_pdf_with_nothing_hidden_adds_no_flag(tmp_path, monkeypatch):
    o = _orch(monkeypatch, _pdf_bytes(tmp_path, hidden=False))
    assert o._download_and_extract_pdf("https://x.test/b.pdf")
    assert not o._files_hidden


def test_per_document_scratch_is_per_thread():
    from orchestrator.orchestrator import Orchestrator
    o = Orchestrator.__new__(Orchestrator)
    both = threading.Barrier(2)
    seen = {}

    def work(name):
        o._files_hidden = [name]
        o._page_hidden = {"who": name}
        o._last_decision = name
        both.wait()                       # each thread has written before either reads
        seen[name] = (o._files_hidden, o._page_hidden, o._last_decision)

    ts = [threading.Thread(target=work, args=(n,)) for n in ("A", "B")]
    for t in ts: t.start()
    for t in ts: t.join()
    assert seen["A"] == (["A"], {"who": "A"}, "A")
    assert seen["B"] == (["B"], {"who": "B"}, "B")


def test_text_decision_starts_each_document_with_no_file_flags(monkeypatch):
    import orchestrator.orchestrator as om
    o = om.Orchestrator.__new__(om.Orchestrator)
    o._files_hidden = [{"file": "left-over.pdf"}]
    dec = types.SimpleNamespace(hidden_text=None, skip=True)
    monkeypatch.setattr(om, "decide_for_document", lambda *a, **k: dec)
    o.extract_text_content_unified(types.SimpleNamespace())
    assert o._files_hidden == []


def _repo_with_rows(tmp_path):
    from dynamic_crawler.formfill.excel_repo import ExcelRepo
    from models.models import RegulatoryDocument
    repo = ExcelRepo(tmp_path / "w.xlsx")
    ids = []
    for t in ("file flagged", "guard hit", "page only", "clean"):
        ids.append(repo._insert_regulation(RegulatoryDocument(
            regulator="R", source_system="S", category="C", title=t,
            document_url=f"https://a/{t.replace(' ', '-')}", published_date="", reference_no="",
            department="", year=2026, source_page_url="https://a", document_html="<p>x</p>")))
    repo.set_extra_meta(ids[0], json.dumps({"hidden_text": {"page": None, "files": [
        {"file": "a.pdf", "url": "https://a/a.pdf", "removed_chars": 24, "duplicate_chars": 3,
         "reasons": {"near_background": 24}, "samples": [["near_background", HIDDEN]]}]}}))
    repo.set_extra_meta(ids[1], json.dumps({"injection_guard": {
        "mode": "observe", "reasons": ["hidden_ratio"], "hits": [],
        "hidden": [{"source": "page", "ratio": 0.36, "total_chars": 8640}]}}))
    repo.set_extra_meta(ids[2], json.dumps({"hidden_text": {"page": {"removed_chars": 300}, "files": []}}))
    return repo


def test_review_lists_flagged_files_and_guard_hits_only(tmp_path):
    rows = _repo_with_rows(tmp_path).hidden_text_review()
    assert [r["title"] for r in rows] == ["file flagged", "guard hit"]
    assert rows[0]["flag"] == "file hid text" and rows[0]["file_url"] == "https://a/a.pdf"
    assert HIDDEN in rows[0]["samples"]
    assert rows[0]["hidden_chars"] == 24 and rows[0]["duplicate_chars"] == 3
    assert rows[1]["flag"] == "injection guard (observe)"
    assert all(r["decision"] == "" for r in rows)


def test_review_sheet_is_written_and_never_promoted(tmp_path):
    import pandas as pd
    from dynamic_crawler.formfill import promote
    from dynamic_crawler.formfill.excel_repo import REVIEW_SHEET
    path = _repo_with_rows(tmp_path).save()
    df = pd.read_excel(path, sheet_name=REVIEW_SHEET)
    assert list(df["title"]) == ["file flagged", "guard hit"]
    assert REVIEW_SHEET not in promote.SHEETS


def test_review_sheet_says_so_when_empty(tmp_path):
    import pandas as pd
    from dynamic_crawler.formfill.excel_repo import ExcelRepo, REVIEW_SHEET
    path = ExcelRepo(tmp_path / "e.xlsx").save()
    df = pd.read_excel(path, sheet_name=REVIEW_SHEET)
    assert list(df.columns) == ["(empty)"]
