"""CHG-040: a PDF served with a byte-order mark before %PDF- is read.

srb.gos.pk (2026-12-24) put EF BB BF before every file, so the not-a-PDF
check refused all 2,790 SRB files and the export had no file text.
"""
from __future__ import annotations

import types

import pytest

TEXT = "Sindh Sales Tax on Services Act section one applies to every taxable service. " * 6


def _pdf_bytes(tmp_path) -> bytes:
    fitz = pytest.importorskip("fitz")
    doc = fitz.open()
    page = doc.new_page()
    page.insert_textbox(fitz.Rect(40, 40, 560, 800), TEXT, fontsize=10)
    p = tmp_path / "src.pdf"
    doc.save(str(p))
    doc.close()
    return p.read_bytes()


def _orch(monkeypatch, body):
    import orchestrator.orchestrator as om
    resp = types.SimpleNamespace(iter_content=lambda chunk_size: [body])
    monkeypatch.setattr(om, "_get_with_retries", lambda url, **kw: resp)
    o = om.Orchestrator.__new__(om.Orchestrator)
    o.log = lambda *a, **k: None
    return o


@pytest.mark.parametrize("prefix", [b"", b"\xef\xbb\xbf", b"\r\n  ", b"\x00\x00"])
def test_pdf_with_harmless_preamble_is_read(tmp_path, monkeypatch, prefix):
    o = _orch(monkeypatch, prefix + _pdf_bytes(tmp_path))
    text = o._download_and_extract_pdf("https://x.test/a.pdf")
    assert text and "Sindh Sales Tax" in text


@pytest.mark.parametrize("prefix", [b"<html>blocked</html>", b"garbage", b"\xef\xbb\xbfX"])
def test_other_preamble_is_still_refused(tmp_path, monkeypatch, prefix):
    o = _orch(monkeypatch, prefix + _pdf_bytes(tmp_path))
    assert o._download_and_extract_pdf("https://x.test/a.pdf") is None


def test_error_page_without_pdf_is_refused(monkeypatch):
    o = _orch(monkeypatch, b"\xef\xbb\xbf<!DOCTYPE html><p>Access denied</p>")
    assert o._download_and_extract_pdf("https://x.test/a.pdf") is None


def test_pdf_marker_beyond_first_kilobyte_is_refused(tmp_path, monkeypatch):
    o = _orch(monkeypatch, b" " * 1100 + _pdf_bytes(tmp_path))
    assert o._download_and_extract_pdf("https://x.test/a.pdf") is None


def test_strip_leaves_a_normal_pdf_untouched(tmp_path):
    from orchestrator.orchestrator import _strip_pdf_preamble
    p = tmp_path / "n.pdf"
    body = _pdf_bytes(tmp_path)
    p.write_bytes(body)
    assert _strip_pdf_preamble(str(p), b"%PDF-") == (str(p), b"%PDF-")
    assert p.read_bytes() == body
