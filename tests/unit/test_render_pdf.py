from __future__ import annotations

import csv
import re
from datetime import date

import pdfplumber
import pytest

from _lib.history import EXPORT_COLUMNS, HistoryGenerator, write_outputs
from render_servicenow_pdf import HEADER_LABELS, render, wrap


@pytest.fixture(scope="module")
def rendered(tmp_path_factory):
    out = tmp_path_factory.mktemp("pdf")
    write_outputs(HistoryGenerator(7, date(2026, 11, 16)).generate(30), out, 7)
    pdf = out / "report.pdf"
    stats = render(out / "servicenow_export.csv", pdf)
    with (out / "servicenow_export.csv").open(encoding="utf-8", newline="") as fh:
        records = list(csv.DictReader(fh))
    return pdf, stats, records


def test_landscape_a3_with_header_on_every_page(rendered):
    pdf, _, _ = rendered
    header0 = HEADER_LABELS.get(EXPORT_COLUMNS[0], EXPORT_COLUMNS[0])
    with pdfplumber.open(pdf) as doc:
        assert len(doc.pages) >= 2
        for page in doc.pages:
            assert round(page.width) == 1191 and round(page.height) == 842
            table = page.extract_table()
            assert table and table[0][0] == header0
            assert table[0][-1].replace("\n", " ") == "Root Cause Category"


def test_continuation_rows_forward_fill_to_original_records(rendered):
    pdf, stats, records = rendered
    assert stats["continuation_rows"] > 0
    rows = []
    with pdfplumber.open(pdf) as doc:
        for page in doc.pages:
            rows.extend(page.extract_table()[1:])  # drop the repeated header
    numbers, continuation = [], 0
    for row in rows:
        if re.fullmatch(r"INC\d+", (row[0] or "").strip()):
            numbers.append(row[0].strip())
        else:
            continuation += 1
    assert continuation == stats["continuation_rows"]
    assert numbers == [r["Number"] for r in records]


def test_wrap_respects_width_and_newlines():
    lines = wrap("alpha beta\n" + "x" * 300, 80)
    assert lines[0] == "alpha beta"
    assert len(lines) > 3
    assert "".join(lines[1:]) == "x" * 300
