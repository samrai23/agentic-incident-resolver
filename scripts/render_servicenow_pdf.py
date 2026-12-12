"""Render a ServiceNow export CSV as a ServiceNow-style PDF report.

    python scripts/render_servicenow_pdf.py [--csv data/generated/servicenow_export.csv]
                                            [--out data/generated/servicenow_weekly_report.pdf]

Layout: landscape A3, the column header repeated on every page, and long records
split into several physical table rows. Only the first physical row of a record carries
its Number; the rest are *continuation rows* with an empty Number cell, and page breaks
may fall between them - exactly what the phase 4 PDF parser has to forward-fill.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A3, landscape
from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.platypus import LongTable, SimpleDocTemplate, TableStyle

from _lib.history import EXPORT_COLUMNS
from _lib.paths import GENERATED

FONT = "Helvetica"
FONT_BOLD = "Helvetica-Bold"
FONT_SIZE = 7
LEADING = 8.4
PAD = 3
MAX_LINES_PER_ROW = 8
# Column widths in points (sum 1142 = A3 landscape width 1190.55 - 2 x 24 margins).
WIDTHS = {
    "Number": 62,
    "Severity": 56,
    "Active": 34,
    "Short Description": 150,
    "Description": 180,
    "Updated": 66,
    "Created": 66,
    "Close code": 74,
    "Comments and Work notes": 236,
    "Steps taken to resolve the issue": 148,
    "Root Cause Category": 70,
}
HEADER_LABELS = {
    "Comments and Work notes": "Comments and\nWork notes",
    "Steps taken to resolve the issue": "Steps taken to\nresolve the issue",
    "Root Cause Category": "Root Cause\nCategory",
    "Short Description": "Short\nDescription",
}


def wrap(text: str, width_pt: float) -> list[str]:
    """Greedy word wrap using real font metrics; keeps explicit newlines."""
    usable = width_pt - 2 * PAD
    out: list[str] = []
    for para in (text or "").split("\n"):
        words = para.split(" ")
        line = ""
        for word in words:
            candidate = f"{line} {word}" if line else word
            if stringWidth(candidate, FONT, FONT_SIZE) <= usable:
                line = candidate
                continue
            if line:
                out.append(line)
            # Hard-split words longer than the column (paths, URLs, hashes).
            while stringWidth(word, FONT, FONT_SIZE) > usable:
                cut = len(word)
                while cut > 1 and stringWidth(word[:cut], FONT, FONT_SIZE) > usable:
                    cut -= 1
                out.append(word[:cut])
                word = word[cut:]
            line = word
        out.append(line)
    return out


def physical_rows(record: dict[str, str]) -> list[list[str]]:
    wrapped = {col: wrap(record.get(col, ""), WIDTHS[col]) for col in EXPORT_COLUMNS}
    n_lines = max(len(v) for v in wrapped.values())
    rows = []
    for start in range(0, n_lines, MAX_LINES_PER_ROW):
        row = []
        for col in EXPORT_COLUMNS:
            chunk = wrapped[col][start : start + MAX_LINES_PER_ROW]
            row.append("\n".join(chunk))
        rows.append(row)
    return rows


def render(csv_path: Path, out_path: Path, title: str | None = None) -> dict[str, int]:
    with csv_path.open(encoding="utf-8", newline="") as fh:
        records = list(csv.DictReader(fh))
    missing = [c for c in EXPORT_COLUMNS if records and c not in records[0]]
    if missing:
        raise ValueError(f"CSV is missing column(s): {missing}")

    data: list[list[str]] = [[HEADER_LABELS.get(c, c) for c in EXPORT_COLUMNS]]
    continuation = 0
    for rec in records:
        rows = physical_rows(rec)
        continuation += len(rows) - 1
        data.extend(rows)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    heading = title or "Incident export - resolved incidents"

    def on_page(canvas, doc) -> None:
        canvas.saveState()
        canvas.setFont(FONT_BOLD, 10)
        canvas.drawString(24, doc.pagesize[1] - 20, f"ServiceNow  |  {heading}")
        canvas.setFont(FONT, 7)
        canvas.drawRightString(
            doc.pagesize[0] - 24, doc.pagesize[1] - 20, f"Generated {generated}  -  page {doc.page}"
        )
        canvas.restoreState()

    doc = SimpleDocTemplate(
        str(out_path),
        pagesize=landscape(A3),
        leftMargin=24,
        rightMargin=24,
        topMargin=30,
        bottomMargin=20,
        title=heading,
        author="incident-copilot (synthetic data)",
    )
    table = LongTable(
        data, colWidths=[WIDTHS[c] for c in EXPORT_COLUMNS], repeatRows=1, splitByRow=1
    )
    table.setStyle(
        TableStyle(
            [
                ("FONT", (0, 0), (-1, -1), FONT, FONT_SIZE, LEADING),
                ("FONT", (0, 0), (-1, 0), FONT_BOLD, FONT_SIZE, LEADING),
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#d9e2ec")),
                ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#7b8794")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), PAD),
                ("RIGHTPADDING", (0, 0), (-1, -1), PAD),
                ("TOPPADDING", (0, 0), (-1, -1), 2),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
            ]
        )
    )
    doc.build([table], onFirstPage=on_page, onLaterPages=on_page)
    return {"records": len(records), "continuation_rows": continuation}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--csv", type=Path, default=GENERATED / "servicenow_export.csv")
    ap.add_argument("--out", type=Path, default=GENERATED / "servicenow_weekly_report.pdf")
    ap.add_argument("--title", default=None)
    args = ap.parse_args(argv)
    stats = render(args.csv, args.out, args.title)
    print(
        f"rendered {stats['records']} incidents ({stats['continuation_rows']} continuation rows) "
        f"to {args.out}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
