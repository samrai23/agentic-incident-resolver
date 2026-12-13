"""Render a ServiceNow export CSV as a ServiceNow-style PDF report.

    python scripts/render_servicenow_pdf.py [--csv data/generated/servicenow_export.csv]
                                            [--out data/generated/servicenow_weekly_report.pdf]

The renderer lives in `pipeline.knowledge.report_pdf` (the weekly kb-refresh uses it too);
this script renders the generated history for local inspection.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from _lib.paths import GENERATED
from pipeline.knowledge.report_pdf import HEADER_LABELS, render, wrap  # noqa: F401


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
