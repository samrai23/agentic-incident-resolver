#!/usr/bin/env python
"""Load the synthetic incident history into the ITSM as resolved incidents.

    python scripts/seed_servicenow.py                  # data/generated/servicenow_export.csv
    python scripts/seed_servicenow.py --limit 20 --dry-run

SERVICENOW_MODE=mock: rows go to the mock's /admin/import, which keeps the original INC
numbers and dates (so the weekly export reproduces the history exactly). Idempotent.

SERVICENOW_MODE=pdi: rows are created through the Table API with the shared client. A
developer instance assigns its own numbers and timestamps; each row's history number is
stored as `correlation_id = history-<INC>` so re-runs skip rows already loaded. Custom
`u_*` fields fall back to work notes when the instance lacks them.
"""

from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

import httpx

from _lib.paths import GENERATED
from incident_copilot.clients.servicenow import HttpServiceNowClient
from incident_copilot.models import SNIncidentCreate
from incident_copilot.settings import MissingSettings, Settings, load_settings

DEFAULT_CSV = GENERATED / "servicenow_export.csv"
BATCH = 50


def read_rows(path: Path, limit: int | None) -> list[dict[str, str]]:
    if not path.exists():
        raise SystemExit(f"{path} not found: run `make data` first")
    with path.open(encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    return rows[:limit] if limit else rows


def seed_mock(
    s: Settings, rows: list[dict[str, str]], transport: httpx.BaseTransport | None = None
) -> tuple[int, int]:
    created = skipped = 0
    with httpx.Client(
        base_url=s.servicenow_url,
        auth=(s.servicenow_user, s.servicenow_password.get_secret_value()),
        timeout=60,
        transport=transport,
    ) as http:
        for i in range(0, len(rows), BATCH):
            r = http.post("/admin/import", json=rows[i : i + BATCH])
            if r.status_code == 404:
                raise SystemExit(
                    f"{s.servicenow_url} has no /admin/import: is SERVICENOW_MODE right?"
                )
            r.raise_for_status()
            created += r.json()["created"]
            skipped += r.json()["skipped"]
    return created, skipped


def seed_pdi(s: Settings, rows: list[dict[str, str]]) -> tuple[int, int]:
    created = skipped = 0
    with HttpServiceNowClient.from_settings(s) as client:
        for row in rows:
            inc, new = client.ensure_incident(
                SNIncidentCreate(
                    short_description=row["Short Description"][:160],
                    description=row["Description"],
                    severity=(row.get("Severity") or "3")[:1],
                    correlation_id=f"history-{row['Number']}",
                    correlation_display="incident-copilot history seed",
                )
            )
            if not new:
                skipped += 1
                continue
            client.update_incident(
                inc.sys_id,
                {
                    "work_notes": f"Imported from history {row['Number']} "
                    f"(created {row['Created']}).\n\n{row['Comments and Work notes']}",
                    "state": "6",
                    "close_code": row["Close code"] or "Solved (Permanently)",
                    "close_notes": row["Steps taken to resolve the issue"] or "imported",
                },
            )
            client.set_custom_fields(
                inc.number,
                {
                    "u_root_cause_category": row["Root Cause Category"],
                    "u_steps_to_resolve": row["Steps taken to resolve the issue"],
                },
            )
            created += 1
    return created, skipped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    rows = read_rows(args.csv, args.limit)
    s = load_settings()
    try:
        s.require("seed_servicenow", "servicenow")
    except MissingSettings as exc:
        print(f"seed_servicenow: {exc} (run `make cluster-up` once to generate mock ones)")
        return 2
    target = f"{s.servicenow_mode} at {s.servicenow_url}"
    if args.dry_run:
        print(f"would load {len(rows)} resolved incidents into {target}")
        return 0
    seed = seed_mock if s.servicenow_mode == "mock" else seed_pdi
    created, skipped = seed(s, rows)
    print(f"ITSM ({target}): {created} incidents loaded, {skipped} already present")
    return 0


if __name__ == "__main__":
    sys.exit(main())
