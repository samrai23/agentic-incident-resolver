from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

import inject_fault
import reset
from _lib.faults import DATA_FAULTS
from _lib.marts import LocalMartStore, SeedParams, build_table, read_table


@pytest.mark.parametrize("scenario", sorted(DATA_FAULTS))
def test_inject_data_fault_starts_from_healthy(mart_dir, scenario, seed_params):
    store = LocalMartStore(mart_dir)
    table, _ = DATA_FAULTS[scenario]
    client = "freshmart" if table in ("transactions", "sku_catalog") else "urbancart"
    inject_fault.inject_data_fault(store, scenario, client, np.random.default_rng(3))
    first = read_table(store, client, table)
    # Injecting twice must not compound: each injection starts from the healthy table.
    inject_fault.inject_data_fault(store, scenario, client, np.random.default_rng(3))
    pd.testing.assert_frame_equal(read_table(store, client, table), first)
    assert not first.equals(build_table(seed_params, client, table))


def test_cli_records_ground_truth(mart_dir, tmp_path, monkeypatch):
    log = tmp_path / "injected.jsonl"
    monkeypatch.setattr(inject_fault, "INJECTED_LOG", log)
    monkeypatch.setattr(inject_fault, "record", lambda e, path=log: _append(e, path))
    assert inject_fault.main(["null_keys", "--local", str(mart_dir), "--seed", "1"]) == 0
    entry = json.loads(log.read_text().strip())
    assert {"scenario", "client", "pipeline", "injected_at"} <= set(entry)
    assert entry["scenario"] == "null_keys" and entry["client"] == "urbancart"
    assert entry["pipeline"] == "promo-uplift"


def _append(entry, path):
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")


def test_reset_marts_restores_every_table(mart_dir, seed_params: SeedParams):
    store = LocalMartStore(mart_dir)
    for scenario in DATA_FAULTS:
        table, _ = DATA_FAULTS[scenario]
        client = "freshmart" if table != "promotions" else "urbancart"
        inject_fault.inject_data_fault(store, scenario, client, np.random.default_rng(0))
    assert reset.main(["--only", "marts", "--local", str(mart_dir)]) == 0
    for client in ("freshmart", "urbancart"):
        for table in ("transactions", "sku_catalog", "promotions"):
            pd.testing.assert_frame_equal(
                read_table(store, client, table), build_table(seed_params, client, table)
            )


def test_list_scenarios(capsys):
    assert inject_fault.main(["--list"]) == 0
    out = capsys.readouterr().out
    for s in ("missing_dates", "bad_deploy", "upstream_timeout"):
        assert s in out
