"""Run the real sample-pipeline steps against local marts.

Each injected scenario must make the expected step fail with the expected error, for
real - there is no flag anywhere in the pipeline code.
"""

from __future__ import annotations

import http.server
import importlib.util
import re
import shutil
import threading
from pathlib import Path

import numpy as np
import pytest

from _lib import faults
from _lib.marts import LocalMartStore, read_table, write_table
from _lib.paths import SAMPLE_PIPELINES
from common.runtime import run_step
from promo_uplift import load_promos, publish_results, uplift_calc
from sales_forecast import feature_builder, input_sanity, train_model

LOG_LINE = re.compile(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z (INFO|WARN|ERROR) \[[a-z-]+\] .+$")


def _mutate(mart_dir: Path, client: str, scenario: str, seed: int = 1) -> dict:
    table, fn = faults.DATA_FAULTS[scenario]
    store = LocalMartStore(mart_dir)
    broken, details = fn(read_table(store, client, table), np.random.default_rng(seed))
    write_table(store, client, table, broken)
    return details


class _ResultsHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(202)
        self.end_headers()
        self.wfile.write(b'{"accepted": true}')

    def log_message(self, *args):
        pass


@pytest.fixture
def results_server():
    srv = http.server.HTTPServer(("127.0.0.1", 0), _ResultsHandler)
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{srv.server_address[1]}/results"
    srv.shutdown()


def _closed_port_url() -> str:
    import socket

    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return f"http://127.0.0.1:{port}/results"


# ----------------------------------------------------------------------- healthy runs
def test_sales_forecast_healthy(pipeline_env, capsys):
    pipeline_env("freshmart")
    run_step("input-sanity", input_sanity.main)
    run_step("feature-builder", feature_builder.main)
    run_step("train-model", train_model.main)
    out = capsys.readouterr().out.strip().splitlines()
    assert all(LOG_LINE.match(line) for line in out), out
    assert sum("deprecated" in line and " WARN " in line for line in out) == 3 * 3


def test_promo_uplift_healthy(pipeline_env, results_server, monkeypatch):
    pipeline_env("urbancart")
    monkeypatch.setenv("RESULTS_API_URL", results_server)
    run_step("load-promos", load_promos.main)
    run_step("uplift-calc", uplift_calc.main)
    run_step("publish-results", publish_results.main)


# ----------------------------------------------------------------------- scenarios
def test_missing_dates_fails_input_sanity(pipeline_env, capsys):
    mart = pipeline_env("freshmart")
    details = _mutate(mart, "freshmart", "missing_dates")
    with pytest.raises(AssertionError) as exc:
        run_step("input-sanity", input_sanity.main)
    for week in details["weeks_removed"]:
        assert week in str(exc.value)
    assert "ERROR [input-sanity] step failed: AssertionError" in capsys.readouterr().out


def test_schema_drift_passes_sanity_then_fails_feature_builder(pipeline_env):
    mart = pipeline_env("freshmart")
    _mutate(mart, "freshmart", "schema_drift")
    run_step("input-sanity", input_sanity.main)  # must still pass
    with pytest.raises(KeyError, match="store_id"):
        run_step("feature-builder", feature_builder.main)


def test_oom_catalogue_exceeds_container_limit(pipeline_env):
    mart = pipeline_env("freshmart")
    limit = 512 * 1024**2
    healthy = read_table(LocalMartStore(mart), "freshmart", "sku_catalog")
    assert train_model.estimate_bytes(len(healthy), 52) < 64 * 1024**2
    _mutate(mart, "freshmart", "oom")
    broken = read_table(LocalMartStore(mart), "freshmart", "sku_catalog")
    assert train_model.estimate_bytes(len(broken), 52) > 4 * limit
    # Earlier steps are unaffected by the catalogue.
    run_step("input-sanity", input_sanity.main)
    run_step("feature-builder", feature_builder.main)


def test_null_keys_fails_load_promos(pipeline_env):
    mart = pipeline_env("urbancart")
    details = _mutate(mart, "urbancart", "null_keys")
    with pytest.raises(ValueError, match=rf"{details['null_rows']} row\(s\) with null promo_id"):
        run_step("load-promos", load_promos.main)


def test_zero_baseline_fails_uplift_calc(pipeline_env):
    mart = pipeline_env("urbancart")
    _mutate(mart, "urbancart", "zero_baseline")
    run_step("load-promos", load_promos.main)  # data is valid
    with pytest.raises(ZeroDivisionError):
        run_step("uplift-calc", uplift_calc.main)


def test_upstream_down_times_out(pipeline_env, monkeypatch):
    pipeline_env("urbancart")
    monkeypatch.setenv("RESULTS_API_URL", _closed_port_url())
    monkeypatch.setenv("RESULTS_API_DEADLINE_S", "1.5")
    monkeypatch.setattr(publish_results, "RETRY_PAUSE_S", 0.2)
    run_step("load-promos", load_promos.main)
    run_step("uplift-calc", uplift_calc.main)
    with pytest.raises(TimeoutError, match="did not complete within 2s"):
        run_step("publish-results", publish_results.main)


def test_bad_deploy_breaks_feature_builder(pipeline_env, tmp_path):
    pipeline_env("freshmart")
    broken_pkg = tmp_path / "deployed" / "sales_forecast"
    shutil.copytree(SAMPLE_PIPELINES / "sales_forecast", broken_pkg)
    target = broken_pkg / "feature_builder.py"
    target.write_text(faults.apply_bad_deploy(target.read_text(encoding="utf-8")), encoding="utf-8")
    spec = importlib.util.spec_from_file_location("deployed_feature_builder", target)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with pytest.raises(KeyError, match="unit_qty"):
        run_step("feature-builder", module.main)


def test_pipeline_code_reads_no_scenario_flags():
    """Leak guard: pipeline code must not know the scenario names."""
    from _lib.catalog import ALL_SCENARIO_KEYS

    for path in SAMPLE_PIPELINES.rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        for key in ALL_SCENARIO_KEYS:
            assert not re.search(rf"(?<![A-Za-z0-9_]){key}(?![A-Za-z0-9_])", text, re.I), (
                path,
                key,
            )
