from __future__ import annotations

import csv
import hashlib
import re
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pytest

from _lib.catalog import ALL_SCENARIO_KEYS, DISTRACTORS, SCENARIOS
from _lib.history import (
    EXPORT_COLUMNS,
    HistoryGenerator,
    fnv32a,
    write_outputs,
)
from _lib.paths import SAMPLE_PIPELINES

NOW = date(2026, 11, 16)
KEY_RE = re.compile(
    r"^argo-wf-artifacts/(pl-[a-z0-9-]+-ns)/(\d{4})/(\d\d)/(\d\d)/"
    r"((?:sales-forecast|promo-uplift)-[a-z0-9]{5})/\5-([a-z-]+)-(\d+)/main\.log$"
)
FRAME_RE = re.compile(
    r'^  File "/code/(?P<rel>[^"]+)", line (?P<n>\d+), in \S+\n    (?P<text>.+)$', re.M
)


@pytest.fixture(scope="module")
def generated(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("history")
    incidents = HistoryGenerator(42, NOW, 240).generate(120)
    write_outputs(incidents, out, 42)
    return out


def _read(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _digest(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file():
            h.update(p.relative_to(root).as_posix().encode())
            h.update(p.read_bytes())
    return h.hexdigest()


def test_export_has_exact_columns(generated):
    with (generated / "servicenow_export.csv").open(encoding="utf-8") as fh:
        header = next(csv.reader(fh))
    assert header == EXPORT_COLUMNS


def test_deterministic_for_same_seed_and_now(generated, tmp_path):
    write_outputs(HistoryGenerator(42, NOW, 240).generate(120), tmp_path, 42)
    assert _digest(tmp_path) == _digest(generated)


def test_different_seed_differs(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    write_outputs(HistoryGenerator(1, NOW).generate(20), a, 1)
    write_outputs(HistoryGenerator(2, NOW).generate(20), b, 2)
    assert _digest(a) != _digest(b)


def test_short_description_format(generated):
    rows = _read(generated / "servicenow_export.csv")
    gt = {r["number"]: r for r in _read(generated / "ground_truth.csv")}
    pattern = re.compile(r"^(\S+) in (pl-[a-z0-9-]+-ns) failed for team : ([a-z][a-z0-9_-]+)$")
    with_wf = 0
    for row in rows:
        truth = gt[row["Number"]]
        m = pattern.match(row["Short Description"])
        if truth["workflow_in_short_description"] == "true":
            with_wf += 1
            assert m, row["Short Description"]
            assert m.groups() == (truth["workflow"], truth["namespace"], truth["team"])
        else:
            assert truth["workflow"] not in row["Short Description"]
            assert truth["workflow"] not in row["Description"]
    assert 0.8 * len(rows) < with_wf < len(rows)


def test_categories_and_junk(generated):
    gt = _read(generated / "ground_truth.csv")
    counts = Counter(r["scenario"] for r in gt)
    assert set(counts) == set(ALL_SCENARIO_KEYS)
    assert all(v >= 2 for v in counts.values())
    junk = [r for r in gt if r["junk"] == "true"]
    assert 0.05 * len(gt) <= len(junk) <= 0.18 * len(gt)
    export = {r["Number"]: r for r in _read(generated / "servicenow_export.csv")}
    for r in junk:
        assert export[r["number"]]["Close code"] in {
            "Duplicate",
            "Auto Closure",
            "Incident Raised in Error",
        }
    for r in gt:
        expected = (
            SCENARIOS[r["scenario"]].category
            if r["scenario"] in SCENARIOS
            else DISTRACTORS[r["scenario"]]
        )
        assert r["category"] == expected


def test_no_scenario_key_leaks_into_export_or_logs(generated):
    texts = [(generated / "servicenow_export.csv").read_text(encoding="utf-8")]
    texts += [p.read_text(encoding="utf-8") for p in (generated / "history_logs").rglob("*.log")]
    for key in ALL_SCENARIO_KEYS:
        pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(key)}(?![A-Za-z0-9_])", re.I)
        for text in texts:
            assert not pattern.search(text), key


def test_log_keys_follow_live_layout_and_pod_naming(generated):
    gt = _read(generated / "ground_truth.csv")
    seen = 0
    for r in gt:
        for key in filter(None, r["log_keys"].split(";")):
            m = KEY_RE.match(key)
            assert m, key
            ns, y, mo, d, wf, _template, _hash = m.groups()
            assert ns == r["namespace"] and wf == r["workflow"]
            created = datetime.fromisoformat(r["workflow_created"])
            assert (int(y), int(mo), int(d)) == (created.year, created.month, created.day)
            assert (generated / "history_logs" / key).exists()
            seen += 1
    assert seen > 0
    # Argo POD_NAMES=v2 hash (FNV-1a 32 of the node name)
    assert fnv32a("") == 0x811C9DC5


def test_retention_and_logless_failures(generated):
    for r in _read(generated / "ground_truth.csv"):
        created = datetime.fromisoformat(r["workflow_created"]).date()
        if (NOW - created).days > 241:
            assert r["has_logs"] == "false"
        if r["scenario"] in ("image_pull", "quota_exceeded") and r["has_logs"] == "true":
            failing = [k for k in r["log_keys"].split(";") if f"-{r['failed_step']}-" in k]
            assert failing == [], "pod never started, so there is no log for the failing step"
            assert r["primary_log_key"] == ""


def test_oom_logs_end_abruptly(generated):
    found = 0
    for r in _read(generated / "ground_truth.csv"):
        if r["scenario"] == "oom" and r["primary_log_key"]:
            text = (generated / "history_logs" / r["primary_log_key"]).read_text(encoding="utf-8")
            last = text.strip().splitlines()[-1]
            assert "Traceback" not in text and "step finished" not in text and " ERROR " not in text
            assert "materialised block" in last
            found += 1
    assert found >= 1


def test_retried_step_has_three_attempt_logs(generated):
    for r in _read(generated / "ground_truth.csv"):
        if r["scenario"] == "upstream_timeout" and r["has_logs"] == "true":
            attempts = [k for k in r["log_keys"].split(";") if "-publish-results-" in k]
            assert len(attempts) == 3
            return
    pytest.skip("no retained upstream outage in this sample")


def test_traceback_frames_point_at_real_code(generated):
    checked = 0
    for log in (generated / "history_logs").rglob("*.log"):
        text = log.read_text(encoding="utf-8")
        for m in FRAME_RE.finditer(text):
            src = (SAMPLE_PIPELINES / m["rel"]).read_text(encoding="utf-8").splitlines()
            actual = src[int(m["n"]) - 1].strip()
            if actual != m["text"]:
                # Only a deployed (broken) revision may differ: the bad deploy column swap.
                assert m["rel"] == "sales_forecast/feature_builder.py"
                assert re.sub(r'df\["\w+"\]', "X", actual) == re.sub(r'df\["\w+"\]', "X", m["text"])
            checked += 1
    assert checked > 50
