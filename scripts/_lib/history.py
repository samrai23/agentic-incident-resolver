"""Synthetic two-year incident history: ServiceNow export, ground truth and archived logs.

Design rules (BUILD_SPEC section 8):
* deterministic for the same ``seed`` and ``now``;
* the export and the logs never contain a scenario key (enforced by tests);
* logs follow the live format ``<ISO ts> <LEVEL> [<step>] <msg>`` and the live S3 key
  layout; tracebacks point at the real files/lines under sample-pipelines/;
* pod names follow Argo POD_NAMES=v2: ``<workflow>-<template>-<fnv32a(node name)>``;
* OOM logs end abruptly; image-pull and quota incidents have no log at all;
* incidents older than the log retention window have no logs.
"""

from __future__ import annotations

import json
import random
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from _lib.catalog import DISTRACTORS, PIPELINES, SCENARIOS
from _lib.paths import SAMPLE_PIPELINES

sys.path.insert(0, str(SAMPLE_PIPELINES))
from common.runtime import _NOISE
from pipeline.knowledge.columns import (
    CATEGORY_LABELS,
    EXPORT_COLUMNS,
    JUNK_CLOSE_CODES,
)

GROUND_TRUTH_COLUMNS = [
    "number",
    "scenario",
    "category",
    "client",
    "team",
    "namespace",
    "pipeline",
    "workflow",
    "failed_step",
    "failure_kind",
    "workflow_created",
    "incident_created",
    "workflow_in_short_description",
    "has_logs",
    "primary_log_key",
    "log_keys",
    "error_signature_hint",
    "junk",
]


# Clients appearing in history (two of them only exist historically).
HISTORY_CLIENTS = [
    ("freshmart", "forecasting", "sales-forecast"),
    ("urbancart", "promo-analytics", "promo-uplift"),
    ("greenleaf", "forecasting", "sales-forecast"),
    ("pantryplus", "promo-analytics", "promo-uplift"),
]

SCENARIO_WEIGHTS = {
    "missing_dates": 14,
    "schema_drift": 12,
    "oom": 12,
    "null_keys": 12,
    "zero_baseline": 8,
    "upstream_timeout": 14,
    "bad_deploy": 10,
    "permission_denied": 7,
    "quota_exceeded": 5,
    "image_pull": 6,
}

ENGINEERS = ["A. Kowalski", "M. Okafor", "J. Lindqvist", "S. Haddad", "R. Tanaka", "L. Moreau"]
SEVERITIES = ["1 - Critical", "2 - High", "3 - Moderate", "4 - Low"]
K8S_SUFFIX_ALPHABET = "bcdfghjklmnpqrstvwxz2456789"
SITE = "/usr/local/lib/python3.11/site-packages"
S3_HOST = "seaweedfs.storage.svc.cluster.local:8333"
RESULTS_URL = "http://results-api.pl-urbancart-ns.svc.cluster.local/results"


# --------------------------------------------------------------------------- helpers
def fnv32a(text: str) -> int:
    h = 0x811C9DC5
    for b in text.encode():
        h ^= b
        h = (h * 0x01000193) & 0xFFFFFFFF
    return h


def pod_name(workflow: str, template: str, node_name: str) -> str:
    return f"{workflow}-{template}-{fnv32a(node_name)}"


def log_prefix(namespace: str, workflow: str, wf_created: datetime) -> str:
    return (
        f"argo-wf-artifacts/{namespace}/{wf_created:%Y}/{wf_created:%m}/{wf_created:%d}/{workflow}"
    )


def iso_ms(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def snow_ts(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _source_line(rel: str, needle: str) -> tuple[int, str]:
    for i, line in enumerate((SAMPLE_PIPELINES / rel).read_text(encoding="utf-8").splitlines(), 1):
        if needle in line:
            return i, line.strip()
    raise ValueError(
        f"{needle!r} not found in sample-pipelines/{rel}; update scripts/_lib/history.py"
    )


def code_frame(rel: str, needle: str, func: str, shown: str | None = None) -> str:
    n, text = _source_line(rel, needle)
    return f'  File "/code/{rel}", line {n}, in {func}\n    {shown or text}'


def raise_frame(rel: str, needle: str, func: str) -> str:
    """Frame for the ``raise`` statement whose message contains ``needle``.

    Python reports the first line of a multi-line statement, so walk back to it.
    """
    n, _ = _source_line(rel, needle)
    src = (SAMPLE_PIPELINES / rel).read_text(encoding="utf-8").splitlines()
    start = n
    while start > 1 and not src[start - 1].strip().startswith("raise"):
        start -= 1
    return f'  File "/code/{rel}", line {start}, in {func}\n    {src[start - 1].strip()}'


def lib_frame(path: str, line: int, func: str, text: str) -> str:
    return f'  File "{SITE}/{path}", line {line}, in {func}\n    {text}'


def entry_frames(pkg: str, file: str, main_needle: str) -> list[str]:
    rel = f"{pkg}/{file}"
    return [
        code_frame(rel, "run_step(STEP, main)", "<module>"),
        code_frame("common/runtime.py", "main(log)", "run_step"),
        code_frame(rel, main_needle, "main"),
    ]


def traceback(frames: list[str], final: str, cause: str | None = None) -> str:
    body = "Traceback (most recent call last):\n" + "\n".join(frames) + "\n" + final
    if cause:
        body = (
            cause
            + "\n\nThe above exception was the direct cause of the following exception:\n\n"
            + body
        )
    return body


PANDAS_GETITEM_CAUSE = (
    "Traceback (most recent call last):\n"
    + lib_frame(
        "pandas/core/indexes/base.py", 3805, "get_loc", "return self._engine.get_loc(casted_key)"
    )
    + '\n  File "index.pyx", line 167, in pandas._libs.index.IndexEngine.get_loc'
    + '\n  File "index.pyx", line 196, in pandas._libs.index.IndexEngine.get_loc'
    + '\n  File "pandas/_libs/hashtable_class_helper.pxi", line 7081, in '
    "pandas._libs.hashtable.PyObjectHashTable.get_item"
    + '\n  File "pandas/_libs/hashtable_class_helper.pxi", line 7089, in '
    "pandas._libs.hashtable.PyObjectHashTable.get_item" + "\nKeyError: '{col}'"
)


# --------------------------------------------------------------------------- model
@dataclass
class StepLog:
    template: str
    node_name: str
    lines: list[str]  # already formatted


@dataclass
class Incident:
    number: str
    scenario: str
    category: str
    client: str
    team: str
    pipeline: str
    workflow: str
    failed_step: str
    failure_kind: str
    wf_created: datetime
    created: datetime
    updated: datetime
    severity: str
    close_code: str
    junk: bool
    workflow_in_short: bool
    final_message: str
    error_hint: str
    rca: str
    steps: str
    notes: list[tuple[datetime, str, str]] = field(default_factory=list)
    step_logs: list[StepLog] = field(default_factory=list)
    has_logs: bool = True

    @property
    def namespace(self) -> str:
        return f"pl-{self.client}-ns"

    def log_files(self) -> dict[str, str]:
        if not self.has_logs:
            return {}
        prefix = log_prefix(self.namespace, self.workflow, self.wf_created)
        out: dict[str, str] = {}
        for sl in self.step_logs:
            key = f"{prefix}/{pod_name(self.workflow, sl.template, sl.node_name)}/main.log"
            out[key] = "\n".join(sl.lines) + "\n"
        return out

    def primary_log_key(self) -> str:
        files = self.log_files()
        if not files:
            return ""
        prefix = log_prefix(self.namespace, self.workflow, self.wf_created)
        failing = [sl for sl in self.step_logs if sl.template == self.failed_step]
        if not failing:
            return ""
        last = failing[-1]
        return f"{prefix}/{pod_name(self.workflow, last.template, last.node_name)}/main.log"

    def short_description(self) -> str:
        if self.workflow_in_short:
            return f"{self.workflow} in {self.namespace} failed for team : {self.team}"
        return f"Argo pipeline failure in {self.namespace} for team : {self.team}"

    def description(self, issue_id: str) -> str:
        lines = [
            f"New Relic issue {issue_id} ACTIVATED",
            "Policy: Argo pipeline failures",
            "Condition: ArgoWorkflowFailure count > 0",
        ]
        if self.workflow_in_short:
            lines.append(f"Entity: {self.workflow}")
        lines.append(f"Namespace: {self.namespace}")
        lines.append(f"finalMessage: {self.final_message}")
        return "\n".join(lines)

    def work_notes_text(self) -> str:
        return "\n\n".join(
            f"{snow_ts(ts)} - {who} (Work notes)\n{text}" for ts, who, text in self.notes
        )


# --------------------------------------------------------------------------- generator
class HistoryGenerator:
    def __init__(self, seed: int, now: date, log_retention_days: int = 240) -> None:
        self.rng = random.Random(seed)
        self.now = datetime(now.year, now.month, now.day, 6, 0, tzinfo=timezone.utc)
        self.retention = timedelta(days=log_retention_days)

    # -- small random helpers
    def _choice(self, seq):
        return seq[self.rng.randrange(len(seq))]

    def _suffix(self) -> str:
        return "".join(self._choice(K8S_SUFFIX_ALPHABET) for _ in range(5))

    def _hex(self, n: int) -> str:
        return "".join(self._choice("0123456789abcdef") for _ in range(n))

    def _client_for(self, pipeline: str | None) -> tuple[str, str, str]:
        options = [c for c in HISTORY_CLIENTS if pipeline is None or c[2] == pipeline]
        weights = [3 if c[0] in ("freshmart", "urbancart") else 1 for c in options]
        return self.rng.choices(options, weights=weights, k=1)[0]

    # -- logs
    def _lines(
        self, step: str, t0: datetime, msgs: list[tuple[str, str]], client: str
    ) -> tuple[list[str], datetime]:
        t = t0
        out: list[str] = []

        def emit(level: str, msg: str) -> None:
            nonlocal t
            t += timedelta(milliseconds=self.rng.randint(3, 400))
            out.append(f"{iso_ms(t)} {level} [{step}] {msg}")

        emit("INFO", f"starting step client={client}")
        for noise in _NOISE:
            emit("WARN", noise)
        for level, msg in msgs:
            if level == "RAW":
                out.append(msg)
            else:
                if level == "SLEEP":
                    t += timedelta(seconds=float(msg))
                    continue
                emit(level, msg)
        return out, t

    def _healthy_msgs(
        self, step: str, ns: str, wf: str, wf_created: datetime
    ) -> list[tuple[str, str]]:
        work = f"s3://argo-artifacts/work/{ns}/{wf}"
        n_promos = 40
        day = wf_created.date()
        last = day - timedelta(days=day.weekday() + 7)
        first = last - timedelta(days=7 * 51)
        table = {
            "input-sanity": [
                ("INFO", f"transactions rows=416 first_week={first} last_week={last}"),
                ("INFO", "weekly coverage complete: 52 weeks"),
            ],
            "feature-builder": [
                (
                    "INFO",
                    "loaded transactions: 416 rows, columns=['store_id', 'week_start', 'sales', 'units']",
                ),
                ("INFO", f"wrote 416 feature rows to {work}/features.parquet"),
            ],
            "train-model": [
                ("INFO", "sku catalogue: 1200 skus across 8 stores"),
                ("INFO", "building design matrix: 1200 skus x 52 weeks x 24 features"),
                ("INFO", "materialised block 1/1"),
                (
                    "INFO",
                    f"model trained on 1200 skus; coefficients written to {work}/model.parquet",
                ),
            ],
            "load-promos": [
                ("INFO", f"loaded promotions: {n_promos} rows for 8 stores"),
                ("INFO", f"wrote {n_promos} validated promotions to {work}/promos.parquet"),
            ],
            "uplift-calc": [
                ("INFO", f"computing uplift for {n_promos} promotions"),
                (
                    "INFO",
                    f"mean uplift {self.rng.uniform(12, 31):.2f}% written to {work}/uplift.parquet",
                ),
            ],
            "publish-results": [
                ("INFO", f"publishing {n_promos} promotion results to {RESULTS_URL}"),
                ("INFO", "results-api accepted the results (HTTP 202)"),
            ],
        }[step]
        return [*table, ("INFO", "step finished")]

    # -- scenario specifics: returns (failure msgs, failure_kind, node message, hint, rca, steps)
    def _failure(self, scenario: str, pipeline: str, step: str, inc: dict) -> dict:
        rng = self.rng
        client = inc["client"]
        wf_day = inc["wf_created"].date()
        if scenario == "missing_dates":
            k = rng.randint(1, 4)
            last_monday = wf_day - timedelta(days=wf_day.weekday() + 7)
            weeks = [(last_monday - timedelta(days=7 * i)).isoformat() for i in range(k, 0, -1)]
            msg = f"transactions has {k} missing week(s): {', '.join(weeks)}"
            tb = traceback(
                entry_frames("sales_forecast", "input_sanity.py", "assert not gaps"),
                f"AssertionError: {msg}",
            )
            first = (last_monday - timedelta(days=7 * 51)).isoformat()
            return dict(
                msgs=[
                    (
                        "INFO",
                        f"transactions rows={416 - 8 * k} first_week={first} last_week={last_monday}",
                    ),
                    ("ERROR", f"step failed: AssertionError: {msg}"),
                    ("RAW", tb),
                ],
                kind="python_exception",
                hint=f"AssertionError: {msg}",
                rca=self._choice(
                    [
                        f"The upstream weekly load into the {client} transactions mart skipped {k} week(s) "
                        f"({', '.join(weeks)}). input-sanity correctly refused to train on incomplete history.",
                        f"Nightly extract job for {client} failed silently during a source-system maintenance window, "
                        f"leaving a gap of {k} week(s) in transactions before the latest week.",
                    ]
                ),
                steps="Backfilled the missing weeks from the source extract, verified weekly row counts per store, "
                "and re-submitted the workflow, which completed successfully.",
            )
        if scenario in ("schema_drift", "bad_deploy"):
            return self._keyerror_failure(scenario, client)
        if scenario == "oom":
            factor = rng.choice([40, 120, 250, 400])
            n = 1200 * factor
            blocks = (n + 1999) // 2000
            done = rng.randint(4, 24)
            msgs = [
                ("INFO", f"sku catalogue: {n} skus across 8 stores"),
                ("INFO", f"building design matrix: {n} skus x 52 weeks x 24 features"),
            ]
            shown_blocks = list(range(0, done, 10))
            for i in shown_blocks:
                msgs.append(("INFO", f"materialised block {i + 1}/{blocks}"))
            last_block = shown_blocks[-1] + 1
            return dict(
                msgs=msgs,
                kind="oom_killed",
                node_message="OOMKilled (exit code 137)",
                hint=(
                    "OOMKilled exit 137 in step train-model; log ends: "
                    f"materialised block {last_block}/{blocks}"
                ),
                rca=self._choice(
                    [
                        f"The {client} SKU catalogue grew to about {n:,} rows after an assortment reload; the dense "
                        "design matrix in train-model exceeded the 512Mi container limit and the pod was OOMKilled.",
                        f"A duplicated SKU feed multiplied sku_catalog by {factor}x, so train-model ran out of memory "
                        "(exit 137, no traceback).",
                    ]
                ),
                steps="Deduplicated the SKU catalogue at source and re-ran; follow-up ticket raised to build the "
                "design matrix per store instead of materialising it all at once.",
            )
        if scenario == "null_keys":
            if rng.random() < 0.75:
                n = rng.randint(3, 11)
                msg = f"promotions has {n} row(s) with null promo_id; promotions cannot be keyed"
                needle = "promotions cannot be keyed"
                rca = rng.choice(
                    [
                        f"The promotions feed for {client} delivered {n} rows without promo_id after a vendor template change.",
                        f"Manual promo upload for {client} left promo_id blank on {n} rows; load-promos validation rejected the file.",
                    ]
                )
            else:
                n = rng.randint(2, 6)
                msg = f"promotions has {n} duplicate promo_id value(s)"
                needle = "duplicate promo_id value(s)"
                rca = f"The promotions extract for {client} was loaded twice for one store, producing {n} duplicate promo_id values."
            frames = [
                *entry_frames("promo_uplift", "load_promos.py", "clean = validate(promos)"),
                raise_frame("promo_uplift/load_promos.py", needle, "validate"),
            ]
            return dict(
                msgs=[
                    ("INFO", f"loaded promotions: {40 + rng.randint(0, 6)} rows for 8 stores"),
                    ("ERROR", f"step failed: ValueError: {msg}"),
                    ("RAW", traceback(frames, f"ValueError: {msg}")),
                ],
                kind="python_exception",
                hint=f"ValueError: {msg}",
                rca=rca,
                steps="Corrected the promotions file with the vendor, re-loaded the mart and re-ran promo-uplift.",
            )
        if scenario == "zero_baseline":
            store = f"S{rng.randint(9, 14):03d}"
            frames = [
                *entry_frames("promo_uplift", "uplift_calc.py", "result = compute_uplift(promos)"),
                code_frame(
                    "promo_uplift/uplift_calc.py", 'out["uplift_pct"] = [', "compute_uplift"
                ),
                code_frame("promo_uplift/uplift_calc.py", "uplift_pct(p, b)", "<listcomp>"),
                code_frame(
                    "promo_uplift/uplift_calc.py",
                    "return (promo_sales - baseline_sales)",
                    "uplift_pct",
                ),
            ]
            return dict(
                msgs=[
                    ("INFO", f"computing uplift for {40 + rng.randint(2, 3)} promotions"),
                    ("ERROR", "step failed: ZeroDivisionError: float division by zero"),
                    ("RAW", traceback(frames, "ZeroDivisionError: float division by zero")),
                ],
                kind="python_exception",
                hint="ZeroDivisionError: float division by zero",
                rca=rng.choice(
                    [
                        f"New store {store} for {client} had baseline_sales = 0 because it has no sales history yet; "
                        "uplift_pct() divides by the baseline without a guard.",
                        "uplift_pct in promo_uplift/uplift_calc.py has no zero-baseline guard; a newly opened store "
                        "with no baseline crashed the step.",
                    ]
                ),
                steps="Temporarily excluded the new store from the run; code fix to return None/NaN when "
                "baseline_sales is 0 was merged afterwards.",
            )
        if scenario == "upstream_timeout":
            last = rng.choice(
                [
                    "ConnectionRefusedError: [Errno 111] Connection refused",
                    "ConnectionRefusedError: [Errno 111] Connection refused",
                    "HTTP 503",
                    "TimeoutError: timed out",
                ]
            )
            msg = f"POST {RESULTS_URL} did not complete within 30s (last error: {last})"
            frames = [
                *entry_frames(
                    "promo_uplift",
                    "publish_results.py",
                    "status = post_with_deadline(url, payload, deadline, log)",
                ),
                code_frame(
                    "promo_uplift/publish_results.py", "raise TimeoutError(", "post_with_deadline"
                ),
            ]
            attempt_msgs = [("INFO", f"publishing 40 promotion results to {RESULTS_URL}")]
            for _ in range(15):
                attempt_msgs.append(("WARN", f"results-api not reachable ({last}); retrying in 2s"))
                attempt_msgs.append(("SLEEP", "2"))
            attempt_msgs += [
                ("ERROR", f"step failed: TimeoutError: {msg}"),
                ("RAW", traceback(frames, f"TimeoutError: {msg}")),
            ]
            return dict(
                msgs=attempt_msgs,
                kind="timeout",
                attempts=3,
                hint=f"TimeoutError: {msg}",
                rca=rng.choice(
                    [
                        "results-api had zero ready replicas (scaled down during a cluster maintenance) so every "
                        "publish attempt timed out; all three Argo retries failed.",
                        "results-api deployment was crash-looping after a config change; publish-results could not "
                        "reach it within the 30 s deadline on any retry.",
                        "Downstream results-api was unavailable for about 40 minutes; publish-results exhausted its retries.",
                    ]
                ),
                steps="Restored results-api (scaled back up / rolled back config), confirmed /healthz, and "
                "retried the failed workflow.",
            )
        if scenario == "permission_denied":
            table = "transactions" if pipeline == "sales-forecast" else "promotions"
            pkg = PIPELINES[pipeline].package
            file = PIPELINES[pipeline].step_files[step]
            main_needle = {
                "input-sanity": "stats = read_mart(",
                "feature-builder": 'tx = read_mart(con, "transactions")',
                "load-promos": 'promos = read_mart(con, "promotions")',
            }[step]
            url = f"http://{S3_HOST}/marts/{client}/{table}.parquet"
            final = f"_duckdb.HTTPException: HTTP Error: HTTP GET error on '{url}' (HTTP 403)"
            frames = [
                *entry_frames(pkg, file, main_needle),
                code_frame("common/io.py", 'return con.execute(f"WITH t AS', "read_mart"),
            ]
            return dict(
                msgs=[
                    (
                        "ERROR",
                        f"step failed: HTTPException: HTTP Error: HTTP GET error on '{url}' (HTTP 403)",
                    ),
                    ("RAW", traceback(frames, final)),
                ],
                kind="python_exception",
                hint=final,
                rca=rng.choice(
                    [
                        f"The S3 credentials secret in pl-{client}-ns was rotated but the identity was not updated, "
                        "so reads from the marts bucket returned 403.",
                        f"A bucket policy change removed read access for the pipeline identity on marts/{client}/.",
                    ]
                ),
                steps="Re-applied the correct S3 credentials secret / bucket policy and re-ran the workflow.",
            )
        if scenario == "quota_exceeded":
            used = rng.choice(["3584Mi", "3840Mi", "4Gi"])
            node_msg = (
                f'pods "<pod>" is forbidden: exceeded quota: compute-quota, requested: '
                f"limits.memory=512Mi, used: limits.memory={used}, limited: limits.memory=4Gi"
            )
            return dict(
                msgs=None,
                kind="unknown",
                node_message=node_msg,
                hint=node_msg,
                rca=f"Namespace pl-{client}-ns hit its ResourceQuota because stuck pods from an earlier run were "
                "still holding memory limits; the step pod could not be created.",
                steps="Cleaned up the stuck pods, raised the namespace quota slightly and re-ran.",
            )
        if scenario == "image_pull":
            tag = f"1.{rng.randint(4, 9)}.{rng.randint(0, 12)}"
            node_msg = (
                f'ImagePullBackOff: Back-off pulling image "registry.example.com/pipelines:{tag}"'
            )
            return dict(
                msgs=None,
                kind="image_pull",
                node_message=node_msg,
                hint=node_msg,
                rca=f"Pipeline image tag {tag} was referenced before it had been pushed to the registry.",
                steps="Pushed the missing image tag (or pinned the previous one) and re-ran the workflow.",
            )
        raise AssertionError(scenario)

    def _keyerror_failure(self, scenario: str, client: str) -> dict:
        rng = self.rng
        rel = "sales_forecast/feature_builder.py"
        main = entry_frames("sales_forecast", "feature_builder.py", "feats = build_features(tx)")
        if scenario == "schema_drift":
            old, new = rng.choice(
                [
                    ("store_id", "store_code"),
                    ("store_id", "store_code"),
                    ("store_id", "store_no"),
                    ("sales", "net_sales"),
                    ("units", "unit_count"),
                ]
            )
            missing = old
            columns = ["store_id", "week_start", "sales", "units"]
            columns[columns.index(old)] = new
        else:
            old, new = rng.choice(
                [("units", "unit_qty"), ("units", "unit_qty"), ("sales", "sales_amt")]
            )
            missing = new
            columns = ["store_id", "week_start", "sales", "units"]
        shown = None
        if missing in ("store_id",):
            frames = [
                *main,
                code_frame(
                    rel, 'df = df.sort_values(["store_id", "week_start"])', "build_features"
                ),
                lib_frame(
                    "pandas/core/frame.py",
                    7189,
                    "sort_values",
                    "keys = [self._get_label_or_level_values(x, axis=axis) for x in by]",
                ),
                lib_frame(
                    "pandas/core/generic.py",
                    1911,
                    "_get_label_or_level_values",
                    "raise KeyError(key)",
                ),
            ]
            cause = None
        else:
            if scenario == "bad_deploy":
                needle = (
                    '"avg_price": df["sales"] / df["units"].clip(lower=1),'
                    if old == "units"
                    else '"sales": df["sales"].astype("float64"),'
                )
                _, text = _source_line(rel, needle)
                shown = text.replace(f'df["{old}"]', f'df["{new}"]', 1)
            else:
                needle = {
                    "sales": '"sales": df["sales"].astype("float64"),',
                    "units": '"units": df["units"].astype("int64"),',
                }[old]
            frames = [
                *main,
                code_frame(rel, needle, "build_features", shown),
                lib_frame(
                    "pandas/core/frame.py",
                    4102,
                    "__getitem__",
                    "indexer = self.columns.get_loc(key)",
                ),
                lib_frame(
                    "pandas/core/indexes/base.py", 3812, "get_loc", "raise KeyError(key) from err"
                ),
            ]
            cause = PANDAS_GETITEM_CAUSE.replace("{col}", missing)
        final = f"KeyError: '{missing}'"
        msgs = [
            ("INFO", f"loaded transactions: 416 rows, columns={columns}"),
            ("ERROR", f"step failed: KeyError: '{missing}'"),
            ("RAW", traceback(frames, final, cause)),
        ]
        if scenario == "schema_drift":
            rca = rng.choice(
                [
                    f"Upstream renamed column {old} to {new} in the {client} transactions mart without notice; "
                    f"feature-builder still expects {old}.",
                    f"Schema change in the source system: transactions.{old} is now {new}. The mart contract was not "
                    "versioned, so feature-builder failed on the missing column.",
                ]
            )
            steps = (
                f"Agreed with the data provider to restore {old} (alias of {new}) in the mart; added a schema "
                "contract check. Re-ran successfully."
            )
            return dict(msgs=msgs, kind="python_exception", hint=final, rca=rca, steps=steps)
        sha = self._hex(7)
        rca = rng.choice(
            [
                f"Commit {sha} ('refactor(sales_forecast): ...') changed a column reference in "
                f"sales_forecast/feature_builder.py from {old} to {new}, which does not exist in the mart.",
                f"Bad deploy: a refactor in feature_builder.py (commit {sha}) referenced column {new}; the data still "
                f"uses {old}.",
            ]
        )
        steps = f"Reverted commit {sha} in pipeline-monorepo, re-synced the code and re-ran the workflow."
        return dict(msgs=msgs, kind="python_exception", hint=final, rca=rca, steps=steps, sha=sha)

    # -- one incident
    def _incident(self, idx: int, created: datetime, scenario: str) -> Incident:
        rng = self.rng
        if scenario in SCENARIOS:
            sc = SCENARIOS[scenario]
            pipeline, step, category = sc.pipeline, sc.failing_step, sc.category
        else:
            category = DISTRACTORS[scenario]
            pipeline = self._choice(list(PIPELINES))
            if scenario == "permission_denied":
                step = self._choice(
                    ["input-sanity", "feature-builder"]
                    if pipeline == "sales-forecast"
                    else ["load-promos"]
                )
            else:
                step = self._choice(list(PIPELINES[pipeline].steps))
        client, team, _ = self._client_for(pipeline)
        ns = f"pl-{client}-ns"
        workflow = f"{pipeline}-{self._suffix()}"
        wf_created = created - timedelta(minutes=rng.randint(4, 45), seconds=rng.randint(0, 59))
        info = {"client": client, "wf_created": wf_created}
        fail = self._failure(scenario, pipeline, step, info)

        # Step logs: earlier steps succeeded; the failing step has 1 or 3 attempts.
        steps = PIPELINES[pipeline].steps
        fail_idx = steps.index(step)
        t = wf_created + timedelta(seconds=rng.randint(2, 8))
        step_logs: list[StepLog] = []
        for gi, s in enumerate(steps[: fail_idx + 1]):
            if s != step:
                msgs = self._healthy_msgs(s, ns, workflow, wf_created)
                lines, t = self._lines(s, t, msgs, client)
                step_logs.append(StepLog(s, f"{workflow}[{gi}].{s}", lines))
                t += timedelta(seconds=rng.randint(5, 20))
                continue
            if fail["msgs"] is None:  # pod never ran: no log
                continue
            attempts = fail.get("attempts", 1)
            for a in range(attempts):
                node = f"{workflow}[{gi}].{s}" + (f"({a})" if attempts > 1 else "")
                lines, t = self._lines(s, t, fail["msgs"], client)
                step_logs.append(StepLog(s, node, lines))
                t += timedelta(seconds=5 * (2**a))
        failing_pod = pod_name(workflow, step, f"{workflow}[{fail_idx}].{step}")
        node_message = fail.get("node_message", "Error (exit code 1)").replace("<pod>", failing_pod)
        fail["hint"] = fail["hint"].replace("<pod>", failing_pod)
        if fail.get("attempts", 1) > 1:
            final_message = "; ".join(
                f"{step}({a}) [{step}] Failed: {node_message}" for a in range(fail["attempts"])
            )
        else:
            final_message = f"{step} [{step}] Failed: {node_message}"
        # The exit handler's own pod log (record-failure prints FINAL_MESSAGE).
        step_logs.append(
            StepLog(
                "record-failure",
                f"{workflow}.onExit[0].record-failure",
                [f"FINAL_MESSAGE={final_message}"],
            )
        )

        junk = rng.random() < 0.10
        close_code = (
            self._choice(JUNK_CLOSE_CODES)
            if junk
            else rng.choices(["Solved (Permanently)", "Solved (Work Around)"], weights=[7, 3], k=1)[
                0
            ]
        )
        updated = created + timedelta(hours=rng.randint(2, 70), minutes=rng.randint(0, 59))
        eng = rng.sample(ENGINEERS, 2)
        notes: list[tuple[datetime, str, str]] = [
            (
                created + timedelta(minutes=rng.randint(5, 40)),
                eng[0],
                f"Picked up. {step} failed in {workflow if rng.random() < 0.8 else 'the latest run'}; "
                "checking archived logs and recent changes.",
            ),
        ]
        if junk:
            other = f"INC{rng.randint(10001, 10000 + idx + 1):07d}"
            text = {
                "Duplicate": f"Duplicate of {other}; same failure already being worked there.",
                "Auto Closure": "No response from requester for 5 days; auto-closed.",
                "Incident Raised in Error": "Raised in error during a planned maintenance test run.",
            }[close_code]
            notes.append((updated - timedelta(minutes=5), eng[1], text))
            rca = ""
            steps_text = text
        else:
            notes.append((updated - timedelta(hours=1), eng[1], f"RCA: {fail['rca']}"))
            notes.append((updated - timedelta(minutes=10), eng[0], f"Resolution: {fail['steps']}"))
            rca = fail["rca"]
            steps_text = fail["steps"]
        has_logs = (self.now - wf_created) <= self.retention
        return Incident(
            number="",
            scenario=scenario,
            category=category,
            client=client,
            team=team,
            pipeline=pipeline,
            workflow=workflow,
            failed_step=step,
            failure_kind=fail["kind"],
            wf_created=wf_created,
            created=created,
            updated=updated,
            severity=rng.choices(SEVERITIES, weights=[1, 4, 10, 3], k=1)[0],
            close_code=close_code,
            junk=junk,
            workflow_in_short=rng.random() >= 0.08,
            final_message=final_message,
            error_hint=fail["hint"],
            rca=rca,
            steps=steps_text,
            notes=notes,
            step_logs=step_logs,
            has_logs=has_logs,
        )

    def generate(self, n: int) -> list[Incident]:
        span = timedelta(days=730)
        start = self.now - span
        times = sorted(
            start + timedelta(seconds=self.rng.randint(0, int(span.total_seconds()) - 3600))
            for _ in range(n)
        )
        keys = list(SCENARIO_WEIGHTS)
        weights = [SCENARIO_WEIGHTS[k] for k in keys]
        # Guarantee every category appears at least twice, then fill by weight.
        chosen = [k for k in keys for _ in range(2)][:n]
        chosen += self.rng.choices(keys, weights=weights, k=max(0, n - len(chosen)))
        self.rng.shuffle(chosen)
        incidents = []
        number = 10000
        for i, (created, scenario) in enumerate(zip(times, chosen, strict=True)):
            inc = self._incident(i, created, scenario)
            number += self.rng.randint(1, 37)
            inc.number = f"INC{number:07d}"
            incidents.append(inc)
        return incidents


# --------------------------------------------------------------------------- outputs
def export_rows(incidents: list[Incident], rng_seed: int) -> list[dict[str, str]]:
    rng = random.Random(rng_seed + 1)
    rows = []
    for inc in incidents:
        issue_id = "".join(rng.choice("0123456789abcdef") for _ in range(8))
        rows.append(
            {
                "Number": inc.number,
                "Severity": inc.severity,
                "Active": "false",
                "Short Description": inc.short_description(),
                "Description": inc.description(issue_id),
                "Updated": snow_ts(inc.updated),
                "Created": snow_ts(inc.created),
                "Close code": inc.close_code,
                "Comments and Work notes": inc.work_notes_text(),
                "Steps taken to resolve the issue": inc.steps,
                "Root Cause Category": "" if inc.junk else CATEGORY_LABELS[inc.category],
            }
        )
    return rows


def ground_truth_rows(incidents: list[Incident]) -> list[dict[str, str]]:
    rows = []
    for inc in incidents:
        files = inc.log_files()
        rows.append(
            {
                "number": inc.number,
                "scenario": inc.scenario,
                "category": inc.category,
                "client": inc.client,
                "team": inc.team,
                "namespace": inc.namespace,
                "pipeline": inc.pipeline,
                "workflow": inc.workflow,
                "failed_step": inc.failed_step,
                "failure_kind": inc.failure_kind,
                "workflow_created": inc.wf_created.isoformat(),
                "incident_created": inc.created.isoformat(),
                "workflow_in_short_description": str(inc.workflow_in_short).lower(),
                "has_logs": str(bool(files)).lower(),
                "primary_log_key": inc.primary_log_key(),
                "log_keys": ";".join(sorted(files)),
                "error_signature_hint": inc.error_hint,
                "junk": str(inc.junk).lower(),
            }
        )
    return rows


def write_outputs(incidents: list[Incident], out_dir: Path, seed: int) -> dict[str, int]:
    import csv

    out_dir.mkdir(parents=True, exist_ok=True)
    with (out_dir / "servicenow_export.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=EXPORT_COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(export_rows(incidents, seed))
    with (out_dir / "ground_truth.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=GROUND_TRUTH_COLUMNS, lineterminator="\n")
        w.writeheader()
        w.writerows(ground_truth_rows(incidents))
    logs_root = out_dir / "history_logs"
    if logs_root.exists():
        import shutil

        shutil.rmtree(logs_root)
    n_logs = 0
    index: dict[str, str] = {}
    for inc in incidents:
        for key, text in inc.log_files().items():
            path = logs_root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8", newline="\n")
            n_logs += 1
            index[key] = log_finished_at(text, inc.wf_created).isoformat()
    if index:
        # key -> when the pod's log was written (its last line): what S3 LastModified
        # would say. LocalLogStore and upload_history_logs.py use it for attempt order.
        (logs_root / LOG_INDEX_FILE).write_text(
            json.dumps(index, indent=1, sort_keys=True), encoding="utf-8", newline="\n"
        )
    return {"incidents": len(incidents), "log_files": n_logs}


LOG_INDEX_FILE = "_index.json"
_LINE_TS = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?)Z?")


def log_finished_at(text: str, fallback: datetime) -> datetime:
    for line in reversed(text.splitlines()):
        m = _LINE_TS.match(line)
        if m:
            return datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc)
    return fallback
