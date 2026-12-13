"""Static catalogue of synthetic clients, pipelines and failure scenarios.

Everything here is fictional. Scenario keys are ground truth for evaluation only and
must never reach a pipeline, a workflow parameter/label, a log line or the export.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Client:
    name: str
    team: str
    pipeline: str

    @property
    def namespace(self) -> str:
        return f"pl-{self.name}-ns"


@dataclass(frozen=True)
class Pipeline:
    name: str
    package: str  # directory under sample-pipelines/ (and /code in pods)
    steps: tuple[str, ...]
    step_files: dict[str, str] = field(default_factory=dict)  # step -> module file
    tables: dict[str, tuple[str, ...]] = field(default_factory=dict)  # step -> marts read


@dataclass(frozen=True)
class Scenario:
    key: str
    pipeline: str
    failing_step: str
    category: str
    mechanism: str  # data | infra | deploy | memory


CLIENTS: dict[str, Client] = {
    "freshmart": Client("freshmart", "forecasting", "sales-forecast"),
    "urbancart": Client("urbancart", "promo-analytics", "promo-uplift"),
}

PIPELINES: dict[str, Pipeline] = {
    "sales-forecast": Pipeline(
        name="sales-forecast",
        package="sales_forecast",
        steps=("input-sanity", "feature-builder", "train-model"),
        step_files={
            "input-sanity": "input_sanity.py",
            "feature-builder": "feature_builder.py",
            "train-model": "train_model.py",
        },
        tables={
            "input-sanity": ("transactions",),
            "feature-builder": ("transactions",),
            "train-model": ("sku_catalog",),
        },
    ),
    "promo-uplift": Pipeline(
        name="promo-uplift",
        package="promo_uplift",
        steps=("load-promos", "uplift-calc", "publish-results"),
        step_files={
            "load-promos": "load_promos.py",
            "uplift-calc": "uplift_calc.py",
            "publish-results": "publish_results.py",
        },
        tables={
            "load-promos": ("promotions",),
            "uplift-calc": ("promotions",),  # via load-promos' work output
            "publish-results": (),
        },
    ),
}

SCENARIOS: dict[str, Scenario] = {
    s.key: s
    for s in (
        Scenario("missing_dates", "sales-forecast", "input-sanity", "data_issue", "data"),
        Scenario("schema_drift", "sales-forecast", "feature-builder", "schema_change", "data"),
        Scenario("oom", "sales-forecast", "train-model", "resource_limits", "memory"),
        Scenario("null_keys", "promo-uplift", "load-promos", "data_issue", "data"),
        Scenario("zero_baseline", "promo-uplift", "uplift-calc", "code_defect", "data"),
        Scenario(
            "upstream_timeout", "promo-uplift", "publish-results", "dependency_outage", "infra"
        ),
        Scenario("bad_deploy", "sales-forecast", "feature-builder", "code_defect", "deploy"),
    )
}

# History-only distractor categories (never injected live).
DISTRACTORS: dict[str, str] = {
    "permission_denied": "access_permissions",
    "quota_exceeded": "platform_infra",
    "image_pull": "platform_infra",
}

ALL_SCENARIO_KEYS: tuple[str, ...] = (*SCENARIOS.keys(), *DISTRACTORS.keys())

RESULTS_API = {"namespace": "pl-urbancart-ns", "deployment": "results-api"}


def default_client_for(pipeline: str) -> Client:
    for c in CLIENTS.values():
        if c.pipeline == pipeline:
            return c
    raise KeyError(f"no client runs pipeline {pipeline!r}")
