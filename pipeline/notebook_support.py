"""Wiring for the notebooks: the same collector against the cluster or a captured failure.

The notebooks stay thin: they pick a workflow and call into the package. `OFFLINE = True`
reads a failure captured from the cluster (`tests/fixtures/argo/*`, found by workflow name)
so every notebook runs, and is tested, without a cluster; `OFFLINE = False` uses `.env`.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from pipeline.catalog import get_catalog
from pipeline.clients.argo import ArgoClient, FakeArgoClient
from pipeline.clients.dataquality import DataQuality
from pipeline.clients.logstore import LocalLogStore, LogStore
from pipeline.evidence.collector import Collector
from pipeline.models import IncidentContext

ROOT = Path(__file__).resolve().parents[1]
CAPTURED = ROOT / "tests" / "fixtures" / "argo"


def captured_case(workflow: str) -> Path:
    """Directory of the captured failure of `workflow`."""
    for case in sorted(CAPTURED.glob("*/case.json")):
        if json.loads(case.read_text(encoding="utf-8"))["workflow"] == workflow:
            return case.parent
    raise LookupError(f"no captured failure for workflow {workflow!r} under {CAPTURED}")


def captured_workflows() -> list[dict[str, Any]]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(CAPTURED.glob("*/case.json"))]


def backends(
    workflow: str, *, offline: bool, expired: bool = False
) -> tuple[ArgoClient, LogStore, DataQuality]:
    """Argo client, log store and data-quality checker for a run.

    `expired=True` (offline only) hides the workflow from the Argo API, as after its TTL.
    """
    catalog = get_catalog()
    if offline:
        case = captured_case(workflow)
        meta = json.loads((case / "case.json").read_text(encoding="utf-8"))
        argo = FakeArgoClient()
        if not expired:
            wf = json.loads((case / "workflow.json").read_text(encoding="utf-8"))
            argo.workflows[(meta["namespace"], meta["workflow"])] = wf
        return argo, LocalLogStore(case / "logs"), DataQuality(catalog, (case / "marts").as_posix())

    from pipeline.clients.argo import HttpArgoClient
    from pipeline.clients.logstore import S3LogStore
    from pipeline.settings import get_settings

    s = get_settings()
    return (
        HttpArgoClient.from_settings(s),
        S3LogStore.from_settings(s),
        DataQuality.from_settings(s, catalog),
    )


def collector(workflow: str, *, offline: bool, expired: bool = False) -> Collector:
    argo, logs, dq = backends(workflow, offline=offline, expired=expired)
    return Collector(argo, logs, get_catalog(), dq)


def incident_for(workflow: str, namespace: str, opened_at: datetime) -> IncidentContext:
    """A hand-made incident for exploring one run (what parse-inc builds from an alert)."""
    spec = get_catalog().pipeline_of_workflow(workflow)
    client = namespace.removeprefix("pl-").removesuffix("-ns")
    return IncidentContext(
        run_id=f"notebook-{workflow}",
        source="manual",
        nr_issue_id=f"manual-{workflow}",
        inc_id=None,
        short_desc=f"{workflow} in {namespace} failed",
        description="opened from a notebook",
        workflow_run=workflow,
        namespace=namespace,
        client=client,
        team=None,
        pipeline=spec.name if spec else None,
        opened_at=opened_at,
    )


# --------------------------------------------------------------------------- phase 4 (batch/)
GENERATED = ROOT / "data" / "generated"


def history_sources(n: int = 60) -> tuple[Path, Path]:
    """(export CSV, archived-logs dir) of the synthetic history.

    Uses `data/generated` (`make data`) when present; otherwise generates a small,
    deterministic history into a temporary directory (fresh clones, CI).
    """
    csv_path, logs = GENERATED / "servicenow_export.csv", GENERATED / "history_logs"
    if csv_path.is_file() and logs.is_dir():
        return csv_path, logs
    import sys
    import tempfile
    from datetime import date

    for extra in (ROOT / "scripts", ROOT / "sample-pipelines"):
        if str(extra) not in sys.path:
            sys.path.insert(0, str(extra))
    from _lib.history import HistoryGenerator, write_outputs

    out = Path(tempfile.mkdtemp(prefix="kb-history-"))
    write_outputs(HistoryGenerator(42, date(2026, 11, 16)).generate(n), out, 42)
    return out / "servicenow_export.csv", out / "history_logs"


def notebook_embedder():
    """bge-small when the model is already cached locally; else the hashing test double.

    Notebooks never download a model as a side effect (CI and offline laptops).
    """
    import os

    from pipeline.knowledge.embedder import FastEmbedder, HashingEmbedder
    from pipeline.settings import get_settings

    s = get_settings()
    previous = os.environ.get("HF_HUB_OFFLINE")
    os.environ["HF_HUB_OFFLINE"] = "1"
    try:
        return FastEmbedder.from_settings(s)
    except Exception:
        return HashingEmbedder()
    finally:
        if previous is None:
            os.environ.pop("HF_HUB_OFFLINE", None)
        else:
            os.environ["HF_HUB_OFFLINE"] = previous


def kb_refresher(offline: bool, kb_dir: Path | None = None):
    """A `KnowledgeRefresher`: offline over the synthetic history into a temp KB, or the
    cluster's (ServiceNow + S3) when `offline=False`."""
    import tempfile

    from pipeline.knowledge.refresh import build_refresher
    from pipeline.settings import get_settings

    s = get_settings()
    if not offline:
        return build_refresher(s, embedder=notebook_embedder())
    csv_path, logs = history_sources()
    return build_refresher(
        s,
        offline=True,
        csv_path=csv_path,
        logs_dir=logs,
        kb_dir=kb_dir or Path(tempfile.mkdtemp(prefix="kb-")),
        embedder=notebook_embedder(),
    )
