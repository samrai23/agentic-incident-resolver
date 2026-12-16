#!/usr/bin/env python
"""Generate the v3 notebooks from the cell sources below (notebooks as reviewable code).

    python scripts/build_notebooks.py          # writes notebooks/*.ipynb, batch/*.ipynb

Each notebook is a thin wrapper over the package; tests/unit/test_notebooks.py executes
them all offline against captured failures. `batch/` holds the phase 4 knowledge-base
notebooks (PDF parser, enrichment, index builder).
"""

from __future__ import annotations

import sys
from pathlib import Path

import nbformat
from nbformat.v4 import new_code_cell, new_markdown_cell, new_notebook

ROOT = Path(__file__).resolve().parents[1]

PARAMS = '''# Parameters. OFFLINE=True reads a failure captured from the cluster (no cluster needed);
# set OFFLINE=False to use the live cluster configured in .env.
OFFLINE = True
WORKFLOW = "promo-uplift-j466n"
NAMESPACE = "pl-urbancart-ns"'''

SETUP = """import os, sys
from pathlib import Path

ROOT = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "pyproject.toml").is_file())
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
import pandas as pd

pd.set_option("display.max_colwidth", 120)"""

NOTEBOOKS: dict[str, list[tuple[str, str]]] = {
    "aiops_dev_setup": [
        (
            "md",
            "# aiops dev setup\n\nEffective settings (env > `.env` > `config/config.yaml`), the "
            "pipeline catalogue, and a reachability check of each backend.",
        ),
        ("code", PARAMS),
        ("code", SETUP),
        (
            "code",
            """from pipeline.settings import get_settings

s = get_settings()
pd.DataFrame(
    [
        ("argo_base_url", s.argo_base_url),
        ("s3_endpoint", s.s3_endpoint),
        ("artifacts", f"s3://{s.artifacts_bucket}/{s.artifacts_root}"),
        ("marts", f"s3://{s.marts_bucket}"),
        ("router_threshold", s.router_threshold),
        ("steps_to_ignore", ", ".join(s.steps_to_ignore)),
        ("new_relic_mode", s.new_relic_mode),
        ("servicenow_mode", s.servicenow_mode),
    ],
    columns=["setting", "value"],
)  # secrets are SecretStr and never shown""",
        ),
        (
            "code",
            """from pipeline.catalog import get_catalog

cat = get_catalog()
pd.DataFrame(
    [
        {"pipeline": p.name, "step": step, "file": spec.file, "reads": ", ".join(spec.reads)}
        for p in cat.pipelines.values()
        for step, spec in p.steps.items()
    ]
)""",
        ),
        (
            "code",
            """def check(name, fn):
    try:
        return name, "ok", str(fn())[:80]
    except Exception as exc:  # a notebook reports, it doesn't crash
        return name, "unreachable", f"{type(exc).__name__}: {exc}"[:120]

if OFFLINE:
    from pipeline.notebook_support import captured_workflows
    report = pd.DataFrame(captured_workflows())
else:
    from pipeline.clients.argo import HttpArgoClient
    from pipeline.clients.logstore import S3LogStore

    report = pd.DataFrame(
        [
            check("argo", lambda: len(HttpArgoClient.from_settings(s).list_workflows(NAMESPACE, limit=5))),
            check("s3 logs", lambda: S3LogStore.from_settings(s).bucket),
        ],
        columns=["backend", "status", "detail"],
    )
report""",
        ),
    ],
    "argo_failure_inspector": [
        (
            "md",
            "# Argo failure inspector\n\nFailed nodes of one run, the primary failure (last "
            "attempt of the first failing step), and the evidence `fetch-context` hands to "
            "the investigation. Set `EXPIRED = True` to see the same run rebuilt from the S3 "
            "log archive alone, as after Argo's TTL.",
        ),
        ("code", PARAMS + "\nEXPIRED = False"),
        ("code", SETUP),
        (
            "code",
            """from pipeline.evidence.argo_nodes import failed_nodes_from_workflow, final_message_of
from pipeline.notebook_support import backends

argo, logs, dq = backends(WORKFLOW, offline=OFFLINE, expired=EXPIRED)
wf = argo.get_workflow(NAMESPACE, WORKFLOW)
print("in Argo API:", wf is not None, "| phase:", wf and wf["status"]["phase"])
print("FINAL_MESSAGE:", wf and final_message_of(wf))
nodes = failed_nodes_from_workflow(wf, ("record-failure", "push-failure-event")) if wf else []
pd.DataFrame([n.model_dump(include={"step", "attempt", "exit_code", "termination_reason", "pod_name"}) for n in nodes])""",
        ),
        (
            "code",
            """from datetime import datetime, timezone

from pipeline.catalog import get_catalog
from pipeline.evidence.collector import Collector
from pipeline.notebook_support import incident_for

opened = datetime.fromisoformat(wf["metadata"]["creationTimestamp"].replace("Z", "+00:00")) if wf else datetime.now(timezone.utc)
if OFFLINE and wf is None:
    from pipeline.notebook_support import captured_case
    import json
    opened = datetime.fromisoformat(json.loads((captured_case(WORKFLOW) / "case.json").read_text())["created_at"].replace("Z", "+00:00"))
failure = Collector(argo, logs, get_catalog(), dq).collect(incident_for(WORKFLOW, NAMESPACE, opened))
pd.Series(
    {
        "source": failure.source,
        "failed_step": failure.failed_step,
        "attempt": failure.primary.attempt if failure.primary else None,
        "failure_kind": failure.failure_kind,
        "stack_files": failure.stack_files,
        "log_path": failure.log_path,
    }
)""",
        ),
        ("code", "print(failure.error_signature)\nprint()\nprint(failure.traceback[:3000])"),
        ("code", "pd.DataFrame([d.model_dump() for d in failure.data_quality])"),
    ],
    "log_explorer": [
        (
            "md",
            "# Log explorer\n\nA run's archived step logs in S3 (attempt order), the tail of "
            "one, and what the extractor pulls out of it (tracebacks, ERROR/WARN lines, "
            "normalised signature).",
        ),
        ("code", PARAMS + "\nDAY = None  # YYYY-MM-DD of the run; None = from the captured case"),
        ("code", SETUP),
        (
            "code",
            """import json
from datetime import date

from pipeline.clients.logstore import find_workflow_logs, tail_lines
from pipeline.notebook_support import backends, captured_case

_, logs, _ = backends(WORKFLOW, offline=OFFLINE)
day = date.fromisoformat(DAY) if DAY else date.fromisoformat(
    json.loads((captured_case(WORKFLOW) / "case.json").read_text())["created_at"][:10]
)
objs = find_workflow_logs(logs, NAMESPACE, WORKFLOW, day, 2)
pd.DataFrame([o.model_dump(include={"step", "pod", "last_modified", "size"}) for o in objs])""",
        ),
        (
            "code",
            """failing = [o for o in objs if o.step not in ("record-failure", "push-failure-event")][-1]
text = logs.read(failing.key)
print(failing.key)
print(tail_lines(text, 25))""",
        ),
        (
            "code",
            """from pipeline.evidence.log_extractor import extract, python_signature

ex = extract(text)
print("exception :", ex.last_traceback and ex.last_traceback.exception)
print("our files :", ex.stack_files)
print("errors    :", ex.error_lines[-3:])
print("signature :", python_signature(ex))""",
        ),
    ],
    "run_local": [
        (
            "md",
            "# Run the incident pipeline locally\n\nThe pipeline steps chained in-process "
            "(`pipeline.aiops_pipeline`), writing the same artifacts the Argo steps hand over. "
            "Offline, fetch-context reads the captured failure and the run stops there: retrieval "
            "needs the knowledge base in S3 and the investigation needs the LLM. With "
            "`OFFLINE = False` all the steps run.",
        ),
        ("code", PARAMS),
        ("code", SETUP),
        (
            "code",
            """import json
import tempfile

from pipeline import aiops_pipeline
from pipeline.steps import step1_fetch_context

payload = {
    "issueId": "00000000-0000-4000-8000-00000000abcd",
    "title": f"{WORKFLOW} in {NAMESPACE} failed for team : promo-analytics",
    "description": "Argo workflow failure",
    "state": "ACTIVATED",
    "createdAt": 1765540000000,
}
if OFFLINE:
    from pipeline.notebook_support import collector

    step1_fetch_context.build_collector = lambda _settings: collector(WORKFLOW, offline=True)
out = Path(tempfile.mkdtemp(prefix="aiops-local-"))
done = aiops_pipeline.run(json.dumps(payload), run_id="aiops-pipeline-notebook", out_dir=out, no_servicenow=OFFLINE,
    until="fetch-context" if OFFLINE else "merge-fanout")
{k: v.name for k, v in done.items()}""",
        ),
        (
            "code",
            """from pipeline.models import FetchContextOutput

ctx = FetchContextOutput.model_validate_json((out / "workflow_failure.json").read_text())
print(ctx.failure.failed_step, ctx.failure.failure_kind, ctx.failure.source)
print(ctx.failure.error_signature)""",
        ),
    ],
}


KB_PARAMS = """# Parameters. OFFLINE=True runs the refresh over the synthetic history into a temporary
# knowledge base (no cluster); OFFLINE=False reads the cluster's s3://knowledge-base/kb/.
OFFLINE = True"""

BATCH: dict[str, list[tuple[str, str]]] = {
    "inc_pdf_parser": [
        (
            "md",
            "# Incident PDF parser\n\nThe weekly ServiceNow report is a PDF table: long "
            "records span several physical rows (*continuation rows*, empty `Number`) and "
            "page breaks fall anywhere. `pipeline.knowledge.pdf_parser` merges them back "
            "into one incident each and drops junk closures (Duplicate, Auto Closure, "
            "Raised in Error).",
        ),
        ("code", KB_PARAMS),
        ("code", SETUP),
        (
            "code",
            """import tempfile

from pipeline.notebook_support import kb_refresher

refresher = kb_refresher(OFFLINE)
if OFFLINE:
    report = refresher.export("notebook")  # export -> PDF in the temporary kb/reports/
else:
    run_id = sorted(refresher.kb.list(refresher.key("runs/")))[-1].rsplit("/", 1)[-1][:-5]
    report = refresher.load_report(run_id)
pdf = Path(tempfile.mkdtemp()) / "report.pdf"
pdf.write_bytes(refresher.kb.get(report.report_key))
print(report.report_key, f"{pdf.stat().st_size / 1024:.0f} KiB")""",
        ),
        ("md", "Raw table rows of page 1, as pdfplumber sees them (note the continuation rows):"),
        (
            "code",
            """import pdfplumber

with pdfplumber.open(pdf) as doc:
    print(len(doc.pages), "pages")
    rows = doc.pages[0].extract_table()
raw = pd.DataFrame(rows[1:], columns=[c.replace("\\n", " ") for c in rows[0]])
raw[["Number", "Short Description", "Close code", "Root Cause Category"]].head(8)""",
        ),
        (
            "code",
            """from pipeline.knowledge.pdf_parser import parse_pdf

incidents, stats = parse_pdf(pdf)
print(stats)
df = pd.DataFrame([i.model_dump() for i in incidents])
df[["inc_id", "created_at", "root_cause_category", "close_code", "rca"]].head(10)""",
        ),
        ("code", 'df["root_cause_category"].value_counts()'),
    ],
    "inc_enrichment": [
        (
            "md",
            "# Incident enrichment\n\nAttach each resolved incident's archived evidence: the "
            "workflow from the alert text (or a log scan of the namespace ±2 days), then the "
            "**phase 3 collector** rebuilds the failure from the S3 log archive, so history "
            "and live failures get their `error_signature` from the same code. Incremental: "
            "rows already `ok` are never re-processed.",
        ),
        ("code", KB_PARAMS),
        ("code", SETUP),
        (
            "code",
            """from pipeline.knowledge.refresh import ENRICHED_PARQUET, from_parquet
from pipeline.models import EnrichedIncident
from pipeline.notebook_support import kb_refresher

refresher = kb_refresher(OFFLINE)
if OFFLINE:
    refresher.export("notebook")
    refresher.parse("notebook")
    first = refresher.enrich("notebook")
    print("first run :", first.enrichment)
    second = refresher.enrich("notebook")
    print("second run:", second.enrichment)  # ok rows reused, not re-processed
rows = from_parquet(refresher.kb.get(refresher.key(ENRICHED_PARQUET)), EnrichedIncident)
df = pd.DataFrame([r.model_dump() for r in rows])
df["enrichment_status"].value_counts()""",
        ),
        ("code", 'pd.crosstab(df["workflow_from"], df["enrichment_status"])'),
        (
            "code",
            """ok = df[df.enrichment_status == "ok"]
ok[["inc_id", "pipeline", "failed_step", "failure_kind", "error_signature"]].head(10)""",
        ),
    ],
    "rag_index_builder": [
        (
            "md",
            "# RAG index builder\n\nDocuments `pipeline | failed_step | error_signature | "
            "root_cause_category | rca`, normalised; dense bge-small vectors in a FAISS "
            "`IndexFlatIP` plus BM25, fused with reciprocal-rank fusion (k=60). The dense "
            "cosine of each hit is kept: it is the router's similarity.",
        ),
        ("code", KB_PARAMS),
        ("code", SETUP),
        (
            "code",
            """from pipeline.knowledge.retriever import Retriever
from pipeline.notebook_support import kb_refresher

refresher = kb_refresher(OFFLINE)
if OFFLINE:
    refresher.run("notebook")
retriever = Retriever.load(refresher.kb, refresher.embedder, refresher.prefix)
retriever.manifest.model_dump()""",
        ),
        (
            "code",
            'pd.DataFrame([r.model_dump() for r in retriever.rows])[["inc_id", "doc"]].head(5)',
        ),
        (
            "md",
            "Search with the signatures of failures captured from the live cluster "
            "(`tests/fixtures/argo`): what an investigation would ask.",
        ),
        (
            "code",
            """import json

from pipeline import notebook_support as nbs

rows = []
for meta in nbs.captured_workflows():
    inc = nbs.incident_for(meta["workflow"], meta["namespace"], pd.Timestamp(meta["created_at"]).to_pydatetime())
    wf = nbs.collector(meta["workflow"], offline=True).collect(inc)
    hits = retriever.search_failure(inc.pipeline, wf.failed_step, wf.error_signature, k=3)
    top = hits[0] if hits else None
    rows.append({
        "failed_step": wf.failed_step,
        "signature": wf.error_signature.splitlines()[0][:70],
        "top_hit": top.inc_id if top else None,
        "category": top.root_cause_category if top else None,
        "dense_cosine": top.dense_cosine if top else 0.0,
    })
pd.DataFrame(rows)""",
        ),
    ],
}


def build(name: str, cells: list[tuple[str, str]]) -> nbformat.NotebookNode:
    nb = new_notebook()
    nb.metadata["kernelspec"] = {
        "name": "python3",
        "display_name": "Python 3",
        "language": "python",
    }
    nb.metadata["language_info"] = {"name": "python"}
    for kind, src in cells:
        nb.cells.append(new_markdown_cell(src) if kind == "md" else new_code_cell(src))
    for i, cell in enumerate(nb.cells):
        cell["id"] = f"{name[:20]}-{i}"  # stable ids: regenerating doesn't churn the diff
    return nb


def main() -> int:
    for folder, books in (("notebooks", NOTEBOOKS), ("batch", BATCH)):
        out = ROOT / folder
        out.mkdir(exist_ok=True)
        for name, cells in books.items():
            path = out / f"{name}.ipynb"
            text = nbformat.writes(build(name, cells)) + "\n"
            path.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
