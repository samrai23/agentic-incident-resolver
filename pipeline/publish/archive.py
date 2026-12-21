"""The investigation archive: `s3://investigations/<YYYY>/<MM>/<DD>/<INC|issue>/<run_id>/`.

    evidence.json   the WorkflowFailure (what the KB enrichment reuses, phase 4)
    diagnosis.json  the InvestigateOutput (route + RCA)
    actions.json    the MergeFanoutOutput, rewritten after every action (the ledger)
    report.md       the run on one page

The date is the incident's opening date, not "now", so a retried step writes to the same
folder. `runs/<run_id>.json` points at the folder (the API reads it).
"""

from __future__ import annotations

import re

from pydantic import BaseModel

from pipeline.clients.objectstore import ObjectStore
from pipeline.models import (
    ArchivePointer,
    IncidentContext,
    InvestigateOutput,
    MergeFanoutOutput,
    WorkflowFailure,
)

_SAFE = re.compile(r"[^A-Za-z0-9._-]")
RUN_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,252}$")


def folder(incident: IncidentContext, run_id: str) -> str:
    who = _SAFE.sub("-", incident.inc_id or incident.nr_issue_id)
    return f"{incident.opened_at:%Y/%m/%d}/{who}/{_SAFE.sub('-', run_id)}/"


def pointer_key(run_id: str) -> str:
    if not RUN_RE.fullmatch(run_id):
        raise ValueError(f"not a run id: {run_id!r}")
    return f"runs/{run_id}.json"


class RunArchive:
    def __init__(self, store: ObjectStore, incident: IncidentContext, run_id: str) -> None:
        self.store = store
        self.run_id = run_id
        self.incident = incident
        self.prefix = folder(incident, run_id)

    @property
    def uri(self) -> str:
        return self.store.uri(self.prefix)

    def key(self, name: str) -> str:
        return self.prefix + name

    def _json(self, name: str, model: BaseModel) -> None:
        self.store.put(self.key(name), model.model_dump_json(indent=2).encode(), "application/json")

    def write_inputs(self, failure: WorkflowFailure, diagnosis: InvestigateOutput) -> None:
        self._json("evidence.json", failure)
        self._json("diagnosis.json", diagnosis)
        pointer = ArchivePointer(
            run_id=self.run_id,
            prefix=self.prefix,
            inc_id=self.incident.inc_id,
            nr_issue_id=self.incident.nr_issue_id,
        )
        self.store.put(
            pointer_key(self.run_id),
            pointer.model_dump_json(indent=2).encode(),
            "application/json",
        )

    def previous_actions(self) -> MergeFanoutOutput | None:
        raw = self.store.get(self.key("actions.json"))
        return MergeFanoutOutput.model_validate_json(raw) if raw else None

    def write_actions(self, actions: MergeFanoutOutput) -> None:
        self._json("actions.json", actions)

    def write_report(self, text: str) -> None:
        self.store.put(self.key("report.md"), text.encode("utf-8"), "text/markdown")


def read_run(store: ObjectStore, run_id: str) -> dict[str, object] | None:
    """Everything archived for one run (the API's GET /runs/{run_id})."""
    import json

    raw = store.get(pointer_key(run_id))
    if raw is None:
        return None
    pointer = ArchivePointer.model_validate_json(raw)
    out: dict[str, object] = {"run_id": run_id, "archive_uri": store.uri(pointer.prefix)}
    for name in ("evidence", "diagnosis", "actions"):
        body = store.get(f"{pointer.prefix}{name}.json")
        out[name] = json.loads(body) if body else None
    report = store.get(f"{pointer.prefix}report.md")
    out["report_md"] = report.decode("utf-8") if report else None
    return out
