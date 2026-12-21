"""Attach archived evidence to resolved incidents (v3 `inc_enrichment`, BUILD_SPEC 11).

For each parsed incident:

1. Workflow and namespace come from the alert text (short description first, then the
   description's `Entity:` line). Without a workflow, scan the namespace's archived logs
   within ±`window_days` of the incident and pick the log with the most error lines.
2. An investigation-archive entry for the INC number (`s3://investigations/...`) is
   reused as-is when one exists: the copilot already collected that evidence.
3. Otherwise the **phase 3 collector** rebuilds the failure from the S3 log archive.
   History workflows are long gone from the Argo API, so a null Argo client forces the
   archive path. Documents and live queries therefore get their `error_signature` from
   the very same code, which is what makes them comparable.

`enrichment_status`: `ok` (failed step + signature found), `no_logs` (nothing archived,
e.g. older than log retention), `no_error_found` (logs, but no failing step). Rows already
`ok` are never re-processed; the others are retried on every refresh, because logs can
arrive later (`upload_history_logs.py`).
"""

from __future__ import annotations

import json
import logging
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pydantic import BaseModel, ValidationError

from pipeline.catalog import Catalog
from pipeline.clients.logstore import LogObject, LogStore, find_workflow_logs
from pipeline.clients.objectstore import ObjectStore
from pipeline.evidence import argo_nodes, log_extractor
from pipeline.evidence.alert_parser import parse_alert
from pipeline.evidence.collector import Collector
from pipeline.models import (
    EnrichedIncident,
    IncidentContext,
    KbIncident,
    WorkflowFailure,
)

log = logging.getLogger(__name__)

_FINAL_MESSAGE = re.compile(r"finalMessage:\s*(.+?)(?:\n|$)")
EVIDENCE_FILES = ("evidence.json", "workflow_failure.json")


class EnrichStats(BaseModel):
    total: int = 0
    reused_ok: int = 0  # incremental: already `ok`, not re-processed
    processed: int = 0
    from_archive: int = 0
    log_scans: int = 0
    status: dict[str, int] = {}


class _NoArgo:
    """Argo API stand-in for history: every workflow has expired from the API."""

    def get_workflow(self, namespace: str, name: str) -> dict[str, Any] | None:
        return None

    def get_pod_log(self, namespace: str, workflow: str, pod: str, tail: int = 200) -> str | None:
        return None

    def list_workflows(self, namespace: str, label_selector: str = "", limit: int = 20) -> list:
        return []

    def create_workflow(self, namespace: str, workflow: dict[str, Any]):  # pragma: no cover
        raise NotImplementedError("read-only")


class InvestigationArchive:
    """Reads `<Y>/<M>/<D>/<INC>/<run_id>/evidence.json` from the investigations bucket."""

    def __init__(self, store: ObjectStore) -> None:
        self.store = store

    def find(
        self, inc_id: str, around: date, window_days: int = 2, workflow: str | None = None
    ) -> WorkflowFailure | None:
        """The newest archived evidence for the INC, or None.

        With `workflow`, evidence about another run is ignored: INC numbers are unique only
        within one ServiceNow instance, and the archive can hold runs from two.
        """
        found: list[WorkflowFailure] = []
        for delta in range(-window_days, window_days + 1):
            day = around + timedelta(days=delta)
            keys = self.store.list(f"{day:%Y/%m/%d}/{inc_id}/")
            for key in keys:
                if key.rsplit("/", 1)[-1] not in EVIDENCE_FILES:
                    continue
                raw = self.store.get(key)
                if raw is None:
                    continue
                try:
                    data = json.loads(raw)
                    # The archive holds a plain WorkflowFailure; step 1's artifact wraps it.
                    failure = WorkflowFailure.model_validate(data.get("failure", data))
                except (ValueError, ValidationError) as exc:
                    log.warning(
                        "unreadable archive entry", extra={"key": key, "error": str(exc)[:200]}
                    )
                    continue
                if workflow and failure.inc_context.workflow_run not in (None, workflow):
                    continue
                found.append(failure)
        return max(found, key=lambda f: f.enriched_at, default=None)


def final_message_of(description: str) -> str | None:
    m = _FINAL_MESSAGE.search(description or "")
    return m.group(1).strip() if m else None


def step_from_final_message(message: str | None) -> str | None:
    entries = argo_nodes.parse_final_message(message) if message else []
    return entries[0][1] if entries else None


class Enricher:
    def __init__(
        self,
        logs: LogStore,
        catalog: Catalog,
        archive: InvestigationArchive | None = None,
        *,
        window_days: int = 2,
        steps_to_ignore: tuple[str, ...] = ("record-failure", "push-failure-event"),
        log_window_lines: int = 100,
    ) -> None:
        self.logs = logs
        self.catalog = catalog
        self.archive = archive
        self.window_days = window_days
        self.ignore = steps_to_ignore
        self.collector = Collector(
            _NoArgo(),  # type: ignore[arg-type]
            logs,
            catalog,
            dq=None,  # today's marts say nothing about a failure months ago
            steps_to_ignore=steps_to_ignore,
            date_window_days=window_days,
            log_window_lines=log_window_lines,
        )

    # ------------------------------------------------------------------ public
    def enrich(
        self, incidents: list[KbIncident], previous: dict[str, EnrichedIncident] | None = None
    ) -> tuple[list[EnrichedIncident], EnrichStats]:
        previous = previous or {}
        stats = EnrichStats(total=len(incidents))
        out: list[EnrichedIncident] = []
        for inc in incidents:
            prev = previous.get(inc.inc_id)
            if prev is not None and prev.enrichment_status == "ok":
                # Text fields (RCA, category) may have been edited since; evidence stays.
                out.append(prev.model_copy(update=inc.model_dump()))
                stats.reused_ok += 1
            else:
                out.append(self.enrich_one(inc, stats))
                stats.processed += 1
            status = out[-1].enrichment_status
            stats.status[status] = stats.status.get(status, 0) + 1
        return out, stats

    def enrich_one(self, inc: KbIncident, stats: EnrichStats | None = None) -> EnrichedIncident:
        stats = stats or EnrichStats()
        parsed_short = parse_alert(inc.short_description, "", self.catalog)
        parsed = parse_alert(inc.short_description, inc.description, self.catalog)
        workflow, namespace = parsed.workflow_run, parsed.namespace
        workflow_from = (
            "short_description"
            if parsed_short.workflow_run
            else "description"
            if workflow
            else "none"
        )
        final_message = final_message_of(inc.description)
        base: dict[str, Any] = {
            **inc.model_dump(),
            "namespace": namespace,
            "workflow_run": workflow,
            "pipeline": parsed.pipeline,
            "final_message": final_message,
            "log_key": None,
            "failed_step": step_from_final_message(final_message),
            "failure_kind": None,
            "error_signature": "",
            "enrichment_status": "no_logs",
            "enrichment_source": "alert_text",
            "workflow_from": workflow_from,
            "enriched_at": datetime.now(timezone.utc),
        }

        if self.archive is not None:
            found = self.archive.find(inc.inc_id, inc.created_at.date(), self.window_days, workflow)
            if found is not None and found.primary is not None:
                stats.from_archive += 1
                return self._from_failure(base, found, "investigation_archive")

        if workflow is None and namespace is not None:
            stats.log_scans += 1
            picked = self._scan(namespace, inc.created_at)
            if picked is not None:
                workflow = picked.workflow
                spec = self.catalog.pipeline_of_workflow(workflow)
                base.update(
                    workflow_run=workflow,
                    pipeline=spec.name if spec else base["pipeline"],
                    workflow_from="log_scan",
                )
        if workflow is None or namespace is None:
            return EnrichedIncident.model_validate(base)

        if not find_workflow_logs(
            self.logs, namespace, workflow, inc.created_at.date(), self.window_days
        ):
            return EnrichedIncident.model_validate(base)  # no_logs
        failure = self.collector.collect(self._context(inc, base, workflow, namespace))
        return self._from_failure(base, failure, "log_archive")

    # ------------------------------------------------------------------ helpers
    def _context(
        self, inc: KbIncident, base: dict[str, Any], workflow: str, namespace: str
    ) -> IncidentContext:
        return IncidentContext(
            run_id=f"kb-{inc.inc_id}",
            source="manual",
            nr_issue_id=f"kb-{inc.inc_id}",
            inc_id=inc.inc_id,
            short_desc=inc.short_description,
            description=inc.description,
            workflow_run=workflow,
            namespace=namespace,
            client=namespace.removeprefix("pl-").removesuffix("-ns"),
            team=None,
            pipeline=base["pipeline"],
            opened_at=inc.created_at,
        )

    def _from_failure(
        self, base: dict[str, Any], wf: WorkflowFailure, source: str
    ) -> EnrichedIncident:
        primary = wf.primary
        if primary is None:
            status = "no_logs" if wf.source == "none" else "no_error_found"
            return EnrichedIncident.model_validate({**base, "enrichment_status": status})
        found_error = wf.failure_kind != "unknown" or bool(wf.error_lines) or bool(primary.message)
        return EnrichedIncident.model_validate(
            {
                **base,
                "workflow_run": wf.inc_context.workflow_run or base["workflow_run"],
                "log_key": primary.log_key,
                "failed_step": primary.step,
                "failure_kind": wf.failure_kind,
                "error_signature": wf.error_signature if found_error else "",
                "enrichment_status": "ok" if found_error else "no_error_found",
                "enrichment_source": source,
            }
        )

    def _scan(self, namespace: str, created: datetime) -> LogObject | None:
        """The log with the most error lines in the namespace, ±window around `created`."""
        best: tuple[int, float, LogObject] | None = None
        for obj in find_workflow_logs(self.logs, namespace, None, created.date(), self.window_days):
            if self.catalog.pipeline_of_workflow(obj.workflow) is None:
                continue
            try:
                text = self.logs.read(obj.key)
            except Exception as exc:
                log.warning("log unreadable during scan", extra={"key": obj.key, "error": str(exc)})
                continue
            if obj.step in self.ignore:
                # The exit handler's FINAL_MESSAGE counts each failed node it reports
                # (a pod that never started leaves no log of its own).
                final = argo_nodes.final_message_from_log(text)
                errors = len(argo_nodes.parse_final_message(final)) if final else 0
            else:
                ex = log_extractor.extract(text)
                errors = len(ex.error_lines) + len(ex.tracebacks)
            if errors == 0:
                continue
            # Ties: the log closest in time to the incident.
            distance = -abs((obj.last_modified - created).total_seconds())
            if best is None or (errors, distance) > best[:2]:
                best = (errors, distance, obj)
        return best[2] if best else None
