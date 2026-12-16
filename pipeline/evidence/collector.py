"""Build the `WorkflowFailure` for an incident (the v3 `fetch_failure_context`).

Strategy:
  1. Argo API: the workflow's failed Pod nodes (exit codes, termination reasons, messages).
  2. If Argo no longer has the workflow (TTL) or is unreachable: rebuild the same nodes from
     the S3 log archive (±`date_window_days` around the incident).
  3. Log text of the primary node: S3 archive first, the live pod log as a fallback.
  4. Data-quality probe for data-ish failures: only when the failure is a Python exception
     and the failing step reads a mart (config/pipelines.yaml).

**Allow-list.** Only these reach the result: node ids, steps, templates, phases, exit
codes, termination reasons, node messages, timestamps, FINAL_MESSAGE, extracted log text,
DQ findings and deploy changes. Never workflow arguments, labels or annotations: they are
written by people and tooling and could carry anything, including a scenario name.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

from pipeline.catalog import Catalog
from pipeline.clients._http import UpstreamError
from pipeline.clients.argo import ArgoClient
from pipeline.clients.dataquality import DataQuality
from pipeline.clients.logstore import LogStore, find_workflow_logs, s3_uri
from pipeline.evidence import argo_nodes, log_extractor
from pipeline.models import DataQualityFinding, FailedNode, IncidentContext, WorkflowFailure

log = logging.getLogger(__name__)

DQ_KINDS = ("python_exception", "oom_killed")


class Collector:
    def __init__(
        self,
        argo: ArgoClient,
        logs: LogStore,
        catalog: Catalog,
        dq: DataQuality | None = None,
        *,
        steps_to_ignore: tuple[str, ...] = ("record-failure", "push-failure-event"),
        date_window_days: int = 2,
        log_window_lines: int = 100,
    ) -> None:
        self.argo = argo
        self.logs = logs
        self.catalog = catalog
        self.dq = dq
        self.ignore = steps_to_ignore
        self.window_days = date_window_days
        self.log_window = log_window_lines

    # ------------------------------------------------------------------ public
    def collect(self, incident: IncidentContext) -> WorkflowFailure:
        ns, wf = incident.namespace, incident.workflow_run
        if not ns or not wf:
            log.warning("alert names no workflow/namespace; nothing to collect")
            return self._empty(incident, "the alert does not name a workflow and namespace")

        source, phase, final_message, nodes = self._nodes(incident, ns, wf)
        pipeline = incident.pipeline or (
            spec.name if (spec := self.catalog.pipeline_of_workflow(wf)) else None
        )
        order = (
            list(self.catalog.pipelines[pipeline].steps)
            if pipeline in self.catalog.pipelines
            else []
        )
        primary = argo_nodes.select_primary(nodes, order)
        if primary is None:
            return self._empty(
                incident,
                "no failed step found",
                source=source,
                phase=phase,
                final_message=final_message,
            )

        text, log_path = self._log_text(ns, wf, primary)
        lines = text.splitlines()
        ex = log_extractor.extract(text)
        tb = ex.last_traceback
        kind = argo_nodes.classify(primary, tb.exception_type if tb else None, tb is not None)
        if kind == "oom_killed":
            signature = log_extractor.oom_signature(primary.step, ex)
        elif tb is not None:
            signature = log_extractor.python_signature(ex)
        else:
            signature = log_extractor.generic_signature(primary.step, primary.message, ex)

        dq_findings: list[DataQualityFinding] = []
        tables = self.catalog.tables_read_by(pipeline or "", primary.step)
        # Data can explain a crash or a memory blow-up (volume), not an image pull or a timeout.
        if kind in DQ_KINDS and tables and self.dq and incident.client:
            dq_findings = self._probe(incident.client, tables, incident.opened_at.date())

        return WorkflowFailure(
            inc_context=incident,
            source=source,
            workflow_phase=phase,
            final_message=final_message,
            failed_nodes=nodes,
            primary=primary,
            failed_step=primary.step,
            failed_pod=primary.pod_name,
            failure_kind=kind,
            error_signature=signature,
            traceback=log_extractor.build_llm_context(
                primary.step,
                wf,
                primary.finished_at,
                log_path,
                lines,
                window=self.log_window,
            ),
            error_lines=ex.error_lines,
            warn_lines=ex.warn_lines,
            stack_files=ex.stack_files,
            stack_frames=log_extractor.own_frames(ex),
            log_path=log_path,
            data_quality=dq_findings,
            recent_deploys=[],  # filled by deploy correlation (pipeline.evidence.deploys)
        )

    # ------------------------------------------------------------------ steps
    def _nodes(
        self, incident: IncidentContext, ns: str, wf: str
    ) -> tuple[str, str | None, str | None, list[FailedNode]]:
        workflow: dict[str, Any] | None = None
        try:
            workflow = self.argo.get_workflow(ns, wf)
        except UpstreamError as exc:
            log.warning("Argo API unavailable; using the S3 archive", extra={"error": str(exc)})
        if workflow is not None:
            return (
                "argo_api",
                workflow.get("status", {}).get("phase"),
                argo_nodes.final_message_of(workflow),
                argo_nodes.failed_nodes_from_workflow(workflow, self.ignore),
            )
        objects = find_workflow_logs(self.logs, ns, wf, incident.opened_at.date(), self.window_days)
        if not objects:
            log.warning("workflow not in Argo and no archived logs", extra={"workflow": wf})
            return "none", None, None, []
        final_message = None
        for obj in reversed(objects):
            if obj.step == "record-failure":
                final_message = argo_nodes.final_message_from_log(self.logs.read(obj.key))
                if final_message:
                    break
        nodes = argo_nodes.failed_nodes_from_archive(objects, final_message, self.ignore)
        return "s3_archive", "Failed" if nodes else None, final_message, nodes

    def _log_text(self, ns: str, wf: str, primary: FailedNode) -> tuple[str, str | None]:
        if primary.log_key:
            try:
                return self.logs.read(primary.log_key), s3_uri(self.logs, primary.log_key)
            except Exception as exc:
                log.warning(
                    "archived log unreadable", extra={"key": primary.log_key, "error": str(exc)}
                )
        if primary.pod_name:
            try:
                text = self.argo.get_pod_log(ns, wf, primary.pod_name, tail=2000)
            except UpstreamError as exc:
                log.warning("live pod log unavailable", extra={"error": str(exc)})
                text = None
            if text is not None:
                return text, f"pod://{ns}/{primary.pod_name}"
        return "", None

    def _probe(self, client: str, tables: tuple[str, ...], as_of: date) -> list[DataQualityFinding]:
        assert self.dq is not None
        try:
            return self.dq.probe(client, tables, as_of)
        except Exception as exc:
            log.warning("data-quality probe failed", extra={"error": str(exc)[:300]})
            return [
                DataQualityFinding(
                    table=t, check="row_count", passed=False, detail=f"probe failed: {exc}"[:300]
                )
                for t in tables
            ]

    def _empty(
        self,
        incident: IncidentContext,
        reason: str,
        *,
        source: str = "none",
        phase: str | None = None,
        final_message: str | None = None,
    ) -> WorkflowFailure:
        return WorkflowFailure(
            inc_context=incident,
            source=source,  # type: ignore[arg-type]
            workflow_phase=phase,
            final_message=final_message,
            failed_nodes=[],
            primary=None,
            failed_step="",
            failed_pod=None,
            failure_kind="unknown",
            error_signature=reason,
            traceback="",
            error_lines=[],
            warn_lines=[],
            stack_files=[],
            log_path=None,
            data_quality=[],
            recent_deploys=[],
        )
