"""Offline replay (BUILD_SPEC section 15): the held-out history through the copilot's code.

No cluster. For each fold, the index is built from the other folds; each held-out
incident then goes through what the triage steps run:

1. the alert parser on the incident text (alert-parse accuracy);
2. the evidence collector over the incident's archived logs, with the Argo API answering
   "expired" for everything, as for any old incident (failed-step accuracy);
3. retrieval from an index built without the held-out fold, ranked three ways
   (hybrid, dense, BM25) for hit@3; the hybrid list feeds the router as in production;
4. the router at the configured threshold, recording the signals the calibration sweeps;
5. diagnosis: a one-shot diagnosis for every incident with evidence (the calibration
   needs to know how one-shot would do at any threshold) and, for incidents the router
   sends down the novel path, the ReAct agent over in-process MCP servers.

The LLM is the real gateway with the disk cache, a fake, or none (retrieval and routing
only). Nothing here writes outside `data/eval/`.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from eval.build_golden_set import OfflineGolden
from eval.metrics import CalibrationCase
from pipeline.catalog import Catalog, get_catalog
from pipeline.clients.argo import FakeArgoClient
from pipeline.clients.logstore import LocalLogStore
from pipeline.clients.mcp_client import McpClient
from pipeline.clients.objectstore import LocalObjectStore
from pipeline.code.host import CodeHost
from pipeline.evidence.alert_parser import parse_alert
from pipeline.evidence.collector import Collector
from pipeline.investigation.router import deploy_touches_stack
from pipeline.investigation.service import (
    investigate_novel_path,
    investigate_one_shot,
    retrieve,
    score_and_route,
)
from pipeline.investigation.toolbox import Toolbox
from pipeline.knowledge.embedder import Embedder
from pipeline.knowledge.enrichment import Enricher
from pipeline.knowledge.index_builder import build_index
from pipeline.knowledge.retriever import ReloadingRetriever, Retriever
from pipeline.models import (
    EnrichedIncident,
    IncidentContext,
    KbIncident,
    RCAResponse,
    ScoreRouteOutput,
    WorkflowFailure,
)

log = logging.getLogger("eval.replay")

MODES = ("hybrid", "dense", "bm25")
LlmMode = Literal["real", "fake", "none"]


class Diagnosis(BaseModel):
    category: str
    confidence: float
    source_path: str
    failed_step: str
    llm_calls: int
    tool_calls: list[str] = Field(default_factory=list)
    degraded: bool
    latency_s: float

    @classmethod
    def of(cls, rca: RCAResponse, latency_s: float) -> Diagnosis:
        return cls(
            category=rca.category,
            confidence=rca.confidence,
            source_path=rca.source_path,
            failed_step=rca.failed_step,
            llm_calls=rca.llm_calls,
            tool_calls=rca.tool_calls,
            degraded=rca.source_path == "none",
            latency_s=round(latency_s, 2),
        )


class OfflineCase(BaseModel):
    kind: Literal["known", "unseen"] = "known"  # unseen: its whole pattern left out of the index
    number: str
    scenario: str
    category: str
    expected_step: str
    has_logs: bool
    parsed_workflow: str | None
    parsed_namespace: str | None
    workflow_in_text: bool  # the alert text names the workflow at all
    parse_ok: bool  # found what the text holds (the workflow if named; else none) + namespace
    evidence: bool
    evidence_step: str
    step_ok: bool
    hits: dict[str, list[str]]  # mode -> scenarios of the top-k hits (eval labels)
    hit_categories: dict[str, list[str]]  # mode -> root-cause categories of the top-k hits
    route: str
    route_reason: str
    calibration: CalibrationCase
    one_shot: Diagnosis | None = None
    novel: Diagnosis | None = None

    @property
    def routed_diagnosis(self) -> Diagnosis | None:
        """What the copilot would have answered: the diagnosis of the path it routed to."""
        return self.one_shot if self.route == "one_shot" else self.novel


# --------------------------------------------------------------------------- inputs
def load_history(history_dir: Path) -> list[KbIncident]:
    """The weekly PDF through the knowledge-base parser (the production path); the CSV
    export if the PDF was not rendered."""
    from pipeline.knowledge.pdf_parser import parse_pdf, records_to_incidents

    pdf = history_dir / "servicenow_weekly_report.pdf"
    if pdf.is_file():
        incidents, _ = parse_pdf(pdf)
        return incidents
    from pipeline.knowledge.export import parse_csv

    text = (history_dir / "servicenow_export.csv").read_text(encoding="utf-8")
    return records_to_incidents(parse_csv(text))


class Replay:
    def __init__(
        self,
        golden: list[OfflineGolden],
        history_dir: Path,
        embedder: Embedder,
        *,
        threshold: float,
        top_k: int = 5,
        k: int = 3,
        code_host: CodeHost | None = None,
        catalog: Catalog | None = None,
        work_dir: Path,
        window_days: int = 2,
        max_tool_calls: int = 10,
    ) -> None:
        self.golden = {g.number: g for g in golden}
        self.catalog = catalog or get_catalog()
        self.embedder = embedder
        self.threshold = threshold
        self.top_k = top_k
        self.k = k
        self.code_host = code_host
        self.logs = LocalLogStore(history_dir / "history_logs")
        self.work_dir = work_dir
        self.max_tool_calls = max_tool_calls
        self.enricher = Enricher(self.logs, self.catalog, None, window_days=window_days)
        self.collector = Collector(FakeArgoClient(), self.logs, self.catalog, dq=None)

        incidents = [i for i in load_history(history_dir) if i.inc_id in self.golden]
        self.enriched, _ = self.enricher.enrich(incidents)
        missing = sorted(set(self.golden) - {i.inc_id for i in incidents})
        if missing:
            log.warning(
                "golden incidents missing from the parsed history", extra={"n": len(missing)}
            )
        self.folds = sorted({g.fold for g in golden if g.fold >= 0})
        self.scenarios = sorted({g.scenario for g in golden})
        self.use_fold(self.folds[0] if self.folds else 0)

    def use_fold(self, fold: int) -> None:
        """Index every incident outside `fold`; hold `fold` out."""
        self._split(
            f"fold{fold}",
            "known",
            lambda g: g.fold != fold,
            lambda g: g.fold == fold,
        )

    def use_unseen(self, scenario: str) -> None:
        """Leave one root-cause pattern out of the index entirely: its incidents are
        failures the knowledge base has never seen, which the router should send to the
        novel path. The calibration needs them; stratified folds alone have none."""
        self._split(
            f"unseen-{scenario}",
            "unseen",
            lambda g: g.scenario != scenario,
            lambda g: g.scenario == scenario,
        )

    def _split(
        self,
        name: str,
        kind: Literal["known", "unseen"],
        indexed: Callable[[OfflineGolden], bool],
        held: Callable[[OfflineGolden], bool],
    ) -> None:
        self.split_name, self.kind = name, kind
        self.train = [e for e in self.enriched if indexed(self.golden[e.inc_id])]
        self.holdout = [e for e in self.enriched if held(self.golden[e.inc_id])]
        built = build_index(self.train, self.embedder, source_report=f"eval:{name}")
        self.retriever = Retriever.from_files(built.manifest, built.files, self.embedder)
        # The history MCP server reads the same index (for the novel path).
        self.kb_store = LocalObjectStore(self.work_dir / f"kb-{name}", bucket="eval-kb")
        for name, data in built.files.items():
            self.kb_store.put(f"kb/index/{name}", data)
        self.kb_store.put("kb/index/manifest.json", built.manifest.model_dump_json().encode())

    # ----------------------------------------------------------------- one incident
    def context(self, inc: EnrichedIncident) -> IncidentContext:
        return IncidentContext(
            run_id=f"eval-{inc.inc_id}",
            source="manual",
            nr_issue_id=f"eval-{inc.inc_id}",
            inc_id=inc.inc_id,
            short_desc=inc.short_description,
            description=inc.description,
            workflow_run=inc.workflow_run,
            namespace=inc.namespace,
            client=(inc.namespace or "").removeprefix("pl-").removesuffix("-ns") or None,
            team=None,
            pipeline=inc.pipeline,
            opened_at=inc.created_at,
        )

    def label(self, inc_id: str) -> str:
        g = self.golden.get(inc_id)
        return g.scenario if g else "?"

    def prepare(self, inc: EnrichedIncident) -> tuple[OfflineCase, ScoreRouteOutput]:
        g = self.golden[inc.inc_id]
        parsed = parse_alert(inc.short_description, inc.description, self.catalog)
        named = g.workflow in f"{inc.short_description}\n{inc.description}"
        failure: WorkflowFailure = self.collector.collect(self.context(inc))
        hits: dict[str, list[str]] = {}
        cats: dict[str, list[str]] = {}
        for mode in MODES:
            found = (
                self.retriever.search_failure(
                    failure.inc_context.pipeline,
                    failure.failed_step,
                    failure.error_signature,
                    self.k,
                    mode=mode,  # type: ignore[arg-type]
                )
                if failure.error_signature
                else []
            )
            hits[mode] = [self.label(h.inc_id) for h in found]
            cats[mode] = [h.root_cause_category for h in found]
        retrieval = retrieve(
            f"eval-{inc.inc_id}",
            failure,
            self.retriever,
            self.catalog,
            self.code_host,
            top_k=self.top_k,
        )
        routed = score_and_route(retrieval, self.threshold)
        top = retrieval.similar[0] if retrieval.similar else None
        cal = CalibrationCase(
            similarity=routed.route.similarity,
            step_match=routed.route.step_match,
            forced=failure.failure_kind == "oom_killed"
            and top is not None
            and top.root_cause_category == "resource_limits",
            blocked=bool(deploy_touches_stack(failure)),
            # Without an LLM the top hit's category stands in for the one-shot answer
            # (replaced by the real diagnosis when one is run).
            one_shot_correct=top is not None and top.root_cause_category == g.category,
        )
        case = OfflineCase(
            kind=self.kind,
            number=inc.inc_id,
            scenario=g.scenario,
            category=g.category,
            expected_step=g.failed_step,
            has_logs=g.has_logs,
            parsed_workflow=parsed.workflow_run,
            parsed_namespace=parsed.namespace,
            workflow_in_text=named,
            parse_ok=parsed.workflow_run == (g.workflow if named else None)
            and parsed.namespace == g.namespace,
            evidence=failure.primary is not None,
            evidence_step=failure.failed_step,
            step_ok=failure.failed_step == g.failed_step,
            hits=hits,
            hit_categories=cats,
            route=routed.route.path,
            route_reason=routed.route.reason,
            calibration=cal,
        )
        return case, routed

    # ----------------------------------------------------------------- the novel path's tools
    @contextmanager
    def toolbox_factory(self) -> Iterator[Callable[[], Toolbox]]:
        from mcp_servers.argo_workflows_mcp.server import build_server as build_argo
        from mcp_servers.historical_inc_mcp.server import build_server as build_history
        from mcp_servers.log_mcp.server import build_server as build_logs

        history = ReloadingRetriever(self.kb_store, self.embedder, prefix="kb/")
        made: list[Toolbox] = []

        def make() -> Toolbox:
            clients: dict[str, McpClient] = {
                "argo_workflows": McpClient(build_argo(FakeArgoClient()), name="argo").start(),
                "archived_logs": McpClient(build_logs(self.logs), name="logs").start(),
                "incident_history": McpClient(build_history(history), name="history").start(),
            }
            box = Toolbox(clients, self.code_host, self.catalog, max_calls=self.max_tool_calls)
            made.append(box)
            return box

        try:
            yield make
        finally:
            for box in made:
                box.close()

    # ----------------------------------------------------------------- all incidents
    def run_all(
        self,
        gateway: Any | None,
        *,
        limit: int | None = None,
        novel: bool = True,
        max_llm_calls: int = 8,
        progress: Callable[[str], None] | None = None,
        unseen: bool = True,
    ) -> list[OfflineCase]:
        """Every fold in turn, then every pattern left out in turn (`unseen`); `limit` caps
        the incidents per split."""
        cases: list[OfflineCase] = []
        splits: list[Callable[[], None]] = [lambda f=f: self.use_fold(f) for f in self.folds]
        if unseen:
            splits += [lambda s=s: self.use_unseen(s) for s in self.scenarios]
        for use in splits:
            use()
            cases += self.run(
                gateway, limit=limit, novel=novel, max_llm_calls=max_llm_calls, progress=progress
            )
        return cases

    def run(
        self,
        gateway: Any | None,
        *,
        limit: int | None = None,
        novel: bool = True,
        max_llm_calls: int = 8,
        progress: Callable[[str], None] | None = None,
    ) -> list[OfflineCase]:
        """The current fold's held-out incidents."""
        cases: list[OfflineCase] = []
        todo = sorted(self.holdout, key=lambda e: e.inc_id)[: limit or None]
        with ExitStack() as stack:
            factory = stack.enter_context(self.toolbox_factory()) if gateway and novel else None
            for n, inc in enumerate(todo, start=1):
                case, routed = self.prepare(inc)
                if gateway is not None and case.evidence:
                    t0 = time.monotonic()
                    out = investigate_one_shot(routed, gateway, self.catalog)
                    if out.rca is not None:
                        case.one_shot = Diagnosis.of(out.rca, time.monotonic() - t0)
                        case.calibration.one_shot_correct = out.rca.category == case.category
                    if factory is not None and case.route == "novel":
                        t0 = time.monotonic()
                        out = investigate_novel_path(
                            routed,
                            gateway,
                            self.catalog,
                            mode="react",
                            holmes=None,
                            toolbox_factory=factory,
                            max_llm_calls=max_llm_calls,
                            holmes_timeout_s=0,
                        )
                        if out.rca is not None:
                            case.novel = Diagnosis.of(out.rca, time.monotonic() - t0)
                cases.append(case)
                if progress:
                    progress(f"{self.split_name}: {n}/{len(todo)} {case.number} route={case.route}")
        return cases

    def llm_estimate(
        self, limit: int | None, novel: bool, max_llm_calls: int, unseen: bool = True
    ) -> dict[str, int]:
        """Upper bound on LLM calls before any is made (cache hits make it cheaper)."""
        incidents = one_shot = routed_novel = 0
        splits: list[Callable[[], None]] = [lambda f=f: self.use_fold(f) for f in self.folds]
        if unseen:
            splits += [lambda s=s: self.use_unseen(s) for s in self.scenarios]
        for use in splits:
            use()
            for inc in sorted(self.holdout, key=lambda e: e.inc_id)[: limit or None]:
                incidents += 1
                case, _ = self.prepare(inc)
                if case.evidence:
                    one_shot += 1
                    routed_novel += case.route == "novel"
        # one-shot: 1 call + up to 1 repair; novel: the agent's cap + 1 normalising call
        upper = one_shot * 2 + (routed_novel * (max_llm_calls + 1) if novel else 0)
        return {
            "incidents": incidents,
            "one_shot_calls": one_shot,
            "novel_runs": routed_novel if novel else 0,
            "upper_bound_calls": upper,
        }
