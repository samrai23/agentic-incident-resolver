"""Weekly knowledge refresh (CronWorkflow `kb-refresh`; BUILD_SPEC 4.3 and 11).

    export  → kb/reports/servicenow_weekly_report_<date>.pdf
    parse   → kb/data/incidents_raw.parquet     (this export's rows)
    enrich  → kb/data/incidents.parquet         (all incidents so far, with evidence)
    build   → kb/index/{faiss.index, bm25.json, meta.json, manifest.json}

**Incremental.** The first run (no `incidents.parquet`) exports `kb_backfill_weeks`;
later runs export `kb_export_weeks` and merge them into what is already known, newest
export row winning. Enrichment skips rows already `ok`. When the documents are unchanged
(same `content_hash`) the index is not rebuilt, so readers don't reload for nothing.

    python -m pipeline.knowledge.refresh                    # all stages, .env settings
    python -m pipeline.knowledge.refresh --offline          # data/generated -> data/kb
    python -m pipeline.knowledge.refresh --stage parse --run-id kb-refresh-x1y2z  # one stage

The CronWorkflow runs the stages as separate steps (export -> parse -> enrich -> build);
they hand over through `kb/` and the run report `kb/runs/<run_id>.json`.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import sys
import tempfile
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

from pydantic import BaseModel, Field, ValidationError

from pipeline.catalog import Catalog, get_catalog
from pipeline.clients.logstore import LocalLogStore, LogStore, S3LogStore
from pipeline.clients.objectstore import (
    LocalObjectStore,
    ObjectStore,
    S3ObjectStore,
    make_s3_client,
)
from pipeline.knowledge.embedder import Embedder, FastEmbedder
from pipeline.knowledge.enrichment import Enricher, EnrichStats, InvestigationArchive
from pipeline.knowledge.export import Exporter, exporter_from_settings, parse_csv, write_report
from pipeline.knowledge.index_builder import MANIFEST_FILE, build_index
from pipeline.knowledge.pdf_parser import ParseStats, parse_pdf
from pipeline.logging_setup import configure_logging
from pipeline.models import EnrichedIncident, KbIncident, KbManifest
from pipeline.settings import Settings, load_settings

log = logging.getLogger(__name__)

RAW_PARQUET = "data/incidents_raw.parquet"
ENRICHED_PARQUET = "data/incidents.parquet"


class RefreshReport(BaseModel):
    run_id: str
    started_at: datetime
    finished_at: datetime | None = None
    mode: str  # "backfill" | "incremental"
    weeks: int
    exported_rows: int = 0
    report_key: str = ""
    parse: ParseStats = Field(default_factory=ParseStats)
    known_before: int = 0
    new_incidents: int = 0
    updated_incidents: int = 0
    total_incidents: int = 0
    enrichment: EnrichStats = Field(default_factory=EnrichStats)
    index_rebuilt: bool = False
    build_id: str | None = None
    embedding_model: str = ""


# --------------------------------------------------------------------------- parquet
def to_parquet(models: list[BaseModel]) -> bytes:
    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [m.model_dump(mode="json") for m in models]
    table = pa.Table.from_pylist(rows) if rows else pa.table({})
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def from_parquet(data: bytes, model: type[BaseModel]) -> list:
    import pyarrow.parquet as pq

    out = []
    for row in pq.read_table(io.BytesIO(data)).to_pylist():
        try:
            out.append(model.model_validate(row))
        except ValidationError as exc:
            log.warning("dropping unreadable stored row", extra={"error": str(exc)[:200]})
    return out


# --------------------------------------------------------------------------- refresh
STAGES = ("export", "parse", "enrich", "build")


class KnowledgeRefresher:
    """The four refresh stages. Each is re-runnable on its own; they hand over through the
    knowledge-base store (`kb/`) and a per-run report at `kb/runs/<run_id>.json`."""

    def __init__(
        self,
        exporter: Exporter,
        kb: ObjectStore,
        enricher: Enricher,
        embedder: Embedder | Callable[[], Embedder],
        *,
        prefix: str = "kb/",
        export_weeks: int = 2,
        backfill_weeks: int = 156,
    ) -> None:
        self.exporter = exporter
        self.kb = kb
        self.enricher = enricher
        self._embedder = embedder
        self.prefix = prefix.rstrip("/") + "/"
        self.export_weeks = export_weeks
        self.backfill_weeks = backfill_weeks

    @property
    def embedder(self) -> Embedder:
        # Only the build stage embeds; the other pods never load the model.
        if callable(self._embedder) and not hasattr(self._embedder, "embed"):
            self._embedder = self._embedder()
        return self._embedder  # type: ignore[return-value]

    def key(self, rel: str) -> str:
        return self.prefix + rel

    def previous(self) -> dict[str, EnrichedIncident]:
        raw = self.kb.get(self.key(ENRICHED_PARQUET))
        rows = from_parquet(raw, EnrichedIncident) if raw else []
        return {r.inc_id: r for r in rows}

    def current_manifest(self) -> KbManifest | None:
        raw = self.kb.get(self.key(f"index/{MANIFEST_FILE}"))
        return KbManifest.model_validate_json(raw) if raw else None

    # ------------------------------------------------------------------ report
    def report_key(self, run_id: str) -> str:
        return self.key(f"runs/{run_id}.json")

    def load_report(self, run_id: str) -> RefreshReport:
        raw = self.kb.get(self.report_key(run_id))
        if raw is None:
            raise RuntimeError(f"no refresh report {self.report_key(run_id)}: run `export` first")
        return RefreshReport.model_validate_json(raw)

    def save_report(self, run_id: str, report: RefreshReport) -> None:
        self.kb.put(
            self.report_key(run_id), report.model_dump_json(indent=1).encode(), "application/json"
        )

    # ------------------------------------------------------------------ stages
    def export(self, run_id: str, now: datetime | None = None) -> RefreshReport:
        """Export resolved incidents and publish the PDF (what a human gets by email)."""
        now = now or datetime.now(timezone.utc)
        known = len(self.previous())
        mode = "incremental" if known else "backfill"
        weeks = self.export_weeks if known else self.backfill_weeks
        report = RefreshReport(
            run_id=run_id, started_at=now, mode=mode, weeks=weeks, known_before=known
        )
        log.info("kb export", extra={"mode": mode, "weeks": weeks, "known": known})
        rows = self.exporter.export(weeks)
        report.exported_rows = len(rows)
        name = f"servicenow_weekly_report_{now:%Y-%m-%d}.pdf"
        with tempfile.TemporaryDirectory() as tmp:
            pdf = Path(tmp) / name
            write_report(rows, pdf, f"Resolved incidents - last {weeks} week(s)")
            report.report_key = self.key(f"reports/{name}")
            self.kb.put(report.report_key, pdf.read_bytes(), "application/pdf")
        self.save_report(run_id, report)
        return report

    def parse(self, run_id: str) -> RefreshReport:
        """Parse the published PDF (never the CSV: the PDF is the contract, as in v3)."""
        report = self.load_report(run_id)
        data = self.kb.get(report.report_key)
        if data is None:
            raise RuntimeError(f"report {report.report_key} not found")
        with tempfile.TemporaryDirectory() as tmp:
            pdf = Path(tmp) / Path(report.report_key).name
            pdf.write_bytes(data)
            parsed, report.parse = parse_pdf(pdf)
        self.kb.put(self.key(RAW_PARQUET), to_parquet(parsed))
        self.save_report(run_id, report)
        return report

    def enrich(self, run_id: str) -> RefreshReport:
        """Merge this export into what is known (newest wins) and enrich incrementally."""
        report = self.load_report(run_id)
        raw = self.kb.get(self.key(RAW_PARQUET))
        parsed: list[KbIncident] = from_parquet(raw, KbIncident) if raw else []
        previous = self.previous()
        merged: dict[str, KbIncident] = {
            k: KbIncident.model_validate(v.model_dump(include=set(KbIncident.model_fields)))
            for k, v in previous.items()
        }
        report.new_incidents = report.updated_incidents = 0
        for inc in parsed:
            old = merged.get(inc.inc_id)
            if old is None:
                report.new_incidents += 1
            elif old != inc:
                report.updated_incidents += 1
            if old is None or inc.updated_at >= old.updated_at:
                merged[inc.inc_id] = inc
        ordered = sorted(merged.values(), key=lambda i: (i.created_at, i.inc_id))
        report.total_incidents = len(ordered)
        enriched, report.enrichment = self.enricher.enrich(ordered, previous)
        self.kb.put(self.key(ENRICHED_PARQUET), to_parquet(enriched))
        self.save_report(run_id, report)
        return report

    def build(self, run_id: str, force: bool = False) -> RefreshReport:
        """Build the index; upload it (manifest last) unless the documents are unchanged."""
        report = self.load_report(run_id)
        raw = self.kb.get(self.key(ENRICHED_PARQUET))
        enriched: list[EnrichedIncident] = from_parquet(raw, EnrichedIncident) if raw else []
        report.embedding_model = self.embedder.model_name
        built = build_index(
            enriched,
            self.embedder,
            source_report=self.kb.uri(report.report_key),
            enrichment=report.enrichment.status,
        )
        current = self.current_manifest()
        if (
            not force
            and current is not None
            and current.content_hash == built.manifest.content_hash
        ):
            report.index_rebuilt = False
            report.build_id = current.build_id
            log.info(
                "index unchanged; keeping the current build", extra={"build_id": current.build_id}
            )
        else:
            for fname, data in built.files.items():
                self.kb.put(self.key(f"index/{fname}"), data)
            self.kb.put(
                self.key(f"index/{MANIFEST_FILE}"),
                built.manifest.model_dump_json(indent=1).encode(),
                "application/json",
            )
            report.index_rebuilt = True
            report.build_id = built.manifest.build_id
        report.finished_at = datetime.now(timezone.utc)
        self.save_report(run_id, report)
        log.info("kb refresh finished", extra=json.loads(report.model_dump_json()))
        return report

    def run(
        self, run_id: str | None = None, now: datetime | None = None, force_rebuild: bool = False
    ) -> RefreshReport:
        """All four stages in one process (local runs, notebooks, tests)."""
        now = now or datetime.now(timezone.utc)
        run_id = run_id or f"local-{now:%Y%m%dT%H%M%SZ}"
        self.export(run_id, now)
        self.parse(run_id)
        self.enrich(run_id)
        return self.build(run_id, force=force_rebuild)


# --------------------------------------------------------------------------- wiring
class CsvExporter:
    """Offline exporter: rows from an export CSV file (the generated history)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.source = str(path)

    def export(self, weeks: int) -> list[dict[str, str]]:
        return parse_csv(self.path.read_text(encoding="utf-8"))


def build_refresher(
    s: Settings,
    *,
    offline: bool = False,
    csv_path: Path | None = None,
    logs_dir: Path | None = None,
    kb_dir: Path | None = None,
    embedder: Embedder | None = None,
    catalog: Catalog | None = None,
) -> KnowledgeRefresher:
    catalog = catalog or get_catalog()
    archive: InvestigationArchive | None
    logs: LogStore
    if offline:
        exporter: Exporter = CsvExporter(csv_path or Path("data/generated/servicenow_export.csv"))
        logs = LocalLogStore(logs_dir or Path("data/generated/history_logs"))
        kb: ObjectStore = LocalObjectStore(kb_dir or Path("data/kb"), bucket="local-kb")
        archive = None
    else:
        exporter = exporter_from_settings(s)
        logs = S3LogStore.from_settings(s)
        client = make_s3_client(s)
        kb = S3ObjectStore(client, s.kb_bucket)
        archive = InvestigationArchive(S3ObjectStore(client, s.archive_bucket))
    enricher = Enricher(
        logs,
        catalog,
        archive,
        window_days=s.date_window_days,
        steps_to_ignore=s.steps_to_ignore,
        log_window_lines=s.log_window_lines,
    )
    return KnowledgeRefresher(
        exporter,
        kb,
        enricher,
        embedder or (lambda: FastEmbedder.from_settings(s)),
        prefix=s.kb_prefix,
        export_weeks=s.kb_export_weeks,
        backfill_weeks=s.kb_backfill_weeks,
    )


def _need(run_id: str | None) -> str:
    if not run_id:
        raise SystemExit("--run-id is required with --stage")
    return run_id


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--offline", action="store_true", help="local files instead of SN + S3")
    ap.add_argument("--csv", type=Path, default=None, help="offline: export CSV")
    ap.add_argument("--logs-dir", type=Path, default=None, help="offline: archived logs root")
    ap.add_argument("--kb-dir", type=Path, default=None, help="offline: knowledge-base dir")
    ap.add_argument("--stage", choices=(*STAGES, "all"), default="all", help="one stage, or all")
    ap.add_argument("--run-id", default=None, help="refresh run id (the Argo workflow name)")
    ap.add_argument("--force-rebuild", action="store_true", help="rebuild even if unchanged")
    ap.add_argument("--report", type=Path, default=None, help="also write the report JSON here")
    args = ap.parse_args(argv)

    s = load_settings()
    configure_logging(s.log_level)
    refresher = build_refresher(
        s, offline=args.offline, csv_path=args.csv, logs_dir=args.logs_dir, kb_dir=args.kb_dir
    )
    if args.stage == "all":
        report = refresher.run(args.run_id, force_rebuild=args.force_rebuild)
    elif args.stage == "build":
        report = refresher.build(_need(args.run_id), force=args.force_rebuild)
    else:
        report = getattr(refresher, args.stage)(_need(args.run_id))
    text = report.model_dump_json(indent=1)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(text, encoding="utf-8", newline="\n")
    sys.stdout.write(text + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
