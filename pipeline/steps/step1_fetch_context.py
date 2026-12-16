"""Step 1: fetch the failure context (the v3 `fetch_failure_context`).

Input : incident.json (`ParseIncOutput`).
Output: workflow_failure.json (`FetchContextOutput`): failed nodes, the primary node,
        failure kind, error signature, LLM context window, error/warn lines, our stack
        files, the log location and data-quality findings. Argo API first, the S3 log
        archive when the workflow has expired. Then deploy correlation: commits to the
        pipeline's code since its last successful run (GitHub MCP, or the local repo).
"""

from __future__ import annotations

import logging
import sys

from pipeline.catalog import get_catalog
from pipeline.clients.argo import HttpArgoClient
from pipeline.clients.dataquality import DataQuality
from pipeline.clients.logstore import S3LogStore
from pipeline.code.host import close_host, code_host_from_settings
from pipeline.evidence.collector import Collector
from pipeline.evidence.deploys import deploy_correlation
from pipeline.logging_setup import bind_run_id, configure_logging
from pipeline.models import FetchContextOutput, ParseIncOutput
from pipeline.settings import Settings, get_settings
from pipeline.steps._io import base_parser, read_model, write_model

log = logging.getLogger("pipeline.steps.step1_fetch_context")


def build_collector(settings: Settings) -> Collector:
    catalog = get_catalog()
    return Collector(
        HttpArgoClient.from_settings(settings),
        S3LogStore.from_settings(settings),
        catalog,
        DataQuality.from_settings(settings, catalog),
        steps_to_ignore=settings.steps_to_ignore,
        date_window_days=settings.date_window_days,
        log_window_lines=settings.log_window_lines,
    )


def main(argv: list[str] | None = None) -> int:
    parser = base_parser(__doc__.splitlines()[0])
    parser.add_argument("--incident", required=True)
    args = parser.parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level, service="step1-fetch-context")

    parsed = read_model(args.incident, ParseIncOutput)
    run_id = args.run_id or parsed.run_id
    with bind_run_id(run_id):
        collector = build_collector(settings)
        failure = collector.collect(parsed.incident)
        notes: list[str] = []
        if failure.primary is not None:
            host = code_host_from_settings(settings)
            try:
                deploys, note = deploy_correlation(
                    failure,
                    collector.catalog,
                    host,
                    collector.argo,
                    lookback_days=settings.deploy_lookback_days,
                )
            finally:
                close_host(host)
            failure = failure.model_copy(update={"recent_deploys": deploys})
            notes.append(f"deploy correlation: {note}")
        write_model(args.out, FetchContextOutput(run_id=run_id, failure=failure, notes=notes))
        log.info(
            "context fetched",
            extra={
                "source": failure.source,
                "failed_step": failure.failed_step,
                "failure_kind": failure.failure_kind,
                "dq_failed": [f.check for f in failure.data_quality if not f.passed],
                "recent_deploys": [d.sha[:7] for d in failure.recent_deploys],
                "out": args.out,
            },
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
