"""Read the workflow, namespace, client and team out of an alert's text.

Searches the title, description, alert annotations and entity names, in that order, and
accepts both title styles in use:

    sales-forecast-x7k2p in pl-freshmart-ns failed for team : forecasting   (this project)
    sales-forecast-x7k2p failed | namespace: pl-freshmart-ns | team: forecasting (v3 sample)

A workflow candidate only counts if it belongs to a known pipeline (config/pipelines.yaml),
so words that merely look like run names are ignored. It never invents a value: anything
it can't find stays None.
"""

from __future__ import annotations

import re

from pydantic import BaseModel

from pipeline.catalog import Catalog

WORKFLOW_RE = re.compile(r"\b([a-z][a-z0-9-]*?-[a-z0-9]{5})\b")
NAMESPACE_RE = re.compile(r"\b(pl-([a-z0-9-]+)-ns)\b")
TEAM_RE = re.compile(r"\bteam\s*[:=]\s*([a-z][a-z0-9_-]+)", re.IGNORECASE)


class ParsedAlert(BaseModel):
    workflow_run: str | None
    pipeline: str | None
    namespace: str | None
    client: str | None
    team: str | None


def _first_workflow(texts: list[str], catalog: Catalog) -> tuple[str | None, str | None]:
    for text in texts:
        for m in WORKFLOW_RE.finditer(text):
            candidate = m.group(1)
            spec = catalog.pipeline_of_workflow(candidate)
            # The run suffix must be exactly what Argo appends: <pipeline>-<5 chars>.
            if spec is not None and len(candidate) == len(spec.name) + 6:
                return candidate, spec.name
    return None, None


def parse_alert(
    title: str,
    description: str,
    catalog: Catalog,
    *,
    annotations: dict[str, str] | None = None,
    entity_names: list[str] | None = None,
) -> ParsedAlert:
    texts = [title, description, *(annotations or {}).values(), *(entity_names or [])]
    workflow, pipeline = _first_workflow(texts, catalog)
    namespace = client = team = None
    for text in texts:
        if namespace is None and (m := NAMESPACE_RE.search(text)):
            namespace, client = m.group(1), m.group(2)
        if team is None and (m := TEAM_RE.search(text)):
            team = m.group(1).lower()
    return ParsedAlert(
        workflow_run=workflow, pipeline=pipeline, namespace=namespace, client=client, team=team
    )
