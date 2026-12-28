# Architecture (as built)

This page describes the system that runs today. BUILD_SPEC section 4 is the original design;
where the build differs (the v3 six-step workflow, separate writer servers, the API), this
page wins. Why things are the way they are: [decisions.md](decisions.md).

## Components

```mermaid
flowchart LR
  subgraph EXT["Outside the cluster (real, or a mock in the cluster)"]
    NR["New Relic<br/>events · alert · issue"]
    SN["ServiceNow<br/>Table API"]
    GH[("GitHub repo<br/>main: project · pipelines: pipeline code")]
    LLM["Gemini via LiteLLM"]
    CH["Slack / Discord / console"]
  end
  subgraph K8S["kind cluster incident-copilot"]
    subgraph CLIENTS["pl-freshmart-ns · pl-urbancart-ns"]
      WF["Argo pipelines<br/>sales-forecast · promo-uplift"]
      RA["results-api"]
    end
    S3[("SeaweedFS S3<br/>argo-artifacts · marts<br/>investigations · knowledge-base")]
    subgraph AIOPS["aiops"]
      ES["EventSource /nr-alert"] --> SE["Sensor"]
      PO["poller (fallback)"]
      SE --> TW["aiops-incident-pipeline<br/>6-step triage workflow"]
      PO --> TW
      API["copilot-api<br/>POST /triage · GET /runs · /healthz"] --> TW
      CR["kb-refresh CronWorkflow"]
      RO["read-only MCP servers<br/>argo-workflows · archived-logs · data-quality<br/>incident-history · kubernetes · github (read)"]
      WR["writing MCP servers<br/>servicenow-mcp · github-mcp-writer"]
      INS["MCP Inspector"]
    end
  end
  WF -- "exit handler: failure event" --> NR
  NR -- "issue → INC" --> SN
  NR -- "webhook (tunnel) / NerdGraph poll" --> ES
  NR -.-> PO
  WF -- "logs, outputs" --> S3
  WF --> RA
  TW <--> RO
  TW <--> LLM
  TW --> WR
  WR --> SN
  WR --> GH
  RO <--> S3
  RO <--> GH
  TW --> S3
  TW --> CH
  CR <--> SN
  CR --> S3
  INS --> RO
  INS --> WR
```

**Trust boundaries.** The investigation reads through read-only servers: every tool is marked
`readOnlyHint`, and the GitHub one runs with `--read-only`. Writes go through two different
servers, each limited to the tools it needs. Only the publish step reaches the GitHub writer,
and only the API and the Inspector reach the ServiceNow server. Kubernetes NetworkPolicies
enforce this (ADR-35), and the phase 6 acceptance test checks it from inside the cluster.

## The triage workflow (`aiops-incident-pipeline`, namespace `aiops`)

```mermaid
flowchart LR
  A["parse-inc<br/>incident.json"] --> B["fetch-context<br/>workflow_failure.json"]
  B --> C["rag-retrieve<br/>retrieval.json"]
  C --> D["score-route<br/>route.json"]
  D -- "one_shot" --> E["gemini-rca<br/>rca.json"]
  D -- "novel" --> F["holmes-rca<br/>HolmesGPT → ReAct<br/>rca.json"]
  E --> G["merge-fanout<br/>actions.json"]
  F --> G
```

| Step | Module | What it does |
|---|---|---|
| parse-inc | `pipeline/steps/step0_parse_inc.py` | New Relic payload → `IncidentContext` (workflow, namespace, team); finds the INC, retrying while it is created, and creates one if none appears |
| fetch-context | `step1_fetch_context.py` | evidence: Argo API with S3 archive fallback, failed nodes, log extraction, DuckDB data-quality probes, deploy correlation |
| rag-retrieve | `step2_rag_retrieve.py` | hybrid search (bge-small dense + BM25, RRF) of the knowledge base; the failing code from the `pipelines` branch |
| score-route | `step3_score_route.py` | the router (`pipeline/investigation/router.py`): one-shot for a known pattern, novel otherwise |
| gemini-rca | `step4a_gemini.py` | one structured Gemini call over the evidence pack |
| holmes-rca | `step4b_holmes.py` | HolmesGPT over the read-only MCP servers; LangGraph ReAct when Holmes fails or answers without a tool (its first turn must call a tool) |
| merge-fanout | `step5_merge_fanout.py` | merger guardrails, then publish: archive, ticket, gated draft PR, ServiceNow note, notification |

Each step reads the previous step's JSON artifact from S3 and can be retried on its own. The
`run_id` (the workflow name) appears in every artifact, log line, note, ticket and PR.

**Routing rules,** in order:

1. A recent deploy changed a file in the traceback → novel.
2. An OOM kill whose top match is a resource-limits incident → one-shot.
3. Similarity ≥ `ROUTER_THRESHOLD` and the top match failed at the same step → one-shot.
4. Otherwise → novel.

`make eval` calibrates the threshold.

**Merger guardrails** (`pipeline/investigation/merger.py`):

- Facts (failed step, INC, similar incidents) come from the evidence, not the model.
- Citations must name real evidence ids.
- Code changes must be inside the failing pipeline.
- An unverified novel answer is capped at 0.6 and flagged for a human (ADR-31).

## Publish (merge-fanout)

Archive first (`s3://investigations/<yyyy/mm/dd>/<INC>/<run_id>/`). If archiving fails, the
step fails before anything leaves the cluster. Then each of these runs on its own, and
`actions.json` records what was done so a retry skips it (ADR-34):

- **ticket:** GitHub Issues (Jira optional), found by its `nr-<issue>` label before one is created;
- **draft PR** into `pipelines` from `copilot/<INC>`, only when the gate passes:
  - `code_defect`, confidence ≥ 0.75;
  - a `.py` file in the failing pipeline that parses;
  - fewer lines than the cap;
  - a real change that keeps every top-level name;
- **ServiceNow:** one work note marked `[AI-SUGGESTION]` plus the suggested RCA field;
  resolved incidents are left alone;
- **notification** to Slack, Discord or the console.

## Knowledge refresh (`kb-refresh`, Mondays 06:00 UTC)

```
ServiceNow export (resolved, last N weeks) → servicenow_weekly_report.pdf
pdf_parser    → incidents_raw.parquet   continuation rows merged, junk closures and AI notes dropped
enrichment    → incidents.parquet       evidence from the investigation archive, else archived logs
index_builder → kb/index/{faiss.index, bm25.json, meta.json, manifest.json}
```

Readers (the history MCP server, rag-retrieve) reload when `manifest.json` changes. Only a
person's resolution enters the index: notes the copilot wrote are dropped (ADR-13).

## Evaluation (`eval/`)

The harness lives outside `pipeline/` and is the only code that reads ground truth
(`ground_truth.csv`, `injected.jsonl`, the scenario catalogue). A unit test checks that
nothing in `pipeline/` imports it. Reports land in `reports/eval_<date>.md`, and the README
quotes only those.
