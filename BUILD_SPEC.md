# incident-copilot: Build Specification (v2, aligned to architecture v3)

> **For Claude Code.** This is the complete specification for `incident-copilot`: a free, local, **working** public version of an agentic incident-resolution platform for failed Argo Workflows pipelines. Read the whole file before writing any code, then follow section 0.

---

## 0. Rules for Claude Code

1. **This file is the source of truth.** The user's "Architecture v3 (Dual-Path LLM Routing)" diagram is reference material. Section 2 lists every **intentional** difference from it, and section 2a the later decision to follow the v3 build guide's names, layout and real services; don't flag those again. For any **other** difference you notice, list it and ask the user before building.
2. **Build phase by phase (section 18).** Finish one phase, run its tests, show the result, and **stop for approval** before starting the next. Never generate all phases in one pass.
3. **Verify at build time.** Library APIs, CLI flags, config formats, model names, container images and free-tier limits change. Before pinning or using any of them, check the current official docs or release page. Versions and names in this file are starting points, not facts.
4. **It must actually work.** No stubs pretending to be features. If something can't be exercised locally (it needs an API key, or a real SaaS account), build it behind an interface, test it against the local mock, and say clearly what remains unverified.
5. **Zero cost.** No service that needs a credit card or has paid-only features in the core path. Optional real-SaaS integrations (New Relic, ServiceNow PDI, Jira, Slack) must use free plans and be switchable to local mocks.
6. **No real company data.** All clients, pipelines, incidents, logs and hostnames are synthetic. Never add the names of a real employer, client, internal hostname, cloud project or bucket.
7. **Secrets only in `.env`** (git-ignored). `.env.example` holds placeholders.
8. **Never publish unmeasured numbers.** Accuracy, latency and threshold figures appear in the README only if the evaluation harness (section 15) produced them, and they link to the report.
9. **If a Phase 1 implementation already exists** in the folder, keep what still fits this spec and adapt the rest. Don't rewrite working, tested code for no reason.
10. **Ask before** any action that's hard to undo or touches the user's accounts: pushing to GitHub, creating repos, creating SaaS resources, or deleting data.

---

## 1. What we're building

When an Argo pipeline step fails:

1. The workflow's exit handler sends a failure event to **New Relic** (free tier, or a local mock).
2. New Relic opens an issue, which raises an incident in **ServiceNow** (mock, or a free developer instance) and sends a **webhook**.
3. **Argo Events** (EventSource → Sensor) receives the webhook and submits the **triage workflow**.
4. The triage workflow runs three steps:
   - **collect:** parse the incident; gather evidence from Argo, Kubernetes, archived logs and data-quality checks; correlate recent code deploys.
   - **investigate:** retrieve similar past incidents. **If similarity ≥ threshold**, make a fast one-shot LLM diagnosis. **Otherwise** run an agentic investigation (**HolmesGPT**, falling back to a LangGraph ReAct agent) that calls our **MCP tool layer**. A response merger normalises both paths into one `Diagnosis`.
   - **publish:** write the investigation archive, post a notification, write back to ServiceNow, create a Jira ticket (or GitHub Issue), and open a **draft PR** only for high-confidence code defects.
5. A **weekly CronWorkflow** exports resolved incidents from ServiceNow as a PDF report, parses and enriches them, and rebuilds the hybrid retrieval index. That closes the feedback loop.

Failures are **real**: they come from corrupted data, a broken deploy, an outage of a dependency service, or a memory limit. Nothing is a `raise` behind a flag.

---

## 2. Intentional differences from the v3 diagram

| v3 diagram | This build | Reason |
|---|---|---|
| GKE | **kind** (local Kubernetes) | free |
| GCS artifact store / GCS Investigation Archive | **SeaweedFS** S3 buckets `argo-artifacts`, `investigations` | free; MinIO community edition is discontinued |
| TextEmbedding-004 (768-dim) | **Local `BAAI/bge-small-en-v1.5`** (384-dim) | free, no quota, stable across eval runs |
| FAISS only | **FAISS + BM25 hybrid**; the router uses the **dense cosine** score | tracebacks contain exact tokens BM25 catches; fused scores aren't on a 0–1 scale, so only cosine can drive a threshold |
| Router threshold fixed at 0.75 | **Configurable, default 0.75, calibrated by the eval harness** | 0.75 was tuned for a different embedding model |
| Gemini 1.5 Pro (high-confidence path) | **Gemini Flash-Lite by default** (free tier); model chosen in `.env` | free-tier Flash is about 20 requests/day; Flash-Lite is about 500/day (verify) |
| HolmesGPT (novel path) | **HolmesGPT CLI** with our MCP servers; **automatic fallback to a LangGraph ReAct agent** using the same tools | keeps the novel path working if Holmes or its config changes |
| Argo Workflows MCP + Kubernetes MCP | **One custom `argo-mcp`** (workflows + pod logs + recent runs) | small, read-only, fully under our control |
| Spark History MCP | **Dropped** | sample pipelines don't use Spark; out of scope (section 20) |
| GitLab + GitLab MCP | **GitHub + official GitHub MCP server** | free; same role: code lookup, deploy correlation, PRs |
| Data Quality MCP over BigQuery | **`data-quality-mcp` over DuckDB** reading Parquet marts in SeaweedFS | free and real: the failures really are in the data |
| ServiceNow (real) | **Mock ServiceNow Table API** (default) or a free ServiceNow developer instance | free; same REST shapes |
| Teams Adaptive Card | **Slack incoming webhook** (Discord or console as alternatives) behind a `Notifier` interface | Teams webhooks need Microsoft 365 |
| Holmes RCA → FAISS rebuild directly | **Feedback via ServiceNow**: AI findings are written back as suggestions; only incidents a human **resolves** enter the next weekly index | stops unverified AI output from poisoning the knowledge base |
| MR + JIRA in the roadmap's Phase 3 | **Built in Phase 6**, behind guardrails | part of the working project |
| Vertex AI Vector Search (roadmap Phase 2) | **Not used** | not free; FAISS is enough at this scale |

## 2a. v3 alignment decisions (user-approved 2026-12-12)

The user supplied the v3 production build guide and asked to follow it wherever that is
free. **This section overrides any conflicting detail elsewhere in this file** (names,
paths, layout). Section 2 still applies, except where a row below changes it.

| Topic | Decision |
|---|---|
| Real vs mock | **Real services wherever they are free**: New Relic free tier, ServiceNow PDI, GitHub, Slack, Gemini free tier. The mocks stay only as offline test doubles (unit/integration tests, no-account dev). GKE, GCS, Vertex AI, Teams and Spark stay replaced (they cost money or need paid accounts). |
| Repo layout | v3 layout: `pipeline/` (package: `aiops_pipeline.py`, `steps/`, `models/dataclasses.py`, `clients/`, `evidence/`, …), `batch/` (notebooks), `mcp_servers/<name>/server.py`, `argo/`, `k8s/`, `docker/`, `notebooks/`, `config/`, `scripts/`, `tests/{unit,integration,fixtures}`. Plus `mocks/` and `sample-pipelines/`. |
| Models | v3 names as **Pydantic** models: `IncidentContext` (`inc_id`, `workflow_run`, `namespace`, `team`, `short_desc`, `nr_alert_id`, `opened_at`, plus `nr_issue_id`, `client`, `pipeline`, `source`, `run_id`), `WorkflowFailure` (replaces `FailureEvidence`; adds `failed_step`, `failed_pod`, `traceback`, `error_lines`, `log_path`, `enriched_at`), `RCAResponse` (replaces `Diagnosis`; `root_cause`, `fix_steps`, `confidence`, `source_path`, `similar_incs`, `raw_llm_output`, `risk`, `data_quality_impact`, …). |
| Pipeline steps | Modules `step0_parse_inc`, `step1_fetch_context`, `step2_rag_retrieve`, `step3_score_route`, `step4a_gemini`, `step4b_holmes`, `step5_merge_fanout`. Each runs as **its own Argo step** of WorkflowTemplate `aiops-incident-pipeline` (not one container), so steps retry independently and the routing branch is visible in the Argo UI. `pipeline/aiops_pipeline.py` chains the same steps in-process for local runs. |
| Trigger names | EventSource `new-relic-webhook` (event `new-relic-alert`, path `/nr-alert`), Sensor `new-relic-sensor`, workflows `aiops-pipeline-<issueId>`, parameter `webhook-payload`. Exactly-once naming and anchored filters stay. |
| Webhook payload | Adds the v3 sample's fields: `incidentId` (INC number when known; `incNumber` still accepted), `conditionName`, `alertPolicyId`. |
| Config | `config/config.yaml` (non-secret tunables; every leaf is a Settings field) and `config/logging.yaml`. Precedence: env > `.env` > `config.yaml` > defaults. Secrets stay only in `.env`. |
| Images/scripts | `docker/Dockerfile.pipeline` (`aiops-pipeline` image), `docker/Dockerfile.mcp-base` (if MCP servers need a separate image), `scripts/setup_dev_env.sh`, `scripts/build_push_images.sh` (kind load, or `--push` to a registry), `scripts/deploy_to_gke.sh` (documented path; not run, GKE costs money). |
| MCP layer | **Kubernetes + Argo Workflows (A6):** off-the-shelf `containers/kubernetes-mcp-server` in read-only mode (pods, logs, events and Workflow objects) **plus** a custom read-only `argo_workflows_mcp` for what no existing server does (failed-node selection, S3 archive fallback). Custom servers keep v3 names: `historical_inc_mcp`, `data_quality_mcp`, `servicenow_mcp`, `log_mcp` (v3 "GCS Log MCP", on S3). Each server is its own Deployment. **MCP Inspector** runs in the cluster as the demo UI for every server. |
| Data quality | DuckDB over the marts by default; an optional BigQuery-sandbox backend (free, no card) behind the same interface when the user provides a GCP project. |
| Notebooks | v3 notebooks as thin, executed-in-tests wrappers over the package: `notebooks/{aiops_dev_setup,argo_failure_inspector,log_explorer,run_local}.ipynb`, `batch/{inc_pdf_parser,inc_enrichment,rag_index_builder}.ipynb` (phase 4). |

v3 phase names map to this file's phases: v3 Phase 0 (batch/FAISS) = phase 4; v3 Phase 1
(online pipeline) = phases 2, 3, 5, 6; v3 Phase 2 (MCP) = phases 3–6; v3 Phase 3 (deploy) =
`scripts/deploy_to_gke.sh` + docs.

---

## 3. Free stack

| Tool | Role | Notes |
|---|---|---|
| Docker Desktop + kind | local Kubernetes | 12–16 GB machine RAM recommended, at least 8 GB given to Docker |
| Argo Workflows (v4.x) | pipelines + triage workflow | official release `install.yaml` |
| Argo Events | webhook EventSource + Sensor | needs an EventBus (JetStream); official install manifests |
| SeaweedFS | S3 object store | pin an image tag once verified |
| DuckDB + Parquet | client data marts | read from S3 with DuckDB's `httpfs` extension |
| New Relic free tier | events → alert → issue → webhook | optional; the mock is the default |
| cloudflared quick tunnel | public URL for the real New Relic webhook | free, no account; only needed with real NR |
| Google AI Studio free key | Gemini Flash-Lite / Flash | rate limits enforced by our own budget guard |
| LiteLLM | provider-agnostic LLM calls | also what HolmesGPT uses internally |
| HolmesGPT (open source) | agentic investigation | CLI, MCP servers over streamable-http |
| sentence-transformers, FAISS, rank-bm25 | retrieval | local |
| LangGraph + langchain-mcp-adapters | agent graph + MCP client | |
| FastMCP (Python) | our custom MCP servers | streamable-http transport |
| Official GitHub MCP server | code, commits, branches, PRs, issues | Docker image `ghcr.io/github/github-mcp-server` (verify) |
| FastAPI | mocks + API | |
| Slack free workspace (incoming webhook) | notifications | optional; console notifier is the default |
| Jira Cloud Free | tickets | optional; GitHub Issues is the fallback |
| GitHub Actions | CI | free for public repos |

**Avoid:** MinIO (community edition discontinued); GitHub Models (retired 2026); Pro-class Gemini models on the free tier (quota 0); sending any real data to free LLM tiers.

---

## 4. Architecture

### 4.1 Components

```mermaid
flowchart LR
  subgraph EXT["External / SaaS (real or mock)"]
    NR["New Relic<br/>events · alert · issue"]
    SN["ServiceNow<br/>Table API"]
    GH[("GitHub<br/>pipeline-monorepo")]
    LLM["Gemini<br/>(via LiteLLM)"]
    SL["Slack webhook"]
    JI["Jira / GitHub Issues"]
  end
  subgraph K8S["kind cluster"]
    subgraph PIPE["client namespaces"]
      WF["Argo pipelines<br/>sales-forecast · promo-uplift"]
      RA["results-api<br/>(dependency)"]
    end
    subgraph STORE["storage"]
      S3[("SeaweedFS<br/>argo-artifacts · marts<br/>investigations · kb")]
    end
    subgraph AIOPS["aiops namespace"]
      ES["Argo EventSource<br/>NR webhook"] --> SE["Argo Sensor"]
      SE --> TW["triage workflow<br/>collect → investigate → publish"]
      CR["CronWorkflow<br/>weekly KB refresh"]
      MCP["MCP tool layer<br/>argo · logstore · incident-history<br/>data-quality · servicenow"]
    end
  end
  WF -- "exit handler event" --> NR
  NR -- "issue → INC" --> SN
  NR -- "webhook" --> ES
  WF -- "archived logs" --> S3
  WF <-- "reads marts" --> S3
  WF --> RA
  TW <--> MCP
  TW <--> GHM["GitHub MCP"] <--> GH
  TW <--> LLM
  TW --> S3
  TW --> SN
  TW --> SL
  TW --> JI
  MCP <--> S3
  MCP <--> SN
  CR <--> SN
  CR --> S3
```

### 4.2 Triage workflow (WorkflowTemplate `triage`, namespace `aiops`)

```
Sensor submits triage(issue_payload)
│
├─ collect      (Steps 0–2 of the original design)
│    parse_alert → IncidentContext
│    collect_evidence → FailureEvidence    (Argo API, S3 archive fallback, pod logs)
│    data_quality_probe                    (only for data-ish failures; DuckDB checks)
│    deploy_correlation                    (GitHub commits touching the pipeline since its last success)
│    output artifact: evidence.json
│
├─ investigate  (LangGraph graph)
│    retrieve_history (hybrid) → SimilarityScore (dense cosine of the top hit)
│    route: score ≥ ROUTER_THRESHOLD ─► one_shot_diagnose   (1 LLM call, structured output)
│           score <  ROUTER_THRESHOLD ─► novel_investigation (HolmesGPT → fallback ReAct, MCP tools)
│    locate_code (GitHub MCP) feeds both paths
│    response_merger → Diagnosis (path tag, similarity, evidence refs, confidence)
│    output artifact: diagnosis.json
│
└─ publish
     archive (S3 investigations/…)   notify (Slack/console)   ServiceNow writeback
     ticket (Jira → GitHub Issues fallback)   draft PR (gate, section 13.3)
     output artifact: actions.json
```

- Each step is **idempotent and retryable on its own**; you can re-run `investigate` without re-collecting. Data passes between steps as JSON artifacts in S3.
- Every run has a `run_id` that appears in all artifacts, logs, notifications and tickets.

### 4.3 Weekly knowledge refresh (CronWorkflow `kb-refresh`, Mondays 06:00)

```
mock ServiceNow (or PDI)  ── export resolved incidents (last N weeks) ──► servicenow_weekly_report.pdf
pdf_parser    → incidents_raw.parquet      (merge continuation rows, drop junk close codes)
enrichment    → incidents.parquet          (attach archived log + error signature; reuse investigation archive)
index_builder → kb/index/{faiss.index, bm25.json, meta.json, manifest.json}  (uploaded to S3 kb/; no pickle, ADR-22)
```
- The incident-history MCP server and the `investigate` step load the index from S3 `kb/` at startup and reload it when `manifest.json` changes.
- **Feedback loop:** `publish` writes AI findings to ServiceNow as *suggested* RCA. When a human resolves the incident, ServiceNow holds the confirmed RCA, the next weekly export picks it up, and the index grows. Unresolved incidents never enter the index.
- Manual trigger: `make kb-refresh` submits the CronWorkflow immediately.

### 4.4 Sequence of one failure

```mermaid
sequenceDiagram
  participant P as Pipeline (Argo)
  participant NR as New Relic / mock
  participant SN as ServiceNow / mock
  participant AE as Argo Events
  participant C as triage: collect
  participant I as triage: investigate
  participant M as MCP tool layer
  participant L as Gemini
  participant O as triage: publish
  P->>NR: exit handler: ArgoWorkflowFailure event
  NR->>SN: create INC (issue integration)
  NR->>AE: webhook (issue ACTIVATED + INC number)
  AE->>C: Sensor submits triage workflow
  C->>M: argo / logstore / data-quality tools
  C->>C: deploy correlation (GitHub MCP)
  C->>I: evidence.json
  I->>M: incident-history search → similarity
  alt similarity ≥ threshold
    I->>L: one-shot structured diagnosis
  else novel incident
    I->>M: HolmesGPT / ReAct loop over MCP tools
    I->>L: normalise into Diagnosis
  end
  I->>O: diagnosis.json
  O->>SN: work note + suggested RCA
  O->>O: archive · notify · ticket · draft PR (gated)
```

---

## 5. Failure scenarios (all real, all injectable)

Pipelines read their inputs from Parquet marts in S3: `s3://marts/<client>/<table>.parquet`. **Scenarios are injected by changing data, deploys or infrastructure, never by a flag the pipeline reads.** So no workflow parameter, label or log line can give the answer away.

| # | Scenario | How `inject_fault.py` breaks it | Failing step | What the agent should find | Category |
|---|---|---|---|---|---|
| 1 | `missing_dates` | deletes 1–4 recent weeks from `transactions` | sales-forecast / input-sanity | AssertionError naming the missing weeks; data-quality MCP confirms the gap | data_issue |
| 2 | `schema_drift` | renames `store_id`→`store_code` in `transactions` | sales-forecast / feature-builder | `KeyError: 'store_id'`; data-quality schema diff | schema_change |
| 3 | `oom` | multiplies the SKU count in `sku_catalog` | sales-forecast / train-model | OOMKilled, **exit 137, no traceback** | resource_limits |
| 4 | `null_keys` | sets `promo_id` to null on some rows in `promotions` | promo-uplift / load-promos | ValueError; data-quality null check | data_issue |
| 5 | `zero_baseline` | adds a new store with `baseline_sales = 0` | promo-uplift / uplift-calc | `ZeroDivisionError`; **latent code defect**: `uplift_pct` has no guard | code_defect |
| 6 | `upstream_timeout` | scales `results-api` to 0 replicas | promo-uplift / publish-results (retried twice) | TimeoutError across 3 attempts; dependency down | dependency_outage |
| 7 | `bad_deploy` | **pushes a breaking commit** to `pipeline-monorepo` (renames a column reference) and re-syncs code | sales-forecast / feature-builder | KeyError + deploy correlation finds the commit; PR = revert/fix | code_defect |

- `make reset` restores healthy marts, scales `results-api` back up, and reverts code to the `healthy` tag.
- `inject_fault.py` records `{scenario, client, pipeline, injected_at}` in `data/runs/injected.jsonl`. That file is ground truth for evaluation only.
- Scenario 7 pushes to the user's GitHub repo, so **ask the user** before running it the first time.

---

## 6. Data contracts (`src/incident_copilot/models.py`, Pydantic v2)

```python
class IncidentContext(BaseModel):
    run_id: str
    source: Literal["newrelic", "newrelic_mock", "manual"]
    source_issue_id: str
    inc_number: str | None  # ServiceNow INC
    title: str
    description: str
    workflow_name: str | None  # "sales-forecast-x7k2p"
    namespace: str | None  # "pl-freshmart-ns"
    client: str | None
    team: str | None
    pipeline: str | None
    created_at: datetime


class FailedNode(BaseModel):
    node_id: str
    step: str
    template: str
    phase: Literal["Failed", "Error"]
    exit_code: int | None
    termination_reason: str | None  # "OOMKilled", "Error", …
    message: str | None
    attempt: int
    started_at: datetime | None
    finished_at: datetime | None
    log_key: str | None


class DataQualityFinding(BaseModel):
    table: str
    check: Literal["freshness", "missing_periods", "row_count", "nulls", "schema_diff"]
    passed: bool
    detail: str


class DeployChange(BaseModel):
    sha: str
    author: str
    committed_at: datetime
    message: str
    files: list[str]  # only files under the failing pipeline's dir


class FailureEvidence(BaseModel):
    source: Literal["argo_api", "s3_archive"]
    workflow_phase: str | None
    final_message: str | None
    failed_nodes: list[FailedNode]
    primary: FailedNode | None
    failure_kind: Literal["python_exception", "oom_killed", "image_pull", "timeout", "unknown"]
    error_signature: str  # normalised, ≤ 4 000 chars
    log_excerpt: str  # ≤ 8 000 chars
    stack_files: list[str]
    data_quality: list[DataQualityFinding]
    recent_deploys: list[DeployChange]


class HistoricalIncident(BaseModel):
    inc_id: str
    created_at: datetime
    pipeline: str | None
    failed_step: str | None
    error_signature: str
    root_cause_category: str
    rca: str
    steps_to_resolve: str
    dense_cosine: float
    fused_score: float


class Diagnosis(BaseModel):
    path: Literal["one_shot", "holmes", "react", "none"]
    similarity: float | None  # dense cosine of the top hit
    root_cause: str
    category: Literal[
        "data_issue",
        "schema_change",
        "resource_limits",
        "code_defect",
        "dependency_outage",
        "access_permissions",
        "platform_infra",
        "unknown",
    ]
    failed_step: str
    evidence_refs: list[str]
    similar_incidents: list[str]
    recommended_fix: str
    code_change: CodeChange | None
    confidence: float = Field(ge=0, le=1)
    needs_human: bool
    llm_calls: int
    tool_calls: list[str]  # MCP tools used (novel path)


class CodeChange(BaseModel):
    path: str
    description: str
    new_content: str


class ActionResult(BaseModel):
    archive_uri: str | None
    notification: str | None
    servicenow_updated: bool
    ticket_url: str | None
    ticket_system: Literal["jira", "github_issues", "none"]
    pr_url: str | None
    skipped: dict[str, str]  # action → reason
```

---

## 7. Folder structure

The **Ph** column is the phase in which each file is built (section 18).

```
incident-copilot/
├── README.md                  1  overview, architecture, quickstart, scenario table, status, eval results (linked)
├── CLAUDE.md                  1  conventions for future Claude Code sessions (section 17)
├── BUILD_SPEC.md              —  this file
├── LICENSE  .gitignore  .gitattributes(eol=lf)  .env.example  pyproject.toml  Makefile   1
├── .github/workflows/ci.yml   1  lint + unit tests + data generation (no cluster, no network)
│
├── docs/
│   ├── decisions.md           1  ADRs (section 19), updated every phase
│   ├── architecture.md        5  section 4 diagrams, kept current
│   ├── diagrams/              1  user's v3 diagram + DFD, as given
│   ├── setup-windows.md       1  section 21
│   ├── runbook.md             6  how to run, inject, reset, debug each component
│   └── demo.md                7  scripted demo + screenshots/GIF
│
├── images/                    1  Dockerfiles, built locally and loaded with `kind load docker-image`
│   ├── pipelines.Dockerfile   1  python:3.11-slim + duckdb + pyarrow (pipeline steps)
│   ├── copilot.Dockerfile     3  incident_copilot package (+ holmesgpt in phase 5)
│   └── mocks.Dockerfile       2  FastAPI mocks
│
├── infra/
│   ├── kind-cluster.yaml      1  ports: 2746 Argo · 8333 S3 · 9000 mock NR · 9100 mock SN · 12000 Argo Events webhook
│   ├── setup.sh               1+ idempotent bring-up; each phase adds its section
│   ├── teardown.sh            1
│   ├── k8s/
│   │   ├── seaweedfs.yaml                 1  storage ns, S3 identity, NodePort
│   │   ├── buckets-job.yaml               1  creates argo-artifacts, marts, investigations, kb
│   │   ├── client-namespace.template.yaml 1  pl-<client>-ns: SA, executor RBAC, S3 creds, artifact repo
│   │   ├── results-api.yaml               1  dependency service for publish-results (scaled to 0 by scenario 6)
│   │   ├── mocks.yaml                     2  monitoring ns: mock-newrelic + mock-servicenow
│   │   ├── aiops-namespace.yaml           2  aiops ns, SA + RBAC (read workflows/pods/logs cluster-wide; submit in aiops)
│   │   ├── mcp-servers.yaml               3+ one Deployment exposing all custom MCP servers on paths
│   │   └── secrets.template.yaml          2  rendered from .env: gemini, github, NR, SN, slack, jira
│   └── argo/
│       ├── workflow-templates/
│       │   ├── sales-forecast.yaml        1  input-sanity → feature-builder → train-model; exit handler
│       │   ├── promo-uplift.yaml          1  load-promos → uplift-calc → publish-results(retry 2); exit handler
│       │   └── triage.yaml                2  collect → investigate → publish (phase 2: echo stubs; filled in 3–6)
│       ├── events/
│       │   ├── eventbus.yaml              2  JetStream EventBus
│       │   ├── eventsource-newrelic.yaml  2  webhook EventSource (port 12000, path /newrelic, shared-secret header)
│       │   └── sensor-triage.yaml         2  dependency → submit triage with payload as parameter
│       └── cron/
│           └── kb-refresh.yaml            4  weekly CronWorkflow
│
├── sample-pipelines/          1  published as GitHub repo `pipeline-monorepo`; the agent reads it
│   ├── common/{__init__,runtime,io}.py      runtime env + StepLogger (WARN noise); io = DuckDB/S3 mart readers
│   ├── sales_forecast/{__init__,input_sanity,feature_builder,train_model}.py
│   └── promo_uplift/{__init__,load_promos,uplift_calc,publish_results}.py
│
├── mocks/
│   ├── newrelic_mock/app.py   2  Event API ingest → issue → SN INC → webhook; minimal NerdGraph
│   ├── servicenow_mock/app.py 2  Table API subset + weekly export endpoint; SQLite storage
│   └── results_api/app.py     1  trivial POST endpoint (the dependency)
│
├── config/
│   ├── pipelines.yaml         3  pipeline → repo dir, step → file, team, mart tables used
│   └── agent.yaml             5  router threshold, top-k, budgets, timeouts, gate thresholds, feature flags
│
├── scripts/
│   ├── seed_marts.py          1  deterministic healthy marts → s3://marts/
│   ├── inject_fault.py        1  section 5; records data/runs/injected.jsonl
│   ├── reset.py               1  restore marts, results-api, code tag `healthy`
│   ├── run_pipeline.sh        1  submit a pipeline workflow for a client
│   ├── sync_code.sh           1  pipeline-monorepo (or local dir) → code ConfigMaps
│   ├── publish_pipeline_repo.sh 3 create/update GitHub repo, tag `healthy` (asks first)
│   ├── generate_history.py    1  synthetic 2-year incident history + ground truth + archived logs
│   ├── seed_servicenow.py     2  load history into mock SN (or a PDI) as resolved incidents
│   ├── upload_history_logs.py 4  history logs → s3://argo-artifacts at matching keys
│   ├── render_servicenow_pdf.py 1  export CSV → ServiceNow-style PDF
│   ├── setup_newrelic.py      2  real NR: alert condition, workflow, webhook destination (idempotent)
│   └── tunnel.sh              2  cloudflared quick tunnel → Argo Events webhook (real NR only)
│
├── src/incident_copilot/
│   ├── settings.py  models.py  logging_setup.py   2
│   ├── clients/               shared by triage steps AND MCP servers (one implementation, two interfaces)
│   │   ├── argo.py            3  workflow fetch, failed-node selection, FINAL_MESSAGE
│   │   ├── k8s.py             3  pod logs (best effort)
│   │   ├── logstore.py        3  LogStore protocol, S3LogStore, LocalLogStore
│   │   ├── dataquality.py     3  DuckDB checks over marts
│   │   ├── servicenow.py      2  Table API client (mock and real share it)
│   │   ├── newrelic.py        2  NerdGraph client (poller fallback, setup)
│   │   └── github.py          5  thin wrapper over GitHub MCP tools (discovered at startup)
│   ├── evidence/
│   │   ├── alert_parser.py    3
│   │   ├── log_extractor.py   3
│   │   ├── deploy_correlation.py 5
│   │   └── collector.py       3  → FailureEvidence (field allow-list)
│   ├── knowledge/
│   │   ├── export.py          4  SN → CSV → PDF (weekly report)
│   │   ├── pdf_parser.py  enrichment.py  normalise.py  index_builder.py  retriever.py  refresh.py   4
│   ├── llm/
│   │   ├── gateway.py         5  LiteLLM wrapper: structured output, retries, daily budget, disk cache
│   │   └── prompts.py         5  versioned prompts (PROMPT_VERSION)
│   ├── investigate/
│   │   ├── scorer.py          5  similarity from dense cosine
│   │   ├── router.py          5  threshold routing + overrides (section 12.2)
│   │   ├── one_shot.py        5
│   │   ├── holmes.py          5  HolmesGPT CLI adapter (config render, run, capture, timeout)
│   │   ├── react_agent.py     5  LangGraph ReAct fallback over the same MCP tools
│   │   ├── merger.py          5  normalise any path → Diagnosis
│   │   └── graph.py           5  LangGraph StateGraph for the investigate step
│   ├── publish/
│   │   ├── archive.py  notifier.py  servicenow_writeback.py  tickets.py  pull_requests.py   6
│   ├── steps/                 entry points run by the triage workflow
│   │   ├── collect.py  3   ├── investigate.py  5   └── publish.py  6
│   ├── mcp_servers/           FastMCP, streamable-http, mounted in one ASGI app
│   │   ├── app.py             3  mounts each server at /argo, /logs, /history, /dq, /servicenow
│   │   ├── argo_server.py     3
│   │   ├── logstore_server.py 3
│   │   ├── dataquality_server.py 3
│   │   ├── history_server.py  4
│   │   └── servicenow_server.py 6
│   ├── monitoring/poller.py   2  fallback trigger when webhooks can't reach the laptop
│   └── api/app.py             6  POST /triage (manual), GET /runs/{id}, GET /healthz
│
├── eval/
│   ├── build_golden_set.py  run_eval.py  metrics.py   7
│
├── tests/
│   ├── conftest.py  fixtures/{argo,nerdgraph,servicenow,logs,marts}/
│   ├── unit/…                 every module has a test file
│   └── integration/…          @pytest.mark.cluster, skipped unless RUN_CLUSTER_TESTS=1
│
├── data/                      git-ignored except .gitkeep: generated/, kb/, runs/
└── reports/                   7  committed evaluation reports
```

---

## 8. Phase 1: platform, pipelines and data

- **kind:** cluster `incident-copilot`; port mappings as in the tree above. Port mappings can only be set at cluster creation.
- **Argo Workflows v4:**
  - Patch the server to `--auth-mode=server` and expose it as NodePort 32746→2746 (self-signed TLS; clients use `ARGO_VERIFY_TLS=false`).
  - **One template per step**, named after the step (pod names are `<workflow>-<template>-<hash>`).
  - `archiveLogs: true` at **workflow-spec level**.
  - `ttlStrategy.secondsAfterCompletion: 259200`: workflows vanish from the API while their logs remain, which reproduces the API-retention gap.
  - `podGC: OnPodSuccess`: failed pods are kept.
  - Exit handler: on failure, writes the global output `FINAL_MESSAGE` from `{{workflow.failures}}`. Phase 2 adds the event push.
- **Artifact key format** (the date is the **submission** date, so retries land under the original folder):
  `argo-wf-artifacts/{{workflow.namespace}}/{{workflow.creationTimestamp.Y}}/{{workflow.creationTimestamp.m}}/{{workflow.creationTimestamp.d}}/{{workflow.name}}/{{pod.name}}` + `/main.log`
- **SeaweedFS:**
  - S3 identity `copilot`/`copilot-secret`, local only and documented as such.
  - Buckets are created by a non-interactive **Job** (no `kubectl run -i`, so it works from Git Bash).
- **Clients:** `freshmart` (team `forecasting`) and `urbancart` (team `promo-analytics`) in namespaces `pl-<client>-ns`. Each has a ServiceAccount, executor RBAC on `workflowtaskresults`, S3 credentials, and an artifact repository ConfigMap annotated as the default.
- **Pipeline image** `pipelines:dev`, built from `images/pipelines.Dockerfile` and loaded into kind. Code is mounted from ConfigMaps by `sync_code.sh`, so changing code needs no rebuild.
- **Marts** (`seed_marts.py`, seeded and deterministic):

  | Table | Columns |
  |---|---|
  | `transactions` | `store_id, week_start, sales, units` (52 weeks × 8 stores) |
  | `sku_catalog` | `sku_id, store_id` |
  | `promotions` | `promo_id, store_id, discount_pct, promo_sales, baseline_sales` |

- **Logs:** format `<ISO ts> <LEVEL> [<step>] <msg>`. Every step emits three repeated `WARN ... deprecated` noise lines.
- **`results-api`:** tiny FastAPI deployment that `publish-results` POSTs to with a 30 s timeout.
- **History generator** (`generate_history.py --n 120 --seed 42 [--now YYYY-MM-DD] [--log-retention-days 240]`):
  - `servicenow_export.csv` with **exactly** these columns: `Number, Severity, Active, Short Description, Description, Updated, Created, Close code, Comments and Work notes, Steps taken to resolve the issue, Root Cause Category`. Short description format: `<workflow> in <namespace> failed for team : <team>`.
  - `ground_truth.csv`: for eval only.
  - `history_logs/` at the S3 key layout. OOM logs end abruptly; image-pull incidents have no log.
  - Categories: the 7 live scenarios plus 3 history-only distractors (`permission_denied`, `quota_exceeded`, `image_pull`). About 10% junk close codes (`Duplicate`, `Auto Closure`, `Incident Raised in Error`).
  - Deterministic for the same seed and `--now`. Neither the export nor the logs ever contain a scenario key (enforced by a test).
- **PDF renderer:** landscape A3, header repeated on every page, rows allowed to split across pages (continuation rows).
- **Git Bash compatibility:**
  - In scripts: detect `MINGW*|MSYS*|CYGWIN*`, then `export MSYS_NO_PATHCONV=1` and compute `ROOT` with `pwd -W`.
  - In the Makefile: branch on `$(OS)==Windows_NT`, using `python` and `.venv/Scripts/python.exe`.

---

## 9. Phase 2: monitoring, ITSM and event-driven trigger

### 9.1 Event push
- An exit-handler step `push-failure-event` runs only on failure.
- It POSTs a JSON array to `NR_EVENT_URL` with header `Api-Key: <license key>`:
  ```json
  [{"eventType":"ArgoWorkflowFailure","workflowName":"…","namespace":"…","team":"…","client":"…","pipeline":"…","finalMessage":"…"}]
  ```
- Real NR endpoint: `https://insights-collector.newrelic.com/v1/accounts/<id>/events` (EU: `insights-collector.eu01.nr-data.net`). **Verify against the current Event API docs.**
- Mock endpoint: `http://mock-newrelic.monitoring.svc:8080/v1/accounts/0/events`.

### 9.2 Mock New Relic (`mocks/newrelic_mock`)
- On each event, it creates an **ACTIVATED issue** titled `{workflowName} in {namespace} failed for team : {team}`.
- It then **creates a ServiceNow INC** through the ServiceNow client (simulating the NR→ServiceNow integration) and stores the INC number on the issue.
- Finally it **POSTs a webhook** to the Argo Events EventSource with header `X-Webhook-Secret`:
  ```json
  {"issueId","title","description","state":"ACTIVATED","createdAt","incNumber","entityNames":[…]}
  ```
- `POST /graphql` supports the two NerdGraph queries the poller uses (issue by id; ACTIVATED issues), returning the same `actor.account.aiIssues` JSON shape.

### 9.3 Mock ServiceNow (`mocks/servicenow_mock`)
- Table API subset for `incident`:
  - `GET /api/now/table/incident?sysparm_query=…`
  - `POST /api/now/table/incident`
  - `PATCH /api/now/table/incident/{sys_id}`
- Fields: `number, short_description, description, state, close_code, close_notes, work_notes, u_root_cause_category, u_steps_to_resolve, u_ai_suggested_rca, sys_created_on, sys_updated_on`.
- `GET /export/weekly?weeks=N` returns resolved incidents as CSV in the section 8 column layout. The weekly job turns this into the PDF.
- `POST /admin/resolve/{number}` lets the demo and tests act as the "human" who confirms an RCA.
- SQLite persistence on a PVC (or emptyDir; document which).
- **Real PDI option:** the same `clients/servicenow.py` works against a free ServiceNow developer instance. Custom `u_*` fields fall back to `work_notes` text if they don't exist. Document that PDIs are reclaimed after inactivity.

### 9.4 Argo Events trigger
- Install Argo Events plus a JetStream EventBus in `aiops`.
- **EventSource** `newrelic`: webhook on port 12000, path `/newrelic`, POST; the shared secret is validated in the Sensor filter.
- **Sensor** `triage`:
  - Filter on `body.state == "ACTIVATED"`.
  - Trigger: submit `triage` with the request body as parameter `issue_payload`.
  - Rate-limit triggers, and dedupe by `issueId` (the Sensor computes the workflow name from `issueId`, so a duplicate submit fails harmlessly).
- **Real NR:** `setup_newrelic.py` creates the NRQL alert condition (`SELECT count(*) FROM ArgoWorkflowFailure FACET workflowName, namespace`), a workflow, and a webhook destination pointing at the `tunnel.sh` URL. If the API or the free plan blocks automation, print exact UI steps instead.
- **Fallback poller** (`monitoring/poller.py`): polls NerdGraph every 60 s, keeps a SQLite ledger for idempotency, and submits `triage` through the Argo API. Used when no tunnel is available.
- **Phase 2 `triage.yaml`:** three steps that log their input and pass JSON artifacts through. This proves the trigger end to end before any AI exists.

---

## 10. Phase 3: evidence collection and the first MCP servers

### 10.1 Clients (shared)
- **Alert parser:**
  - workflow `\b([a-z][a-z0-9-]*?-[a-z0-9]{5})\b`, checked against known pipelines;
  - namespace `\b(pl-[a-z0-9-]+-ns)\b`; client = its middle part;
  - team `\bteam\s*[:=]\s*([a-z][a-z0-9_-]+)`.
  
  It searches the title, description, annotations and entity names. It never invents values.
- **Argo client:**
  - `GET /api/v1/workflows/{ns}/{name}`. On 404, rebuild from the S3 archive (list `argo-wf-artifacts/{ns}/` across ±2 days; filter `/{workflow}/`; order attempts by object creation time).
  - Failed nodes are `type == Pod` with `phase in {Failed, Error}`. **Never require exit code 1.**
  - `primary` is the **last attempt** of the first failing step in step order.
  - `failure_kind`: OOMKilled or exit 137 → `oom_killed`; ImagePull → `image_pull`; TimeoutError → `timeout`; any other traceback → `python_exception`; otherwise `unknown`.
- **Log extractor:** traceback blocks, up to 5 deduplicated WARN lines (timestamps stripped), and up to 10 deduplicated ERROR lines.
  - `error_signature` is the final line of the last traceback plus the frames under `/code/`.
  - For OOM: `"OOMKilled exit 137 in step <step>; log ends: <last line>"`.
- **Data quality (DuckDB + httpfs over `s3://marts`):**
  - checks: `freshness(table, date_col)`, `missing_periods(table, date_col, freq='W')`, `row_count(table)`, `nulls(table, col)`, `schema_diff(table, expected)`;
  - expected schemas come from `config/pipelines.yaml`.
- **Collector:** builds `FailureEvidence` from an **allow-list** of fields only: node ids, steps, templates, phases, exit codes, termination reasons, node messages, timestamps, FINAL_MESSAGE, extracted log text, DQ findings and deploy changes. **Never** workflow arguments, labels or annotations.
- It runs the DQ probe when `failure_kind` is `python_exception` or `oom_killed` (ADR-20) and the failing step reads a mart, directly or through an upstream step's output (per `config/pipelines.yaml`).

### 10.2 MCP servers (FastMCP, streamable-http, read-only)
One ASGI app mounts every server at its own path and runs as one Deployment in `aiops`. Each tool has a clear docstring (the LLM reads it) and returns compact JSON, capped by size.

| Server (path) | Tools |
|---|---|
| `argo` (`/argo/mcp`) | `get_workflow_summary(ns, name)`, `list_failed_nodes(ns, name)`, `get_pod_log(ns, pod, tail=200)`, `list_recent_runs(ns, pipeline, limit=10)` |
| `logs` (`/logs/mcp`) | `find_workflow_logs(ns, workflow, around_date)`, `read_log(key, tail=300)`, `extract_errors(key)` |
| `dq` (`/dq/mcp`) | `freshness`, `missing_periods`, `row_count`, `nulls`, `schema_diff`, `describe_table` |
| `history` (`historical_inc_mcp`, phase 4) | `search_similar_incidents(error_signature, failed_step, pipeline, k)`, `get_incident(inc_id)`, `kb_status()` (ADR-21/22) |
| `servicenow` (`/servicenow/mcp`, phase 6) | `get_incident(number)`, `add_work_note(number, text)`, `set_suggested_rca(number, text)` |

- The `collect` step calls `clients/*` directly (deterministic, no LLM). The MCP servers wrap the **same** functions for the agentic path: one implementation, two interfaces.
- Tests use FastMCP's in-memory client to call every tool.

---

## 11. Phase 4: knowledge base and incident-history MCP

- **Seed:** `seed_servicenow.py` loads the generated history into the ServiceNow mock as resolved incidents. `upload_history_logs.py` puts the history logs into S3 at matching keys.
- **Export:** `knowledge/export.py` → `GET /export/weekly` → CSV → `render_servicenow_pdf` → PDF in S3 `kb/reports/`.
- **PDF parser:** pdfplumber tables on every page. Rows whose `Number` isn't `^INC\d+$` are continuation rows: forward-fill and join them. Drop junk close codes.
- **Enrichment** (incremental):
  - Find workflow and namespace in the short description. If absent, scan logs within ±2 days in that namespace and pick the log with the most error lines.
  - Reuse `investigations/` archive entries when one matches by INC number.
  - Store `log_key`, `failed_step`, `error_signature`, `enrichment_status` (`ok` / `no_logs` / `no_error_found`). Rows with `ok` are never re-processed.
- **Normalise:** the same function for docs and queries. Workflow suffix → `<wf>`; pod hashes and long numbers → `<n>`; ISO dates → `<date>`; `<client>_mart` → `<client>_mart`; lowercase; collapse whitespace.
- **Index:**
  - Document text = `pipeline | failed_step | error_signature | root_cause_category | rca`.
  - Dense: bge-small, normalised vectors → `IndexFlatIP`.
  - Sparse: BM25Okapi.
  - Fusion: RRF (`k=60`) for ranking. **The dense cosine of each hit is kept for the router.**
  - `manifest.json` records the embedding model, row count, build time and source report. The retriever refuses an index built with another embedding model.
- **CronWorkflow `kb-refresh`** (image `copilot:dev`) runs export → parse → enrich → build → upload. The history MCP server reloads when the manifest changes.

---

## 12. Phase 5: investigation (dual path)

### 12.1 LLM gateway (`llm/gateway.py`)
- LiteLLM under the hood. `LLM_MODEL` (default: a Gemini **Flash-Lite** model the user's AI Studio project lists as free) and optional `LLM_MODEL_STRONG` for the one-shot path.
- `generate_structured(prompt, schema)` returns a Pydantic object. It makes one repair retry if JSON validation fails.
- **Budget guard:** a SQLite counter of requests per model per day and per minute. Limits come from `.env` (`LLM_RPM`, `LLM_RPD`).
  - Throttles below the RPM limit.
  - When the daily budget is spent, it raises `BudgetExhausted`. The run then completes with `path="none"`, `needs_human=True`, and a ticket that carries the evidence only. **The pipeline never crashes because of quota.**
- **Disk cache** keyed by `hash(model, prompt, schema)`, used by eval and tests.
- Retries with backoff and jitter on 429 and 5xx.

### 12.2 Scorer and router
- `similarity` = dense cosine of the top retrieved incident. If the KB is empty, `similarity = 0`.
- Route to `one_shot` if `similarity ≥ ROUTER_THRESHOLD` (default 0.75 from `config/agent.yaml`) **and** the top hit's `failed_step` matches the evidence's primary step. Otherwise route to the novel path.
- Overrides:
  - `failure_kind == oom_killed` with a top hit in category `resource_limits` → one_shot;
  - `recent_deploys` non-empty and touching a stack file → novel path, because a deploy-caused failure needs code reading.
- The route decision, its inputs and the reason are stored in `diagnosis.json`.

### 12.3 One-shot path
One structured LLM call with: incident, evidence excerpt, DQ findings, recent deploys, the top-3 similar incidents (with RCA and fix), and the relevant code (from GitHub MCP, with line numbers). Prompt rules: use only the given evidence; cite it in `evidence_refs`; prefer `unknown` to guessing; propose `code_change` only when the root cause is in the shown code; set confidence honestly.

### 12.4 Novel path
- **HolmesGPT (default):**
  - `investigate/holmes.py` renders a Holmes config file with our MCP servers (streamable-http URLs) and the model from `LLM_MODEL` (via LiteLLM, e.g. `gemini/<model>` with `GEMINI_API_KEY`, plus any Gemini-specific env vars the Holmes docs require).
  - It runs `holmes ask "<investigation prompt with evidence summary>"` with a timeout and a tool-step cap.
  - It captures the output, then calls `merger` (one LLM call) to normalise it into `Diagnosis`.
  - **Verify the current Holmes CLI flags, config keys and MCP config format at build time.** The documented formats have changed between versions.
- **ReAct fallback** (`react_agent.py`): LangGraph's prebuilt ReAct agent over the same MCP tools (through `langchain-mcp-adapters`) plus read-only GitHub MCP tools, with `max_tool_calls` from config.
  - Used when Holmes is disabled (`NOVEL_PATH=react`), not installed, times out, or errors.
  - It is also what tests exercise, with a fake LLM.
- **Budget:** the novel path may use at most `NOVEL_MAX_LLM_CALLS` (default 8). If it hits the cap, merge whatever was found with `needs_human=True`.

### 12.5 Code and deploy correlation (GitHub MCP)
- Start the official server through `langchain-mcp-adapters` (stdio via Docker, or its HTTP endpoint if run as a service).
- **Discover tool names at startup** and map them to the helpers `read_file`, `list_commits`, `get_commit`, `create_branch`, `put_file`, `create_pull_request`, `create_issue`. Fail clearly if any is missing.
- `locate_code`: map `/code/<pkg>/<file>.py` stack paths and the failing step (via `config/pipelines.yaml`) to repo paths; read the file at `main`, keeping ±60 lines around the failing line.
- `deploy_correlation`: commits on `main` touching the pipeline dir since the last **successful** run of that pipeline (from `list_recent_runs`), capped at 10.
- PAT: fine-grained, limited to `pipeline-monorepo` (+ the issues repo), with contents, pull requests and issues permissions only.

### 12.6 Merger
Normalises any path's output into `Diagnosis`. It sets `path`, `similarity`, `llm_calls` and `tool_calls`. It clamps confidence: **≤ 0.5 when no code was read**, and **≤ 0.6 when the path was `none` or the budget ran out.** It drops any `code_change` whose path is outside the pipeline's repo dir.

---

## 13. Phase 6: publish, feedback and API

### 13.1 Archive and notify
- Archive: `s3://investigations/<YYYY>/<MM>/<DD>/<inc_or_issue>/<run_id>/{evidence,diagnosis,actions}.json` plus `report.md`.
- `Notifier` protocol with `SlackWebhookNotifier`, `DiscordWebhookNotifier` and `ConsoleNotifier` (the default). The message carries the INC number, pipeline/step, category, confidence, path, a one-line root cause, and links (ticket, PR, archive key).

### 13.2 ServiceNow writeback
Through `clients/servicenow.py`: add a work note with the diagnosis summary and set `u_ai_suggested_rca`. **Never close or resolve the incident.** A human does that, which is what feeds the weekly index (section 4.3).

### 13.3 Tickets and draft PRs
- `TicketSink`: `JiraSink` (REST v3, ADF description, labels `incident-copilot` and `nr-<issueId>`, searched first so it's **idempotent**), then `GitHubIssuesSink` (same idempotency by label), then `none`.
- **Draft PR gate: all of these must hold.**
  - category `code_defect`;
  - `confidence ≥ PR_CONFIDENCE_THRESHOLD` (default 0.75);
  - `code_change` present, inside the pipeline's mapped dir, and under 200 lines;
  - `ast.parse` passes on the new content.
- Branch `copilot/<inc_or_issue>`, PR **always a draft**, title prefixed `[copilot]`, body with the diagnosis and `run_id`. Never push to `main`, never merge.
- For `bad_deploy`, the expected fix is a revert or patch of the offending commit's change, and the PR body links that commit.

### 13.4 API (`api/app.py`)
- `POST /triage {namespace, workflow}` submits the `triage` workflow manually.
- `GET /runs/{run_id}` returns the archived JSON.
- `GET /healthz` checks Argo, S3, KB manifest, MCP servers, and whether the LLM key is set.

---

## 14. Configuration (`.env.example`)

```
# LLM (Google AI Studio free key; model names: check AI Studio for current free models)
GEMINI_API_KEY=
LLM_MODEL=gemini/            # a Flash-Lite model (higher free quota)
LLM_MODEL_STRONG=            # optional, e.g. a Flash model, used only by the one-shot path
LLM_RPM=10
LLM_RPD=400                  # keep below your project's real free limit
NOVEL_PATH=holmes            # holmes | react
NOVEL_MAX_LLM_CALLS=8
# Monitoring / trigger
NEW_RELIC_MODE=mock          # mock | real
NEW_RELIC_ACCOUNT_ID=
NEW_RELIC_USER_KEY=
NEW_RELIC_LICENSE_KEY=
NEW_RELIC_REGION=US
WEBHOOK_SHARED_SECRET=change-me
# ServiceNow
SERVICENOW_MODE=mock         # mock | pdi
SERVICENOW_INSTANCE_URL=
SERVICENOW_USER=
SERVICENOW_PASSWORD=
# Argo / storage
ARGO_BASE_URL=https://localhost:2746
ARGO_VERIFY_TLS=false
S3_ENDPOINT=http://localhost:8333
S3_ACCESS_KEY=copilot
S3_SECRET_KEY=copilot-secret
# Knowledge base
EMBEDDING_MODEL=BAAI/bge-small-en-v1.5
ROUTER_THRESHOLD=0.75
# GitHub
GITHUB_PERSONAL_ACCESS_TOKEN=
GITHUB_OWNER=
GITHUB_PIPELINE_REPO=pipeline-monorepo
GITHUB_TOOLSETS=repos,issues,pull_requests
# Notifications / tickets (optional)
NOTIFIER=console             # console | slack | discord
SLACK_WEBHOOK_URL=
DISCORD_WEBHOOK_URL=
JIRA_BASE_URL=
JIRA_EMAIL=
JIRA_API_TOKEN=
JIRA_PROJECT_KEY=OPS
PR_CONFIDENCE_THRESHOLD=0.75
```

`settings.py` validates these per command and names every missing variable that the command needs. `infra/setup.sh` renders the secrets from `.env` into the cluster.

---

## 15. Phase 7: evaluation

- **Golden set:**
  - **offline:** a stratified 20% of the history, held out of the index during eval;
  - **live:** every run recorded in `data/runs/injected.jsonl`, joined with its triage output.
- **Offline replay mode** (no cluster): evidence comes from `LocalLogStore` + ground truth. Then retrieval → router → paths (real LLM with the cache, or a fake).
- **Metrics:**
  - alert-parse accuracy;
  - failed-step accuracy;
  - **hit@3** for `hybrid`, `dense` and `bm25`;
  - **router calibration:** a sweep of thresholds 0.5–0.9 showing one-shot rate vs one-shot category accuracy, and the recommended threshold;
  - category accuracy and confusion matrix, per path;
  - deploy-correlation precision (scenario 7);
  - PR precision;
  - LLM calls per run; median and p95 latency per triage step.
- **Output:** `reports/eval_<date>.md` + `.json`. Update `ROUTER_THRESHOLD` only from this report. The README quotes only report numbers, with a link.
- **Free-tier friendly:** `--limit N`, pacing, cache, and a dry-run cost estimate (number of LLM calls) printed before running.

---

## 16. Testing strategy
- **Unit tests** for every module, using recorded fixtures (Argo JSON for each scenario including retries and OOM; NerdGraph and ServiceNow responses; logs; small Parquet marts). No network in CI (`respx` or fakes).
- **Leak test:** serialise `FailureEvidence` and the investigate prompt for every scenario, and assert that no scenario key and no `injected.jsonl` content appears.
- **MCP servers:** called through FastMCP's in-memory client.
- **Graph:** a fake LLM, a fake Holmes runner and a fake GitHub MCP drive both paths, the budget-exhausted path and Holmes→ReAct fallback.
- **Integration** (`RUN_CLUSTER_TESTS=1`): inject each scenario, wait for the triage workflow, and assert that `diagnosis.json` exists with the expected `failed_step`. The accuracy of the category is measured by eval, not asserted.

---

## 17. Coding conventions (copy into `CLAUDE.md`)
- Python ≥ 3.10, type hints everywhere, Pydantic v2 models between modules, no raw dicts across boundaries.
- `ruff` for lint and format; `pytest` for tests.
- Every external system sits behind a protocol with a fake: `LogStore`, `TicketSink`, `Notifier`, `LLMGateway`, `HolmesRunner`, ServiceNow client, GitHub tools.
- One job per module; no business logic in steps, API or CLI files.
- Structured JSON logs with `run_id`; no `print` outside scripts.
- Each phase updates the README status table and `docs/decisions.md`.
- Conventional Commits.

---

## 18. Phases and acceptance criteria

| Phase | Build | Done when |
|---|---|---|
| **1. Platform** | section 8 + scenario injection (section 5) | `make test` green; `make cluster-up` works; `make seed`; every scenario's `inject` → `run_pipeline` produces a Failed workflow at the expected step with `main.log` in S3; `make reset` makes all pipelines succeed again |
| **2. Trigger + ITSM** | section 9 | a broken pipeline creates a mock NR issue **and** a ServiceNow INC, and Argo Events submits exactly one `triage` workflow (stub steps) within 1 min; real-NR setup script is idempotent (if the user provides keys); poller fallback works |
| **3. Evidence + MCP** | section 10 | `collect` produces correct `primary`, `failure_kind`, `error_signature` and DQ findings for all 7 scenarios, including after the workflow has expired from the API; every MCP tool is tested; leak test passes |
| **4. Knowledge base** | section 11 | `make kb-refresh` builds the index from the ServiceNow export PDF; the rerun is incremental; the history MCP returns hits for every scenario |
| **5. Investigation** | section 12 | both paths produce valid `Diagnosis` for every scenario (fake LLM in tests, real LLM in one manual run); routing reasons recorded; Holmes→ReAct fallback works; budget exhaustion degrades gracefully; deploy correlation finds the scenario 7 commit |
| **6. Publish + feedback** | section 13 | archive, notification, ServiceNow work note, idempotent ticket all work; a draft PR is created only for `zero_baseline`/`bad_deploy` at sufficient confidence; resolving an INC via `/admin/resolve` → next `kb-refresh` indexes it |
| **7. Eval + docs** | section 15, `docs/demo.md`, README | `make eval` writes a report with hybrid/dense/BM25 hit@3 and router calibration; README quotes only report numbers; the demo runs end to end |

---

## 19. ADRs to record in `docs/decisions.md`
1. kind instead of managed Kubernetes.
2. SeaweedFS instead of MinIO.
3. Logs keyed by submission date; retry-aware lookup by workflow name and creation time.
4. One Argo template per step.
5. Real, injectable failures (data, deploy, infra, memory) instead of code flags; no-leak tests.
6. Failure detection doesn't assume exit code 1.
7. Argo Events webhook trigger, with a NerdGraph poller fallback; idempotency by issue id.
8. A three-step triage workflow (collect / investigate / publish) for independent retries.
9. Hybrid retrieval for ranking, dense cosine for routing; threshold calibrated by eval.
10. Dual-path investigation: one-shot for known patterns; HolmesGPT with ReAct fallback for novel ones.
11. A custom read-only MCP layer sharing code with the deterministic collector.
12. LLM budget guard and cache for the free tier; graceful degradation.
13. AI RCAs are written back as suggestions; only human-resolved incidents enter the knowledge base.
14. Draft-PR guardrails.
15. Evidence allow-list.

---

## 20. Out of scope
- Spark History Server / Spark MCP (no Spark workloads in the sample pipelines).
- Paid services, cloud accounts with billing, GPUs, Vertex AI Vector Search.
- Auto-merge, or any write to a default branch.
- Resolving or closing ServiceNow incidents automatically.
- A web UI beyond the FastAPI docs (optional after Phase 7).

---

## 21. Windows setup notes (`docs/setup-windows.md`)
- Docker Desktop must be **running** ("Engine running") before any `make cluster-*` command.
- Supported shells: **Git Bash** (primary) or WSL2 Ubuntu. Never the `docker-desktop` WSL distro.
- Install the tools from PowerShell: `winget install Kubernetes.kind Kubernetes.kubectl ezwinports.make`, then reopen Git Bash.
- `python` ≥ 3.10.
- `.gitattributes` forces LF line endings.
- MSYS path conversion is the first suspect for odd script failures.
- RAM: with everything up (Argo, Argo Events, SeaweedFS, mocks, MCP pod, one pipeline), budget about 6–8 GB for Docker. `make cluster-up` prints a warning if Docker has less.
