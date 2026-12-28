# incident-copilot

A free, local and **working** agentic incident-resolution platform for failed
[Argo Workflows](https://argoproj.github.io/workflows/) pipelines.

When a pipeline step fails, the failure travels the same path it would in production:
monitoring → ITSM incident → event-driven triage. The `aiops-incident-pipeline` workflow
(**parse INC → fetch context → RAG retrieve → score/route → Gemini | HolmesGPT →
merge/fan-out**, the v3 "dual-path" design) gathers evidence, routes between a fast one-shot
LLM diagnosis (for known patterns) and an agentic investigation (for novel failures),
then writes the result back to the incident, the team's channel and a ticket. It opens a
draft PR only for high-confidence code defects. A weekly job turns human-resolved
incidents into a hybrid retrieval index, which closes the feedback loop.

Everything runs on a laptop (kind, SeaweedFS) against **real free-tier services**: New
Relic, a ServiceNow developer instance, GitHub, Slack and Gemini. Local mocks of New Relic
and ServiceNow remain as offline test doubles. All clients, pipelines, incidents and logs
are **synthetic**.

> The full specification is in [BUILD_SPEC.md](BUILD_SPEC.md). Architecture decisions
> are in [docs/decisions.md](docs/decisions.md).

## Status

| Phase | Scope | Status |
|---|---|---|
| 1. Platform | kind, Argo Workflows, SeaweedFS, sample pipelines, marts, scenario injection, synthetic history, ServiceNow PDF | **done**: 76 unit tests green; `make verify-phase1` 8/8 on kind (2026-11-17) |
| 2. Trigger + ITSM | New Relic (mock/real), ServiceNow (mock/PDI), Argo Events, poller | **done**: 156 unit tests green; `make verify-phase2` 3/3 on kind (2026-12-12): failure → issue + INC → exactly one triage; duplicate/forged webhooks start nothing; poller covers a lost webhook |
| 3. Evidence + MCP | fetch-context step (Argo API + S3 archive fallback, log extraction, DuckDB data quality), argo / logs / data-quality MCP servers + off-the-shelf Kubernetes MCP, MCP Inspector, notebooks, GKE script | **done**: 261 unit tests green; `make verify-phase3` 13/13 on kind (2026-12-13): all 7 scenarios give the right step, failure kind, attempt and data-quality finding; same evidence rebuilt from the S3 archive after the run is deleted; all 4 MCP servers answer through MCP Inspector, Secrets denied. Phase 1 (8/8) and 2 (3/3) re-verified |
| 4. Knowledge base | weekly ServiceNow PDF → parse → enrich (archived logs, same collector) → hybrid index (bge-small/FAISS + BM25, RRF), kb-refresh CronWorkflow, incident-history MCP, batch notebooks | **done**: 317 unit tests green; `make verify-phase4` 4/4 on kind (2026-12-13): index built from the 17-page PDF (120 records, 108 continuation rows merged, 15 junk dropped, 37 enriched from logs); rerun incremental with no rebuild; the history MCP's top hit is the right scenario for all 7 captured failures. Phases 1 (8/8), 2 (3/3) and 3 (13/13) re-verified |
| 5. Investigation | LLM gateway (LiteLLM → Gemini, shared budget guard), rag-retrieve + score-route steps, one-shot diagnosis with the failing code from the `pipelines` branch (GitHub MCP), HolmesGPT over our MCP servers + in-process `pipeline_code` server, LangGraph ReAct fallback, merger guardrails | **done**: 400 unit tests green; `make verify-phase5` 9/9 on kind (2026-12-16) with real Gemini calls: Argo lint passes for both templates; every scenario routed, branch shown in the Argo UI, diagnosis names the right step from the evidence; 6 known patterns one-shot (one diagnosis call each, plus retries when Gemini answered 503), `bad_deploy` correlated to its commit and verified by HolmesGPT with MCP tools. Regressions: phases 2 (3/3) and 4 (4/4) on 2026-12-16; phases 1 (8/8) and 3 (13/13) before the last credential and retry changes. One failure also ran end to end on real New Relic and ServiceNow through the poller (2026-12-16); the webhook tunnel is still to be shown |
| 6. Publish + feedback | merge-fanout step: S3 investigation archive with an idempotency ledger, ticket (GitHub Issues; Jira optional), gated draft PR into `pipelines` through a separate write-only GitHub MCP server, ServiceNow work note + suggested RCA through a ServiceNow MCP server, Slack/Discord/console notifier; feedback loop into kb-refresh; FastAPI service (manual triage, runs, health) | **done**: 461 unit tests green; `make verify-phase6` 8/8 on kind (2026-12-21) with real Gemini and real GitHub: `zero_baseline` and `bad_deploy` each got an issue and a draft PR, `missing_dates` an issue with the PR refused by the gate (`data_issue`); a resubmitted run reused its issue and PR; ITSM note marked `[AI-SUGGESTION]`; the writers are unreachable from other pods (NetworkPolicy, proven from inside the cluster); manual triage and `/runs` through the API; a human resolution reached the index on the next kb-refresh while the copilot's note did not. Earlier runs the same day showed a Gemini outage degrading to archive + ticket + note with no PR |
| 7. Eval + docs | evaluation harness (`eval/`: golden sets, 5-fold offline replay + never-seen patterns, live scoring, router calibration), real-services acceptance test, architecture / runbook / demo / user / interview guides | **done**: 478 unit tests green; `test_phase7_real.py` 7/7 on real New Relic, ServiceNow PDI, Gemini and GitHub (2026-12-28): every failure got a real INC, the right step and category, a GitHub issue and a marked work note; draft PRs only for the two code defects. Router threshold calibrated 0.75 → 0.90 ([report](reports/eval_2026-12-28.md)) |

## Architecture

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
      S3[("SeaweedFS<br/>argo-artifacts · marts<br/>investigations · knowledge-base")]
    end
    subgraph AIOPS["aiops namespace"]
      ES["Argo EventSource<br/>NR webhook"] --> SE["Argo Sensor"]
      SE --> TW["aiops-incident-pipeline<br/>parse → fetch → retrieve → route<br/>→ Gemini | HolmesGPT → fan-out"]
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

Built so far: phases 1–5 (pipelines, trigger, evidence, the MCP layer: argo, logs, data quality, incident history, pipeline code, plus the off-the-shelf Kubernetes and GitHub MCP servers; the weekly knowledge base; and the routed LLM investigation). Fan-out is phase 6; see the status table above. Deploying to GKE instead of kind: [docs/gke-deployment.md](docs/gke-deployment.md).

## Quickstart (phases 1–5)

Prerequisites: Docker Desktop **running** with at least 6–8 GB of memory, `kind`, `kubectl`,
`make`, Python ≥ 3.11, and Git Bash on Windows (see [docs/setup-windows.md](docs/setup-windows.md)).

```bash
cp .env.example .env          # defaults work for phase 1; no keys needed
make venv                     # .venv + dependencies
make test                     # unit tests: no cluster, no network
make data                     # synthetic 2-year incident history + ServiceNow PDF

make cluster-up               # kind + SeaweedFS + Argo Workflows + images + namespaces
make seed                     # healthy marts -> s3://marts
make run PIPELINE=sales-forecast      # Succeeded
make run PIPELINE=promo-uplift        # Succeeded

make inject SCENARIO=schema_drift RUN=1   # break it for real, run it, see where it fails
make reset                                # healthy again
make verify-phase1                        # every scenario, end to end (~20 min)

# phase 2: alert -> ticket -> automatic triage
make itsm-seed                # 120 resolved historical incidents into the mock ITSM
make inject SCENARIO=missing_dates RUN=1  # watch: issue (:9000) -> INC (:9100) -> triage (:2746)
make webhook-off              # simulate "the webhook can't reach the laptop" ...
make poller-on                # ... and let the NerdGraph poller pick the issue up
make webhook-on poller-off
make verify-phase2            # acceptance, end to end (~3 min)

# phase 3: evidence + MCP tools
make inject SCENARIO=oom RUN=1            # the aiops run now has a fetch-context step:
                                          # Argo UI -> aiops -> aiops-pipeline-<id> -> workflow_failure.json
make mcp-ui                               # MCP Inspector on http://localhost:6274: pick a server,
                                          # Connect, Tools -> call get_workflow_summary, extract_errors, ...
python -m pipeline.aiops_pipeline --payload tests/fixtures/sample_inc_payload.json --until fetch-context
# notebooks/*.ipynb in VS Code (kernel: .venv): argo_failure_inspector, log_explorer, run_local (OFFLINE=True needs no cluster)
make verify-phase3                        # every scenario -> right evidence; MCP servers live (~20 min)

# phase 4: knowledge base (resolved incidents -> weekly PDF -> enriched -> hybrid index)
make itsm-seed history-logs               # history into the ITSM mock; its archived logs into S3
make kb-refresh                           # runs the kb-refresh CronWorkflow now (export -> parse ->
                                          # enrich -> build): Argo UI -> Cron Workflows -> kb-refresh
make mcp-ui                               # incident-history -> search_similar_incidents
make kb-local                             # the same refresh offline: data/generated -> data/kb
# batch/*.ipynb: inc_pdf_parser, inc_enrichment, rag_index_builder (OFFLINE=True needs no cluster)
make verify-phase4                        # index from the PDF; incremental rerun; hits for every scenario

# phase 5: investigation (needs GEMINI_API_KEY; GitHub mode also GITHUB_* in .env)
make code-bootstrap YES_PUSH=1            # GitHub mode, once: pipeline code -> `pipelines` branch
make inject SCENARIO=zero_baseline RUN=1  # Argo UI -> aiops-pipeline-<id>: rag-retrieve -> score-route
                                          # -> investigate (gemini-rca runs, holmes-rca Skipped) -> rca.json
make inject SCENARIO=bad_deploy RUN=1 YES_PUSH=1   # a real commit; routed to HolmesGPT (novel)
make holmes-venv && make mcp-forward      # laptop: Holmes in its own venv; MCP servers on localhost
make holmes-toolsets                      # Holmes's own view: 48 built-ins disabled, only our MCP servers on
make investigate PAYLOAD=tests/fixtures/sample_inc_payload.json   # the whole copilot on the laptop
make verify-phase5                        # every scenario -> routed, real LLM diagnosis (~25 min)

# phase 7: evaluation (offline replay + live runs; reads ground truth only here)
make golden                               # data/eval/golden_offline.jsonl + golden_live.jsonl
make eval-dry                             # the whole harness without LLM calls (~2 min)
make eval                                 # real Gemini; writes reports/eval_<date>.md + .json
RUN_CLUSTER_TESTS=1 pytest tests/integration/test_phase7_real.py   # all 7 failures through real
                                          # New Relic, ServiceNow PDI, Gemini and GitHub (~40 min)
```

Guides: [user guide](docs/user-guide.md) · [runbook](docs/runbook.md) ·
[demo script](docs/demo.md) · [architecture as built](docs/architecture.md) ·
[interview guide](docs/interview-guide.md) · [project journal](docs/project-journal.md).

`make cluster-up` generates local mock credentials (webhook secret, mock keys, ITSM
password) into `.env` on first run. Real New Relic and a ServiceNow developer instance are
optional: set `NEW_RELIC_MODE=real` / `SERVICENOW_MODE=pdi`, then see `make tunnel`. The cluster runs in the modes `.env` sets. The phase 2 and 6 acceptance tests need the mocks (they resolve incidents through the mock's admin form), so run them after `NEW_RELIC_MODE=mock SERVICENOW_MODE=mock bash scripts/setup_dev_env.sh`. Then run `bash scripts/setup_dev_env.sh` again to return to real mode, and `make poller-on` while no tunnel is up.

Endpoints:

| What | Where |
|---|---|
| Argo UI / API | https://localhost:2746 (self-signed TLS, `--auth-mode=server`, local only) |
| S3 (SeaweedFS) | http://localhost:8333, identity `copilot` / `copilot-secret` (**local-only, not a secret**) |
| Mock observability (New Relic-compatible API) | http://localhost:9000: issues, ITSM links, webhook delivery status, recent events |
| Mock ITSM (ServiceNow-compatible Table API) | http://localhost:9100: incidents, work notes, resolve form (`MOCK_SERVICENOW_USER` / `MOCK_SERVICENOW_PASSWORD` from `.env`) |
| Argo Events webhook | http://localhost:12000/nr-alert (triggers nothing without the `X-Webhook-Secret` header) |
| MCP Inspector | `make mcp-ui` → http://localhost:6274 (port-forward to 127.0.0.1 only): argo-workflows, archived-logs, data-quality, incident-history, servicenow and kubernetes MCP servers, preloaded (the GitHub writer is fenced to the publish step and is not listed) |
| Knowledge refresh | https://localhost:2746/cron-workflows/aiops/kb-refresh (weekly CronWorkflow; reports and index in `s3://knowledge-base/kb/`) |
| Copilot API | `make api-ui` → http://localhost:8000/docs (Swagger UI): `POST /triage` for manual triage, `GET /runs/{run_id}` for an archived run, `GET /healthz`. Bearer token `API_TOKEN` from `.env` |
| Copilot output | GitHub: issues labelled `incident-copilot`, draft PRs from `copilot/<INC>` branches into `pipelines` (never `main`); mock ITSM work notes marked `[AI-SUGGESTION]`; `s3://investigations/<yyyy/mm/dd>/<INC>/<run_id>/` (evidence, diagnosis, actions, report) |

## Failure scenarios

Failures are **real**: they come from changing data, a deploy, infrastructure or memory.
They are never a flag the pipeline reads, and no workflow parameter, label or log line names
the scenario (unit tests enforce this).

| # | Scenario | How `inject_fault.py` breaks it | Failing step | Category |
|---|---|---|---|---|
| 1 | `missing_dates` | deletes 1–4 recent weeks from `transactions` | sales-forecast / input-sanity | data_issue |
| 2 | `schema_drift` | renames `store_id`→`store_code` in `transactions` | sales-forecast / feature-builder | schema_change |
| 3 | `oom` | multiplies the SKU count in `sku_catalog` (×250) | sales-forecast / train-model | resource_limits |
| 4 | `null_keys` | sets `promo_id` to null on 10–25% of `promotions` | promo-uplift / load-promos | data_issue |
| 5 | `zero_baseline` | adds a new store with `baseline_sales = 0` | promo-uplift / uplift-calc | code_defect |
| 6 | `upstream_timeout` | scales `results-api` to 0 replicas | promo-uplift / publish-results (3 attempts) | dependency_outage |
| 7 | `bad_deploy` | commits a breaking column rename to `pipeline-monorepo` and re-syncs code | sales-forecast / feature-builder | code_defect |

- `make reset` restores healthy marts, scales `results-api` back up and restores the code
  tree of tag `healthy` with a new commit (history is never rewritten).
- Every injection is recorded in `data/runs/injected.jsonl`, which is ground truth for evaluation only.
- `bad_deploy` uses a local git working copy (`data/pipeline-monorepo`) by default. With
  `CODE_REPO_MODE=github` it pushes to your GitHub repo, and only with an explicit `--yes-push`.

## Synthetic history

`make data` runs `scripts/generate_history.py --n 120 --seed 42` and
`scripts/render_servicenow_pdf.py`, producing in `data/generated/`:

- `servicenow_export.csv`: the ServiceNow export columns (`Number, Severity, Active, Short
  Description, Description, Updated, Created, Close code, Comments and Work notes, Steps taken
  to resolve the issue, Root Cause Category`), about 10% junk close codes;
- `ground_truth.csv`: for evaluation only;
- `history_logs/`: archived step logs at the live S3 key layout. Tracebacks point at real
  lines of `sample-pipelines/`, OOM logs end abruptly, and image-pull/quota failures have no log;
- `servicenow_weekly_report.pdf`: landscape A3, header on every page, long records split
  into continuation rows.

## Evaluation results

From [reports/eval_2026-12-28.md](reports/eval_2026-12-28.md) (real Gemini, threshold 0.90).
How it is measured: [ADR-37](docs/decisions.md).

| Metric | Offline replay (5-fold, 37 incidents with logs) | Live, real services (7 injected failures) |
|---|---|---|
| Failed-step accuracy | 100% (37/37) | 100% (7/7) |
| Similar past incident in top 3 (hybrid) | 100% (37/37), MRR 1 | — |
| Category accuracy of the copilot's answer | 100% (37/37) | 100% (7/7) |
| Never-seen failure patterns sent to the agent | 100% (37/37) | — |
| Category accuracy on never-seen patterns | 92% (34/37) | — |
| PR precision (code defect, right file) | — | 100% (2/2) |
| Deploy correlation, precision / recall | — | 100% (1/1) / 100% (1/1) |
| LLM calls per run | — | median 1, p95 3.1 |
| Alert to published (ticket, note, PR) | — | median 145.6 s, p95 193 s |

The same report scores all 83 live failures since 2026-12-14, across earlier code and
prompts: category accuracy 84% (70/83), with OOM labelled `data_issue` 8 times before the
category guide was fixed ([ADR-38](docs/decisions.md)). Calibration: one-shot accuracy is
91% (53/58) at 0.75 but 100% (33/33) at 0.90, so the router threshold moved to 0.90.
The live round ran on the poller, not the webhook tunnel, so `parse-inc` includes up to
a minute of poll interval (median 74.3 s).

## Repository layout

The v3 layout ([BUILD_SPEC.md §2a](BUILD_SPEC.md)):

```
pipeline/            Python package: aiops_pipeline.py, steps/step0_…–step5_…, models/dataclasses.py,
                     clients/ (Argo, S3 logs/objects, data quality, ServiceNow, New Relic), evidence/,
                     knowledge/ (export, PDF report + parser, enrichment, index, retriever, refresh), monitoring/
mcp_servers/         read-only MCP servers: argo_workflows_mcp, log_mcp, data_quality_mcp, historical_inc_mcp (mcp 2.x)
argo/                aiops WorkflowTemplate, kb-refresh CronWorkflow, EventBus, EventSource, Sensor; pipelines/
k8s/                 kind cluster, namespaces, RBAC, storage, secrets template, deployments
docker/              Dockerfile.pipeline (aiops-pipeline), Dockerfile.mocks, Dockerfile.sample-pipelines
notebooks/  batch/   v3 notebooks, generated by scripts/build_notebooks.py and executed in tests
config/              config.yaml (non-secret settings), logging.yaml, pipelines.yaml
scripts/             setup_dev_env.sh, build_push_images.sh, deploy_to_gke.sh, fault injection, seeding,
                     capture_fixtures.py (real failures -> tests/fixtures/argo), setup helpers
sample-pipelines/    the synthetic client pipelines (source of the pipeline-monorepo)
mocks/               offline doubles of New Relic and ServiceNow, plus the results-api dependency
eval/                evaluation harness: golden sets, offline replay, live scoring, report (never imported by pipeline/)
reports/             committed evaluation reports (the only source of README metrics)
tests/               unit/, integration/ (RUN_CLUSTER_TESTS=1), fixtures/ (incl. 7 failures captured from the cluster)
```

## License

MIT. See [LICENSE](LICENSE).
