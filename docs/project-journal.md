# Project journal

A running record, phase by phase: what was built, the problems that mattered (design and
integration problems, not routine bugs) and how they were solved. It is the raw material
for the final user guide and interview-prep guide. Numbers here are measured, never
estimated; where a number comes from a test run, the run is named.

---

## Phase 1: platform, pipelines and real failures

**Built.** A one-command local platform (`make cluster-up`): a kind cluster, SeaweedFS as
S3, Argo Workflows v4.1.6, two client namespaces, two pipelines
(`sales-forecast`, `promo-uplift`) built as one Argo template per step, and a dependency
service (`results-api`). Seven failure scenarios are injected the way they happen in
production: by changing data, deploying code, starving memory or removing a dependency.
A synthetic two-year incident history (120 incidents, archived logs, a ServiceNow-style
PDF export) seeds the knowledge base that comes later.

**Acceptance.** 76 unit tests; `make verify-phase1` 8/8 on the live cluster (every
scenario fails at its expected step with its `main.log` archived in S3, and `make reset`
heals everything).

**Problems worth telling.**

1. **Making failures honest.** A demo that injects failures with a flag teaches the AI to
   read the flag. Every scenario mutates the world instead (a Parquet mart loses weeks, a
   column is renamed, a commit renames a field, a Deployment scales to zero, a catalogue
   grows until the step is OOM-killed). Leak tests scan pipeline code, workflow
   definitions, logs and the ITSM export for scenario names. The leak test caught a real
   leak: a code comment mentioned the failure mode by name.
2. **OOM has no traceback.** An OOM-killed step exits 137 with no Python error and a log
   that just stops. The design assumes nothing about exit code 1; failure detection works
   from node phase and termination reason (ADR-6).
3. **Argo v4 double-encodes `{{workflow.failures}}`.** The exit handler that builds
   `FINAL_MESSAGE` crashed only in the cluster: the value arrived as a JSON string inside
   a JSON string. It now decodes until it gets a list, and a unit test covers both
   encodings. Lesson: verify contracts against the running system, not the docs.
4. **Log retention vs API retention.** Workflows leave the Argo API after 3 days
   (`ttlStrategy`) but logs stay in S3, keyed by the *submission* date, so retries land in
   the same folder. This reproduces a real gap (API forgets, logs remain) that the
   collector must handle in phase 3.
5. **Windows + Git Bash.** MSYS path conversion silently rewrote container paths, and a
   `.env` loader returned non-zero under `set -e`, killing a script with no message. Fixed
   once in a shared `_common.sh` that every script sources.

---

## Phase 2: monitoring, ITSM and the event-driven trigger

**Built.** The path from "a pipeline broke" to "an investigation started", with no human
in between:

```
pipeline exit handler ──Event API──▶ mock observability ──outbox──▶ mock ITSM (INC)
  (ArgoWorkflowFailure)              (issue ACTIVATED)    └──webhook──▶ Argo Events
                                                                         EventSource
                                                                            │ JetStream
                                                    triage Workflow ◀── Sensor (filters,
                                          collect → investigate → publish   rate limit)
                                                    ▲
                     NerdGraph poller (fallback) ───┘   same name triage-<issueId>
```

- **Mock observability** (New Relic-compatible Event API + NerdGraph subset) and **mock
  ITSM** (ServiceNow-compatible Table API, weekly export, resolve form), each with a web
  UI, `/metrics`, fault injection and SQLite on a PersistentVolumeClaim.
- **Argo Events** v1.9.11: JetStream EventBus, webhook EventSource, Sensor that checks
  state + shared secret + id format, rate-limits and names the run after the issue.
- **Fallback poller** (Deployment scaled to 0, SQLite ledger on a PVC) for when the webhook
  can't reach the cluster.
- **Triage skeleton**: three retryable steps passing typed JSON artifacts through S3.
- **Real-mode tooling**: idempotent `setup_newrelic.py`, `tunnel.sh` (cloudflared), and the
  same ServiceNow client working against a developer instance.
- Secrets rendered from `.env` into every namespace; mock credentials generated once.

**Acceptance.** 156 unit tests (mocks, clients with recorded responses, poller, steps,
manifests, renderer, the exit-handler script against a live HTTP server, a byte-exact
round trip of the whole incident history through the mock ITSM). `make verify-phase2`
3/3 on kind, 2026-12-12: a real broken pipeline produced an issue, an INC and **exactly
one** triage run that succeeded; a redelivered, a forged (no secret) and a DEACTIVATED
webhook started nothing; with the webhook switched off, the poller triggered the run.
Measured: webhook path, issue → triage Workflow **under 1 s**; poller path **19–23 s**;
stub triage run ~30 s (three pods).

**Problems worth telling.**

1. **Exactly-once without a lock.** Two independent triggers (webhook, poller) and
   at-least-once delivery everywhere. Instead of a shared dedupe store, both triggers
   derive the same Kubernetes object name from the issue id, and the API server's
   uniqueness guarantee does the rest. A unit test keeps the Sensor's Go template and the
   Python function in step.
2. **Sensor filters are unanchored regexes.** Reading the Argo Events source showed that
   string filters are compiled as regular expressions and matched anywhere, so a filter
   for `ACTIVATED` also accepts `DEACTIVATED`, and a secret filter accepts any string that
   contains the secret. All filters are anchored; the cluster test sends a DEACTIVATED and a
   forged webhook to prove nothing fires.
3. **Single-node JetStream vs default stream replication.** One NATS replica (laptop
   footprint) runs non-clustered, but the controller's default stream config asks for 3
   replicas, so the EventSource and Sensor crash-looped. The override field is immutable,
   and the controller won't delete a bus that is in use (it only re-checks on its next
   reconcile). `setup.sh` now recreates it in the right order.
4. **Non-root pods and Argo artifacts.** The first live triage failed with
   `Permission denied` reading its input artifact: Argo's init container wrote it under a
   different uid. One pod-level `securityContext` fixed it and is now asserted in tests.
5. **Never block triage on the ticketing system.** The observability mock uses an outbox:
   ingest only writes rows; a worker creates the INC (idempotent by correlation id) and
   delivers the webhook with backoff. If the ITSM stays down, the webhook still goes out
   with `incNumber: null`. Fault injection (`/admin/faults`) proves the retries in tests.
6. **Mock fidelity.** The mocks implement only documented behaviour (Event API limits,
   NerdGraph list-valued titles, Table API ignoring unknown fields, developer instances
   without `u_*` columns), and the client handles each case, so swapping in the real
   services changes configuration, not code.

**Interview angles.** Why webhook + poller (latency vs reachability)? How is exactly-once
achieved (deterministic names + API-server uniqueness; ledger is an optimisation)? What
happens when each component is down (EventBus buffers; outbox retries; poller covers a
lost webhook; triage retries per step)? Security (shared secret, anchored filters,
create-only RBAC for the Sensor, read-only cluster role, non-root read-only pods,
secrets only in `.env`)? What would change in production (3-replica JetStream, EventSource
`authSecret` behind a gateway, NetworkPolicies, real New Relic → ServiceNow integration)?

---

## v3 alignment (between phases 2 and 3)

The user supplied a "v3 production" design. It was adopted where it improves the project
(layout, names, typed models, `config/config.yaml`, separate Argo steps, notebooks, MCP
servers, GKE path), while keeping what makes this project free and reproducible (kind, S3,
the free LLM tier). Every decision is listed in BUILD_SPEC §2a and ADR-18. The restructure
was verified before moving on: 163 unit tests and `make verify-phase2` 3/3 on kind.

## Phase 3: evidence and the MCP tool layer

**Built.**

```
incident.json ──▶ fetch-context ──▶ workflow_failure.json
                   │  Argo API (workflow, nodes, FINAL_MESSAGE)
                   │    └─ 404 / outage ─▶ S3 log archive (rebuild nodes from keys + FINAL_MESSAGE)
                   │  failing pod's main.log (S3, else live pod log)
                   │  log extractor: traceback, ERROR/WARN, our files, normalised signature
                   │  data quality (DuckDB over s3://marts): schema, volume, nulls,
                   │    value contracts, freshness, missing periods
MCP servers (same code): argo-workflows · archived-logs · data-quality  + kubernetes (off the shelf)
MCP Inspector (web UI) ──▶ all four, in-cluster
```

- `parse-inc` now resolves the ServiceNow INC (payload → correlation id with retries →
  create), and never fails the run if ServiceNow is down.
- `fetch-context` is a new Argo step; `pipeline/aiops_pipeline.py` chains the steps
  in-process for local runs.
- Three custom read-only MCP servers (mcp 2.3 `MCPServer`, Streamable HTTP, stateless,
  DNS-rebinding protection, `/healthz`), the off-the-shelf Kubernetes MCP server (read-only,
  Secrets denied, RBAC without Secrets), and MCP Inspector preloaded with all four.
- Four v3 notebooks, generated from a script and executed in tests (offline, against
  captured failures).
- `scripts/capture_fixtures.py`: runs every scenario on the cluster and saves the real
  Workflow object, the archived logs (with S3 timestamps) and the marts as test fixtures.
- GKE: `scripts/deploy_to_gke.sh` (dry run by default) reuses the local setup sections;
  `docs/gke-deployment.md`.

**Acceptance.** 261 unit tests (collector on 7 captured failures via both paths, leak guard, extractor/node rules/alert parser/INC resolution, DuckDB checks incl. SQL-injection refusal, S3 log store on moto, the MCP servers in-memory and over HTTP, all notebooks executed). `make verify-phase3` 13/13 on kind, 2026-12-13, 13 min 17 s: every scenario end to end with the right step, failure kind, attempt and DQ finding and the INC from ServiceNow; the same evidence rebuilt from the laptop after the run was deleted from Argo; every MCP server through MCP Inspector's CLI, with Secrets denied. Regressions on the same day: phase 1 8/8 (9 min 58 s), phase 2 3/3 (3 min).

**Problems worth telling.**

1. **Tests against reality, not my idea of it.** Instead of hand-written Argo JSON, every
   scenario was run on the cluster and its real Workflow, archived logs and marts captured.
   That surfaced facts no mock would have: retries appear as `step(N)` display names;
   `exitCode` is a string; the OOM message is `main: OOMKilled (exit code 137)` with a
   container prefix; FINAL_MESSAGE contains structural entries ("No more retries left",
   "child '…' failed") that must be skipped.
2. **The workflow outlives its API object.** Argo drops workflows after their TTL, but
   incidents are investigated later. The collector rebuilds failed nodes from the S3
   archive alone: the step from the pod name, the attempt from creation order, exit codes
   from the exit handler's FINAL_MESSAGE log. A test asserts both paths give identical
   evidence for all seven scenarios.
3. **git checkouts destroy timestamps.** Attempt order in the archive comes from S3's
   LastModified; fixture files lose it on checkout. The capture stores the real timestamps
   in `_index.json` and the local log store prefers them.
4. **Evidence must point at the cause.** Running the probe on real captures showed two
   blind spots in the spec: an OOM caused by data volume got no DQ probe, and a zero
   baseline crash happened in a step reading the mart *indirectly*. Fixed generically
   (ADR-20): lineage through upstream outputs, value contracts, probe on OOM. Now each
   scenario has exactly one failing check, or a clean bill of health that points away
   from data.
5. **A leak test that cried wolf.** The first scenario-leak check flagged "oom" inside
   "OOMKilled", which is legitimate evidence. It now matches scenario keys as tokens.
6. **Dependency drift.** Installing `mcp` pulled in Starlette 1.x, whose TestClient moved
   to `httpx2`, breaking tests that passed its transport to `httpx` clients. Production
   code was unaffected; a small bridge transport in `tests/asgi_bridge.py` fixed it.
7. **Windows reboot vs kind.** After a restart, Hyper-V reserved the dynamic-port block
   holding kind's random API port: kubectl failed while every other port worked. Fixed
   without losing the cluster (a socat relay on the kind network, `make fix-apiserver`)
   and prevented for new clusters (`apiServerPort: 16443`).
8. **Least privilege for tools an LLM drives.** Identifiers are validated before use
   (pipeline namespaces only, catalogued tables/columns, archive keys that parse as step
   logs), so a prompt-injected tool call can't read other namespaces, other buckets or
   inject SQL. The Kubernetes MCP server runs read-only with Secrets denied, and its RBAC
   has no Secrets, so the guarantee doesn't depend on one layer.

9. **Evidence is a snapshot in time.** The first full cluster run rebuilt an OOM incident
   from the archive after later scenarios had reset the marts: every field matched except
   the volume check, which now passed. Correct behaviour, wrong test: data-quality results
   describe the data *when collected*. That is why `fetch-context` runs seconds after the
   alert and the result is persisted as an artifact, instead of being re-derived at
   investigation time. The test now restores the incident's data before rebuilding.

**Interview angles.** Why share code between the deterministic collector and the MCP
tools? How do you investigate a failure after the orchestrator forgot it? How do you keep
an LLM's tools safe (read-only annotations, validation, RBAC, DNS-rebinding protection,
no K8s token in custom pods)? Why capture fixtures from a real cluster? What makes a good
error signature (normalisation so recurrences match)?

---

## Phase 4: knowledge base and the incident-history MCP

**Built.**

```
ServiceNow (mock /export/weekly | PDI Table API + sys_journal_field), resolved incidents only
  └─ export ─▶ kb/reports/servicenow_weekly_report_<date>.pdf        (reportlab, A3, wrapped rows)
      └─ parse ─▶ kb/data/incidents_raw.parquet                    (pdfplumber, continuation rows merged, junk dropped)
          └─ enrich ─▶ kb/data/incidents.parquet                   (phase 3 collector over the S3 log archive;
          │                                                           investigations reused; ok rows never redone)
              └─ build ─▶ kb/index/{faiss.index, bm25.json, meta.json, manifest.json (last)}
                                │   bge-small (fastembed/ONNX) → FAISS IndexFlatIP · BM25 · RRF k=60
                                ▼
historical-inc-mcp (reloads on manifest change) ─▶ MCP Inspector · later: investigate/router
```

- `pipeline/knowledge/`: `columns` (one export layout for generator, mock, renderer and
  parser), `export`, `report_pdf` (moved from scripts), `pdf_parser`, `normalise`,
  `enrichment`, `embedder` (protocol + hashing fake), `index_builder`, `retriever`
  (+ `ReloadingRetriever`), `refresh` (four re-runnable stages + CLI).
- `kb-refresh` CronWorkflow (Mondays 06:00 UTC, `concurrencyPolicy: Forbid`), one Argo
  step per stage; `make kb-refresh` submits it now through the Argo API
  (`submit --from cronwf`), `make kb-local` runs it offline.
- `historical_inc_mcp` (`search_similar_incidents`, `get_incident`, `kb_status`), deployed
  with the model baked into the image, added to MCP Inspector.
- `scripts/upload_history_logs.py`; three `batch/` notebooks generated and executed in tests.

**Acceptance.** 317 unit tests (the parser against the source CSV, the exporters against
the mock and a faked PDI, enrichment against the ground truth, index round trip, model
and mixed-build guards, RRF, incremental refresh, reload, the MCP server in memory, all
nine notebooks executed). `make verify-phase4` 4/4 on kind, 2026-12-13, 1 min 47 s:
- the backfill refresh parsed the 17-page PDF into 120 records (108 continuation rows
  merged, 15 junk closures dropped, 0 orphans) and enriched 37 incidents from archived
  logs (the 68 others predate log retention);
- a rerun is incremental: 37 `ok` rows reused, 0 new, index not rewritten (same build id);
- through MCP Inspector, the top hit for every scenario captured from the live cluster
  is a resolved incident of the same scenario with the same failed step. Dense cosine of
  the top hit: 0.864 (oom) to 0.978 (upstream_timeout). These are observations of this
  synthetic history, not published metrics; phase 7 measures retrieval properly.
- regressions on the same day after this phase's changes: phase 1 8/8 (9 min 58 s),
  phase 2 3/3 (3 min 1 s), phase 3 13/13 (13 min 22 s).

**Problems worth telling.**

1. **Two signature codes would never match.** A knowledge base is only useful if a
   historical incident and a live failure describe the same defect with the same text.
   Instead of writing a second extractor for old logs, enrichment runs the phase 3
   collector itself, with a null Argo client that forces the S3-archive path. A unit test
   asserts that a live `zero_baseline` signature is byte-identical to the history's.
2. **Some failures leave no log.** Image-pull and quota failures never start a pod, so
   the archive held only the exit handler's FINAL_MESSAGE, and the rebuild found "no
   failed step". The archive rebuild now keeps a step that FINAL_MESSAGE reports without
   a log, which is exactly what the Argo API shows. This fixed history enrichment and live
   triage after the TTL in one change.
3. **Argo run names without digits.** The phase 3 normaliser recognised run suffixes
   only when they contained a digit (to spare names like `train-model`). Argo's alphabet
   allows `pxxgx`, so recurrences on such runs would not have matched. The knowledge
   normaliser anchors run names on the catalogue's pipeline names.
4. **Attempt order versus one-second timestamps.** Retries are ordered by S3
   LastModified, but bulk uploads land within the same second. The generator now records
   when each log was written (`_index.json`), and the uploader replays that order with
   retries spaced over a second apart. After that, every primary log key matched the
   ground truth.
5. **Don't unpickle a bucket.** The spec's `bm25.pkl` would execute whatever sits in
   object storage. BM25 is stored as token lists and rebuilt at load. The manifest is
   written last, every file carries the build id, and a reader that sees a half-written
   or mixed index keeps serving the old one (ADR-22).
6. **An unchanged index should not move.** Weekly runs usually add nothing, and a
   rebuild would change the build id and make every reader reload. A content hash
   (model + documents) skips the upload.
7. **A test that assumed the first run.** On a rerun the weekly export covers two weeks;
   with nothing resolved in that window the PDF is legitimately empty. The acceptance
   test now verifies the backfill run's report in `kb/runs/` (what built the index) and
   the rerun's incrementality separately.
8. **A config bug found by reading test output.** `KEY=   # comment` parsed as the comment
   text, in both the package and the scripts. It was harmless so far (the value is phase
   5's optional strong model), but it would have broken phase 5. Fixed in both parsers,
   and a test asserts they agree.

**Interview angles.** Why hybrid retrieval, and why fuse ranks rather than scores? Why is
the router's similarity the dense cosine and not the fused score? How do you make
historical and live evidence comparable (one code path)? How do you hot-swap an index
safely (manifest last, build ids, keep-old-on-failure, model guard)? Why exact FAISS search
at this scale? Why only human-resolved incidents enter the KB (feedback without
self-poisoning)?

## Phase 5: routed investigation (one-shot, HolmesGPT, ReAct)

**Built.**

```
workflow_failure.json (+ deploy correlation: commits since the pipeline's last successful run)
  └─ rag-retrieve ─▶ retrieval.json   top-k similar incidents (hybrid index) + the failing code
  │                                    (innermost traceback frame ±60 lines, `pipelines` branch,
  │                                    read through the GitHub MCP server)
      └─ score-route ─▶ route.json + output parameter `path`
          │   deploy touched the traceback → novel · OOM + resource_limits hit → one-shot
          │   cosine ≥ 0.75 and same step → one-shot · else → novel
          └─ investigate (steps template; the branch not taken shows as Skipped)
              ├─ gemini-rca   one structured call (LiteLLM → Gemini), evidence + code + top-3
              └─ holmes-rca   HolmesGPT (own venv, 48 built-ins off) over argo / logs / dq /
                              history / kubernetes MCP + `pipeline_code` (in-process, loopback)
                              └─ fallback: LangGraph ReAct over the same tools
                              └─ one "normalise" call → RCADraft
              └─ merger ─▶ rca.json  (step + INC from evidence, ref allow-list, confidence caps,
                                      code_change validated with ast)
```

- `pipeline/llm/`: `LiteLLMGateway` (retries honouring `retryDelay`, daily-quota 429 →
  `BudgetExhausted`, one repair round trip, strong → default model fallback), the SQLite
  `BudgetGuard` on the `llm-state` PVC, a disk cache for evaluation reruns, fakes.
- `pipeline/code/`: `CodeHost` (GitHub MCP, local git, fake), `locate_code`,
  `PipelineCodeTools` (fixed repo and branch, path guard).
- `pipeline/investigation/`: prompts, router, merger, one-shot, Holmes runner, toolbox
  (our own MCP → LangChain adapter), ReAct agent, novel path, service, `local_mcp`.
- `mcp_servers/pipeline_code_mcp`; the official `github-mcp-server` v2.3.0 in the cluster
  (`--read-only --toolsets=repos`); MCP Inspector's server list became a Secret (it holds
  the GitHub token).
- The pipeline code now lives on an orphan `pipelines` branch of this repository
  (`make code-bootstrap`); `bad_deploy` is a real commit there and `reset` reverts it.
- Make targets: `mcp-forward`, `code-bootstrap`, `holmes-venv`, `holmes-toolsets`,
  `investigate`, `verify-phase5`.

**Acceptance.** 398 unit tests (gateway with a fake clock and transport; router, merger and
prompts, including the leak test over every prompt, scenario and evidence source; both
paths for all seven scenarios with a fake LLM, in-process MCP servers and a fake code host;
Holmes → ReAct fallback; caps; budget exhaustion; the Holmes CLI runner's arguments,
environment and config; toolbox guardrails; the `pipeline_code` server; loopback serving).
`make verify-phase5` 9/9 on kind, 2026-12-16, 22 min 38 s, real Gemini
(`gemini-3.5-flash-lite`):
- Argo's server-side lint passes for both templates;
- six scenarios routed one-shot (top-hit cosine 0.864–0.978; `oom` through the OOM rule).
  Each needed one diagnosis; Gemini was overloaded, so five of the six also needed retries
  (`missing_dates` succeeded on its seventh attempt);
- `bad_deploy` routed novel because its commit touched the failing file. HolmesGPT read the
  workflow summary and the commit, and its diagnosis named the commit and the renamed
  column (two investigation calls, one normalising call);
- every diagnosis names the failed step from the evidence and cites only shown evidence.
  Observations, not metrics: the model said `data_issue` for `oom` (the scenario does
  inflate the data; the history calls it `resource_limits`) and reported 0.95–1.0
  confidence throughout. Phase 7 measures accuracy and calibration properly.
- It took three runs that day to get there: 7/9 (problem 12, and a test limit that ignored
  retries), then a run stopped after a provider outage (problem 13), then 9/9;
- regressions: phase 2 3/3 and phase 4 4/4 on 2026-12-16. Phase 1 (8/8) and phase 3 (13/13)
  passed earlier in the phase, before the last credential and retry changes.

**Problems worth telling.**

1. **HolmesGPT's dependencies clash with ours.** It pins `mcp==1.30` and an older
   LiteLLM; our servers use `mcp` 2.x. Holmes runs as a CLI from its own virtualenv
   (its own image layer in the cluster), configured per run, with no kubeconfig, an empty
   HOME and no other providers' keys.
2. **"Only our tools" has to be enforced, not assumed.** Holmes enables 48 built-in
   toolsets by default, including bash and internet. The config disables every one by
   name (the static list plus what the installed version reports), and `make
   holmes-toolsets` shows it in Holmes's own output: 48 disabled, our servers enabled.
3. **Code access without leaking the repository.** The GitHub MCP server's tools take
   `owner` and `repo`, so the model would have to be told both. The copilot wraps it in
   three tools bound to one repo and branch, for ReAct directly and for Holmes as an MCP
   server served on 127.0.0.1 inside the step. The first live run showed why this matters:
   Holmes, without code tools, answered from the prompt in one call.
4. **A valid-looking template Argo rejects.** `fromExpression` on a step's input artifact
   passes YAML and `kubectl apply`, and fails at submission. The branch moved into a
   nested steps template whose output artifact picks the branch that ran. A cluster test
   now lints every template through the Argo server's API.
5. **The copilot was right and the test was wrong.** The first `zero_baseline` run went
   to the novel path: the code had been published to the new branch after the last
   successful run, so the copilot saw a deploy touching the failing file. That is the
   behaviour you want on call. The acceptance test now does what a real deploy does:
   proves the new code healthy with a successful run before the next incident.
6. **Pods keep the credentials they started with.** After re-rendering Secrets, the
   mocks still checked the old license key (`envFrom` is read at pod start), and every
   failure event was refused with 403. Setup now always restarts the pods that read
   rendered Secrets; the same applied to the MCP servers and new `:dev` images.
7. **A shared free tier.** Several pods and Holmes share one key. A SQLite budget guard
   on a volume, locked with `BEGIN IMMEDIATE`, counts every request (retries too); Holmes's
   worst case is booked before it starts. Out of budget, the run still ends with an
   evidence-only RCA flagged for a human. With no failed node at all, no call is made.
8. **Step 4b would have crashed without a key.** `reserve` existed only on the real
   gateway; an unconfigured one raised `AttributeError`. Found by chaining the steps in a
   unit test with fakes; `reserve` is now part of the gateway protocol.
9. **A "mock" run that called the real instance.** Once the real ServiceNow URL was in
   `.env`, regressions in mock mode still used it. The mode now decides the host, and the
   mock has its own generated login (ADR-29).
10. **A correct password and a 401.** ServiceNow's Table API refused Basic auth for a login
    that worked in the browser. Resetting passwords was the wrong lead; the instance's API
    access policies were the place to look. The client gained API-key and OAuth modes, and
    the OAuth client now reads and writes incidents on the real instance.
11. **A unit test wrote to a live ServiceNow.** A step 0 test failed only in the full suite, with
    an INC number it should not have known. An earlier test imports LiteLLM, which loads
    the repository's `.env` into the process; from then on step 0 was configured for the
    real instance, and it created one synthetic incident there. The isolation fixture only
    covered our own settings loader. Fixed at the source (`LITELLM_MODE`), and a socket
    guard now fails any unit test that leaves the machine or touches the cluster (ADR-30).
    The same review showed the Holmes process inheriting credentials it never uses; it no
    longer does.
12. **A confident answer nobody checked.** In the second acceptance run HolmesGPT named the
    right commit in one call, with 0.99 confidence and no tool use. The prompt already told
    it to verify. The rule moved into code: no tool result means the ReAct agent checks
    with the remaining calls, and if it doesn't either, confidence is capped and a human is
    asked (ADR-31).
13. **The model provider had a bad minute.** On 2026-12-16 Gemini returned 503 "high
    demand" in several acceptance runs. Short spikes were absorbed by retries. One lasted
    longer than the retry window (five attempts, about 1.5 minutes), and that run degraded
    as designed: evidence attached, no guess, flagged for a human. The window is now seven
    attempts over about two minutes of waiting, and the incident text says "did not answer
    after N attempts" instead of carrying the provider's raw error.

**Real services, 2026-12-16.** The cluster was switched to the real New Relic account and
the ServiceNow developer instance, and one `missing_dates` failure ran end to end: pipeline
failed 15:57:22 UTC → New Relic issue → poller picked it up 15:59:52 → a ServiceNow incident
was created → the investigation finished by 16:01:30. The webhook path reached New Relic's
delivery attempt but not the laptop, because of the tunnel problem below.

14. **Checking the real API before trusting the fake.** The New Relic setup script passed
    its tests against a fake, yet three settings would have broken the first real alert:
    the aggregation method, the missing title template, and a webhook URL that was never
    updated (ADR-33). Reading the live schema first meant all five resources were accepted
    on the first run.
15. **"Connected" is not "reachable".** cloudflared reported a healthy connection while the
    hostname did not exist in DNS, and the script had already given New Relic the URL. New
    Relic's `NrAiNotification` event showed the failed delivery. The script now proves the
    URL answers before using it, and the poller, built in phase 2 for exactly this case,
    carried the run.

**Interview angles.** Why route at all (cost, latency, determinism for known patterns)? Why
can a deploy override a 0.96 similarity? How do you keep an agent read-only (annotation
filter, read-only servers, no kubeconfig, disabled built-ins, path guard, fixed repo)? How
do you share a rate limit between processes you don't control? Why does the merger, not
the model, decide the failed step? Why is a capped investigation still useful?

## Phase 6: publish, feedback and the API

Step 5 stopped being a stub. After the diagnosis it archives the run, opens or finds a
ticket, opens a draft PR when the gate allows, writes a note on the ServiceNow incident and
notifies the channel. A second GitHub MCP server and a ServiceNow MCP server do the writes,
fenced by NetworkPolicies. An HTTP API covers manual triage, archived runs and health.

**Problems worth telling**

1. **The feedback loop could have learned its own guesses.** The knowledge-base parser
   takes any `RCA:` text in an incident's work notes as the confirmed cause. A copilot note
   containing that word, on an incident a person later resolved, would have entered the
   index as human truth. Every copilot note now starts with `[AI-SUGGESTION]`, and the
   parser drops those notes before reading anything (ADR-13). The same review showed that
   the mock ITSM wrote "Root cause:" on resolution, so the parser had never picked up the
   human's cause; it fell back to the resolution steps. The mock now writes `RCA:` like
   the seeded history does.
2. **A latent bug in phase 4.** Enrichment read archived evidence through a
   `workflow_failure` key that nothing ever wrote. It went unnoticed because the archive
   was empty until now. The archive holds a plain `WorkflowFailure`; the reader accepts both.
3. **INC numbers are not unique.** The mock and the real instance both count from
   INC0010001. Evidence is now matched by INC number *and* workflow name. Each PR carries a
   marker with the New Relic issue id, and a branch that belongs to another issue gets a
   suffix.
4. **"Complete new file content" from a model that saw 120 lines.** The investigation shows
   the model a window of the file, but a PR replaces the whole file. The gate now refuses a
   new file that drops any top-level function or class of the deployed one, or doesn't
   change it.
5. **Retries must not post twice.** Argo retries step 5 on failure, and a retry after a
   Slack timeout would add a second note and ticket. `actions.json` in the archive is the
   ledger: written after each action, read back first (ADR-34).
6. **An outage, handled as designed.** In the first acceptance run Gemini answered 503 for
   all seven attempts of the `zero_baseline` diagnosis. Step 5 still archived the evidence,
   wrote the note and opened the ticket, and the gate opened no PR for a diagnosis of
   `unknown` at confidence 0. A one-token request a few minutes later answered in 1.1 s.
7. **The rule in the prompt was ignored again.** With ADR-31 in place, `bad_deploy`
   reached the ReAct check, and ReAct also answered on its first turn without a tool. The
   cap to 0.6 did its job and blocked the PR, but the test expects a verified answer. Its
   first turn now sets `tool_choice="required"` (Gemini's function-calling mode ANY), so the
   model must call a tool before it may conclude. A live probe showed the difference: the
   same question gave "4" without it and a tool call with it.
   The first rerun hit a second Gemini outage and degraded cleanly, archived and ticketed
   with no PR. The next run verified the commit with `github.get_commit` and opened
   the draft PR.
8. **Are the NetworkPolicies enforced?** kind's default CNI (kindnet) enforces them. The
   acceptance test proves it from inside the cluster: an ordinary pod can't open a
   connection to either writer, while it can reach a read-only server, and the API can
   reach the ServiceNow MCP server.

**Interview angles.** Why is the writer a separate server rather than a flag on the
agent's? Why does code, not the model, decide whether a PR is opened? What makes a step
with four side effects safe to retry? How does a human stay the source of truth in a
system that learns from its own output? Why use GitHub Issues as the tracker in a
public demo, and what would change for a company?

