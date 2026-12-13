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
