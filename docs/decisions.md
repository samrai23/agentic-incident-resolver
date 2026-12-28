# Architecture decision records

Short ADRs, updated every phase. Status is one of *accepted*, *planned* (decided, not built
yet) or *superseded*.

---

## ADR-1: kind instead of managed Kubernetes
**Status:** accepted (phase 1)
**Context:** The reference architecture runs on GKE. This project must be free and runnable on one laptop.
**Decision:** A single-node kind cluster `incident-copilot`, node image pinned by digest
(`kindest/node:v1.36.4`, from the kind v0.33.0 release notes). Host port mappings are fixed at
creation: 2746 Argo, 8333 S3, 9000 mock NR, 9100 mock SN, 12000 Argo Events.
**Consequences:** No cloud bill and no IAM. Images are built locally and `kind load`ed. Changing
port mappings means recreating the cluster.

## ADR-2: SeaweedFS instead of MinIO
**Status:** accepted (phase 1)
**Context:** We need an S3-compatible store for Argo artifacts and logs, marts,
investigations and the KB. The MinIO community edition is discontinued.
**Decision:** A single SeaweedFS `server -filer -s3` Deployment (image `chrislusf/seaweedfs:4.51`)
with a static S3 identity `copilot`/`copilot-secret` (local only). A non-interactive Job creates the
buckets `argo-artifacts`, `marts`, `investigations` and `knowledge-base` through the S3 API (the spec's `kb` is not a valid S3 bucket name, since names need 3–63 characters; the folder layout inside, `index/` and `reports/`, is unchanged; chosen by the user 2026-11-17).
**Consequences:** One pod and one PVC. The S3 API is enough for Argo, DuckDB `httpfs` and boto3.

## ADR-3: Logs keyed by submission date; retry-aware lookup
**Status:** accepted (phase 1); lookup logic planned (phase 3)
**Context:** Workflows expire from the Argo API (TTL 3 days) while their logs must stay findable.
Retries can cross midnight.
**Decision:** The artifact `keyFormat` is
`argo-wf-artifacts/{ns}/{creationTimestamp.Y}/{m}/{d}/{workflow}/{pod}`, so every attempt of a
workflow lands under the folder of its **submission** date. Lookups list ±2 days in the namespace,
filter by `/{workflow}/` and order attempts by object creation time.
**Consequences:** One deterministic prefix per workflow, and retries stay together.

## ADR-4: One Argo template per step
**Status:** accepted (phase 1)
**Decision:** Each pipeline step has its own template named after the step, so pod names are
`<workflow>-<step>-<hash>` (POD_NAMES v2) and the failing step can be read from the pod name and log key.
**Consequences:** A few duplicated container stanzas, reduced with YAML anchors.

## ADR-5: Real, injectable failures; no-leak tests
**Status:** accepted (phase 1)
**Context:** A triage agent evaluated on failures that print their own cause is worthless.
**Decision:** Scenarios change **data** (marts in S3), **infrastructure** (scale `results-api`
to 0), **deploys** (a real commit to `pipeline-monorepo`) or **memory** (catalogue size vs a
512Mi limit). The pipelines read no flags. Unit tests assert that no scenario key appears in pipeline
code, workflow definitions, generated logs or the ServiceNow export. Ground truth lives only in
`data/runs/injected.jsonl` and `ground_truth.csv`.
**Consequences:** Some failures, such as the timeout (about 30 s × 3 attempts) and OOM, take real
time to reproduce.

## ADR-6: Failure detection does not assume exit code 1
**Status:** accepted (phase 1 data); detection logic planned (phase 3)
**Decision:** A failed node is any `type == Pod` with `phase in {Failed, Error}`. OOM gives exit 137
with no traceback, and image-pull or quota failures produce no log at all. The history generator
reproduces all three, so the collector and the KB must cope with them.

## ADR-7: Argo Events webhook trigger, NerdGraph poller fallback, idempotency by issue id
**Status:** accepted (phase 2)

**Context.** An alert must start exactly one triage run, quickly, even when the webhook
can't reach a laptop or arrives twice.

**Decision.** Primary path: New Relic workflow webhook → Argo Events webhook EventSource →
JetStream EventBus → Sensor → `triage` Workflow. Fallback: a poller that asks NerdGraph
for ACTIVATED issues every 60 s. Both name the run `triage-<issueId>`; Kubernetes refuses
a second object with the same name, so whichever trigger arrives second gets
`AlreadyExists` and does nothing. The poller's SQLite ledger only saves API calls; it is
not what guarantees exactly-once.

**Consequences.** No shared lock or database between the triggers, and duplicate
deliveries are harmless by construction. Issue ids must form a valid DNS name (both
triggers enforce the same pattern). Measured on kind (2026-12-12): webhook path, issue to
triage Workflow in under 1 s (Kubernetes timestamps have 1 s resolution); poller path,
19–23 s (bounded by the 60 s interval).

**Alternatives.** Webhook only (fails silently without a tunnel); poller only (adds up to
a minute of latency and NerdGraph load); a dedupe table shared by both (one more stateful
component to operate).

## ADR-8: Three-step triage workflow (collect / investigate / publish)
**Status:** accepted (phase 2 skeleton; steps filled in phases 3–6). Renamed in the layout
alignment (ADR-18): `aiops-incident-pipeline` with `parse-inc → fetch-context →
investigate → merge-fanout` and artifacts `incident.json → workflow_failure.json →
rca.json → actions.json`; the reasoning below is unchanged.

**Decision.** Three Argo templates with their own retry policies, passing typed JSON
artifacts through S3 (`evidence.json` → `diagnosis.json` → `actions.json`), every
one carrying `run_id` (= the workflow name). Retries skip exit code 2 (invalid input),
which can never succeed on retry. `activeDeadlineSeconds` caps a run at 30 minutes. The
whole pod runs as one non-root uid (see the phase 2 notes for why that is required).

**Consequences.** A failed or improved `investigate` can be re-run without collecting
again; each step is visible, retryable and timed separately in the Argo UI.

## ADR-9: Hybrid retrieval for ranking, dense cosine for routing
**Status:** planned (phase 4/5)

## ADR-10: Dual-path investigation (one-shot vs HolmesGPT with ReAct fallback)
**Status:** planned (phase 5)

## ADR-11: Custom read-only MCP layer sharing code with the deterministic collector
**Status:** accepted (phase 3)

**Context.** The investigation (phase 5) needs tools an LLM can call: Argo state, step logs,
data quality. The deterministic `fetch-context` step needs the same facts.

**Decision.** One implementation, two front doors. `pipeline/clients/` (Argo, S3 log store,
DuckDB data quality) and `pipeline/evidence/` (node rules, log extraction) are plain Python
used by the collector; `mcp_servers/{argo_workflows,log,data_quality}_mcp` are thin MCP
wrappers over the same functions. Every tool is annotated `readOnlyHint`/`idempotentHint`,
takes only validated identifiers (pipeline namespaces `pl-*-ns`, catalogued tables and
columns, archive keys that parse as step logs) and returns compact structured JSON.
Expected failures (expired workflow, unknown table) come back as readable tool errors that
say what to try next. Servers speak Streamable HTTP, stateless with JSON responses (any
replica can answer), with DNS-rebinding protection (allowed Host/Origin lists) and
`/healthz` for probes; the custom pods have no Kubernetes API token at all.

**Consequences.** What the agent sees through MCP and what the deterministic step records
can't drift apart. Tests drive the servers through the SDK's in-memory client and over
real HTTP; the cluster test drives them through MCP Inspector's CLI.

## ADR-12: LLM budget guard and cache for the free tier; graceful degradation
**Status:** accepted (phase 5)

**Context.** Gemini's free tier limits requests per minute and per day, and the day resets at
midnight Pacific. Several triage pods (and HolmesGPT, which calls the model itself) share
one key. A spent quota must never crash a triage run or leave an incident without a record.

**Decision.**
- Every model request goes through `LiteLLMGateway`, which first takes a slot from a
  `BudgetGuard`: a SQLite table of request timestamps on the `llm-state` PVC, locked with
  `BEGIN IMMEDIATE`, so concurrent pods share one count. A full minute window waits for a
  free slot (at most 120 s); a spent day raises `BudgetExhausted`. Retries count too.
- HolmesGPT's requests are booked up front (`reserve(N-1)`), keeping one request for the
  normalising call.
- Transient errors retry with the server's `retryDelay` when given, otherwise exponential
  backoff with jitter. A 429 that names a daily quota becomes `BudgetExhausted` at once.
- Out of budget, unconfigured, or still unparseable after one repair round: the step
  writes an evidence-only RCA (`source_path="none"`, confidence 0, `needs_human`) and the
  run succeeds. With no failed node at all, no request is made.
- A disk cache keyed by model, prompt and schema exists for evaluation reruns. It is off by
  default (`LLM_CACHE_ENABLED`), because live triage must not replay an old answer.

**Consequences.** Unit tests drive the gateway with a fake clock and transport (windows,
day reset in Pacific time, retry hints, daily 429, repair). The PVC is ReadWriteOnce, which
is fine on single-node kind; on GKE the guard would move to a small shared store (Redis or
Firestore) behind the same interface.

## ADR-13: AI RCAs are suggestions; only human-resolved incidents enter the KB
**Status:** accepted (phase 6)

**Context.** The knowledge base teaches the router which failures are "known". If an AI
guess entered it, the next similar failure would be answered from that guess with high
confidence, and a wrong RCA would reinforce itself.

**Decision.**
- Step 5 writes a work note and `u_ai_suggested_rca`. It never changes the incident's
  state; a person resolves it with the confirmed cause.
- Only resolved incidents are exported (phase 4), and every note the copilot writes
  starts with `[AI-SUGGESTION]`. The PDF parser drops those notes before it looks for the
  `RCA:` line, so even a resolved incident can't carry the AI text into the index.
- The ServiceNow MCP server has no create, state or resolve tool, and refuses to write to
  a resolved incident.

**Options considered.** Auto-resolving high-confidence incidents (rejected: no human
check, and it would feed the loop). Indexing AI RCAs with a lower weight (rejected: hard
to explain, and the router uses absolute similarity).

**Consequence.** The knowledge base grows only as fast as people resolve incidents. A
resolved INC whose investigation was archived is enriched from that archive (phase 4),
matched by INC number *and* workflow name, because INC numbers repeat across instances.

## ADR-14: Draft-PR guardrails
**Status:** accepted (phase 6)

**Decision.** A draft PR is opened only when all of these hold (checked in code, in
`pipeline/publish/pull_request.py`, not asked of the model):

| Check | Why |
|---|---|
| category `code_defect` | data or infrastructure problems aren't fixed in code |
| confidence >= `PR_CONFIDENCE_THRESHOLD` (0.75) | an unverified novel answer is capped at 0.6, so it can't pass |
| `code_change` is a `.py` file inside the failing pipeline's directory | no edits to shared code, CI or config |
| under `PR_MAX_LINES` (200) lines and `ast.parse` passes | reviewable, at least syntactically valid |
| differs from the deployed file and keeps every top-level function and class | the model saw a 120-line window; a truncated copy must not replace the file |

The PR goes from `copilot/<INC>` to the `pipelines` branch, is always a draft, has a
`[copilot]` title, the diagnosis, the `run_id`, and for a bad deploy the suspected commit.
Nothing can merge it, and the writer refuses any branch that isn't `copilot/...`.

**Security.** The text in a PR or issue comes from an LLM that read logs, so it's
untrusted: `@mentions`, `#123` references and HTML are neutralised before posting, so a
log line can't ping people, close issues or embed images. No ServiceNow host name goes into
GitHub. On this public demo repository the issue bodies are synthetic; a company would use
a private repository or Jira.

**Consequence.** Some correct fixes are not proposed (low confidence, large files).
That's the intended trade: a missed PR costs a few minutes, and a wrong merged PR costs an
outage.

## ADR-15: Evidence allow-list
**Status:** accepted (phase 3)

**Decision.** The evidence (`workflow_failure.json`) is built only from: the Workflow
object (node phases, exit codes, messages, FINAL_MESSAGE), the failing pod's archived
`main.log` (or its live log), and data-quality results on the marts the failing step reads
per `config/pipelines.yaml`. Never: environment variables, Secrets, ConfigMaps, the fault
injector's ledger, other pods' logs. Signatures are normalised (dates, UUIDs, run suffixes,
long numbers, addresses) so two runs of the same bug match. The LLM context window is
capped (100 lines from the traceback start, 8 000 chars).

**Consequences.** A unit test serialises the evidence of all seven captured failures, both
collection paths, and fails if any scenario key or the injector's ledger appears; the
cluster test repeats it on live runs.

## ADR-16: Side effects of an alert go through an outbox
**Status:** accepted (phase 2, mock observability service)

**Decision.** Ingesting an event only writes rows (event, issue with `inc_status` and
`webhook_status` = pending) in one SQLite transaction and answers at once. A worker then
creates the ITSM incident and posts the webhook, with exponential backoff, up to 8
attempts each, recording every attempt. The webhook waits until the incident step has
settled; if the ITSM stays down the webhook still goes out with `incNumber: null`, so
triage is never blocked by the ticketing system.

**Consequences.** A crash between steps loses nothing (the worker resumes from the rows).
Incident creation is idempotent by `correlation_id = issueId`, so a retry after a lost
response never opens a second INC.

## ADR-17: .env is the only secret store; the cluster gets rendered Secrets
**Status:** accepted (phase 2)

**Decision.** `scripts/render_k8s.py` renders `k8s/secrets-template.yaml` (every
namespace) and the Sensor from `.env`. Local mock credentials (webhook secret, mock keys,
mock ITSM password) are generated on first run and written back to `.env`; real-mode
credentials are never invented, and a missing one is named. Values are JSON-quoted into
YAML, and the webhook secret is regex-escaped for the Sensor filter.

**Consequences.** Host scripts and the cluster always agree on credentials; nothing
secret is committed. Trade-off: the shared secret appears in the Sensor spec, readable by
anyone allowed to read Sensors in `aiops`. Production would use EventSource `authSecret`
(a Secret reference) behind a gateway that can add the header.

---

## ADR-18: Production layout, names and config
**Status:** accepted

**Decision.** Follow a production repository layout (`pipeline/`, `argo/`,
`k8s/`, `docker/`, `config/`, `notebooks/`, `mcp_servers/`), model names
(`IncidentContext`, `WorkflowFailure`, `RCAResponse`), step and resource names, and a
non-secret `config/config.yaml` (precedence env > `.env` > config.yaml > defaults; unknown
keys fail). Kept where the production layout would cost money or lose a property:
kind, S3 (SeaweedFS), the free LLM tier, the hybrid index, the human-resolved feedback
loop, exactly-once naming. Real New Relic and a ServiceNow developer instance are the
default where free; the mocks stay as offline test doubles.

## ADR-19: MCP SDK 2.x, an off-the-shelf Kubernetes MCP server, MCP Inspector as the UI
**Status:** accepted (phase 3)

**Decision.**
- `mcp` 2.3 (`MCPServer`, the renamed FastMCP) for the custom servers.
- For Kubernetes, `containers/kubernetes-mcp-server` v0.1.3 rather than writing one: TOML
  config with `read_only = true`, the `core` toolset and Secrets in `denied_resources`;
  its ServiceAccount is bound to a read-only ClusterRole without Secrets, so RBAC is the
  real boundary even if the server's own guard failed.
- MCP Inspector 2.17.0 in the cluster (Node isn't needed on the laptop), with a read-only
  `--config` listing the four servers; `make mcp-ui` port-forwards it to 127.0.0.1 only,
  because its backend can spawn processes.

**Consequences.** The demo shows every tool, its schema and live JSON results in a
browser. Versions are pinned to releases at least two weeks old (newer Inspector tags
were skipped).

## ADR-20: Data-quality probe on crashes and OOM kills; value contracts
**Status:** accepted (phase 3)

**Context.** The original design probed data quality only for Python exceptions. On the real
captured failures that missed two things: an OOM kill caused by a catalogue far beyond its designed size
(volume is the classic OOM cause), and a crash caused by values that break a business rule
(a zero baseline) in a mart read indirectly, through the previous step's work output.

**Decision.** Probe for `python_exception` and `oom_killed` (not for timeouts or image
pulls, which data can't explain). Step lineage in `config/pipelines.yaml` lists the marts
a step reads directly *or through an upstream step's output*. Tables may declare value
contracts (`ranges: {column: {gt|ge|lt|le}}`), checked by a `value_range` finding, the
way Great Expectations' between-expectations work. All expectations describe the healthy
design, never a failure.

**Consequences.** Each of the seven scenarios now gets exactly one failing check that
points at its cause, or a clean bill of health that points away from data (dependency
outage, bad deploy).

## ADR-21: Hybrid retrieval with fastembed bge-small, FAISS flat and BM25, fused by RRF
**Status:** accepted (phase 4)

**Context.** The router (phase 5) needs an absolute "have we seen this failure before?"
score, and the investigation needs the closest resolved incidents with their RCAs. Error
signatures mix exact identifiers (`KeyError: 'unit_qty'`, `uplift_calc.py:36`) with
wording that varies. Everything has to run on a laptop CPU inside small pods, for free.

**Decision.**
- **Embeddings:** `BAAI/bge-small-en-v1.5` (384 dims) through **fastembed** 0.9 (ONNX
  Runtime, Qdrant's quantised export, about 65 MB, no PyTorch). It sits behind an
  `Embedder` protocol, with a deterministic hashing fake for unit tests. The model is
  baked into the image and loaded with `HF_HUB_OFFLINE=1`, so pods never download.
- **Dense:** a FAISS `IndexFlatIP` over L2-normalised vectors. Inner product is cosine,
  and the search is exact. At hundreds to tens of thousands of incidents an approximate
  index would only lose recall.
- **Sparse:** BM25Okapi over the same normalised text, so exact identifiers count.
- **Fusion:** reciprocal-rank fusion (k = 60) for the *ranking*. Ranks are fused, so the
  two score scales never need calibrating. Each hit keeps its **dense cosine** as the
  router's similarity: a fused score only says "best of these".
- **Normalisation** (`knowledge/normalise.py`) runs on documents and queries alike. Run
  names are anchored on the catalogue's pipelines because Argo suffixes can lack digits
  (`sales-forecast-pxxgx`).

**Consequences.** On the seven failures captured from the cluster, the top hit is the
right kind of incident for every one (measured in `make verify-phase4`; the cosines are
recorded in the journal, not published as metrics). `schema_drift` and `bad_deploy` are
both a `KeyError` in feature-builder and are still told apart by the column name, which
is BM25's contribution. `faiss-cpu` is pinned to 1.16.0 because 1.16.1 was under two
weeks old.

## ADR-22: Knowledge-base artifacts are safe to load and switch atomically enough
**Status:** accepted (phase 4)

**Context.** The index lives in S3 (`kb/index/`) and long-running readers (the MCP
server, later the investigate step) reload it while the weekly job may be writing it.
The spec's `bm25.pkl` would mean unpickling whatever sits in a bucket.

**Decision.**
- **No pickle from object storage.** BM25 is stored as token lists (`bm25.json`) and
  rebuilt at load, which takes milliseconds at this size.
- **Manifest last.** Data files are written first and `manifest.json` last. Every file
  carries the `build_id`; the retriever refuses mixed builds and mismatched row counts
  (`IndexCorrupt`) and **keeps serving the previous index** if a reload fails.
- **Model guard.** An index built with another embedding model raises
  `IndexModelMismatch` instead of returning meaningless neighbours.
- **Content hash.** When the documents are unchanged, the build is not uploaded and the
  `build_id` stays, so readers don't reload for nothing.

**Consequences.** A crash mid-upload or a model change cannot silently corrupt answers.
Readers poll the manifest's ETag at most every `KB_RELOAD_INTERVAL_S` (30 s).

## ADR-23: History enrichment reuses the live collector
**Status:** accepted (phase 4)

**Context.** A historical incident is only comparable with a live failure if both get
their `error_signature` from the same code. Old workflows are long gone from the Argo
API, and some failures (image pull, quota) never produced a step log.

**Decision.**
- Enrichment runs the **phase 3 `Collector`** with a null Argo client, which forces the
  S3-archive path, and with no data-quality probe (today's marts say nothing about a
  failure months ago). Archived investigations (`s3://investigations/…/evidence.json`)
  are reused as-is when one matches the INC.
- The archive rebuild now keeps a failed step that FINAL_MESSAGE reports but that left
  no log (the pod never ran). This also improves live triage after the Argo TTL.
- Without a workflow in the alert, the namespace's logs within ±2 days are scanned and
  the one with the most error lines wins; the exit handler's FINAL_MESSAGE counts its
  failed nodes.
- **Incremental:** rows already `ok` are never re-processed, but their text (RCA,
  category) is refreshed from the newest export. `no_logs` rows are retried, because
  logs may arrive later.
- The refresh runs as four Argo steps (export, parse, enrich, build). They hand over
  through `kb/` and a per-run report (`kb/runs/<workflow>.json`); only `build` loads the
  embedding model.

**Consequences.** A unit test asserts that a live `zero_baseline` signature is
byte-identical to the history's. The generator writes `_index.json` (log write times)
and `upload_history_logs.py` uploads in that order, spacing retries more than a second
apart, so attempt order survives S3's one-second timestamps.

## ADR-24: Score-and-route as Argo steps; the branch taken is visible in the UI
**Status:** accepted (phase 5)

**Decision.** `rag-retrieve` and `score-route` are steps of their own, and `score-route`
writes the chosen path as an output parameter. `gemini-rca` and `holmes-rca` run in one
parallel group with `when` conditions: Argo shows one as Succeeded and the other as Skipped.
`merge-fanout` picks the `rca` artifact with `fromExpression`. The rules, in order:
1. A recent deploy touched a file in the failing traceback: novel (the KB knows the error,
   not the change).
2. An OOM kill whose top hit is categorised `resource_limits`: one-shot.
3. Top cosine ≥ `ROUTER_THRESHOLD` (0.75) and the same failed step: one-shot.
4. Otherwise: novel.

The decision and its reason are stored in `route.json` and copied into `rca.json`. The LLM
steps retry once, not twice: a retry spends the budget again.

## ADR-25: HolmesGPT as an isolated CLI with only our MCP servers; LangGraph ReAct fallback
**Status:** accepted (phase 5)

**Context.** HolmesGPT 0.49.0 pins `mcp==1.30` and `litellm==1.103.10`; our MCP servers
use `mcp` 2.x. By default it enables 48 built-in toolsets, including bash, internet,
docker and Kubernetes with the pod's kubeconfig.

**Decision.**
- Holmes lives in its own virtualenv: `/opt/holmes` in the `aiops-holmes` image, built on
  `aiops-pipeline`, and `.venv-holmes` on a laptop (`make holmes-venv`). It runs as
  `holmes ask --json-output-file`.
- The generated config disables every built-in toolset by name: the static 0.49 list
  unioned with what the installed version reports. Only our read-only MCP servers are
  enabled. `make holmes-toolsets` shows this in Holmes's own output.
- The subprocess gets an empty HOME, no KUBECONFIG and no other providers' keys, and
  telemetry is off.
- If Holmes is missing, times out, fails or answers empty, the step falls back to a
  LangGraph ReAct agent. The agent uses the same MCP servers through our own small adapter
  (`langchain-mcp-adapters` requires `mcp<2`), sees only tools whose annotations say
  `readOnlyHint`, and works under a tool-call budget with truncated results.
- Both paths end in one structured "normalise" call that turns the findings into the
  `RCADraft` schema. `fallback_reason` records why Holmes was not used.
- LangGraph 1.x deprecates `prebuilt.create_react_agent` in favour of the separate
  `langchain` package's `create_agent`. We keep the prebuilt (removal is planned for 2.0)
  rather than add a dependency.

## ADR-26: Pipeline code from a `pipelines` branch, read through the GitHub MCP server
**Status:** accepted (phase 5, user-approved 2026-12-14)

**Decision.**
- The pipeline code (from `sample-pipelines/`) is published as an orphan branch,
  `pipelines`, of the project's own repository, tagged `pipelines-healthy`.
  `inject_fault bad_deploy --yes-push` adds a real commit there; `reset --yes-push` reverts
  it. The copilot never writes to `main`.
- Pods read code through the official GitHub MCP server (`github-mcp-server` v2.3.0,
  `--read-only --toolsets=repos`), which receives the token per request. Without a token
  they fall back to a local git working copy (`CODE_REPO_MODE=local`).
- The code tools the LLM sees (`read_pipeline_file`, `list_pipeline_commits`,
  `get_pipeline_commit`) are bound to that one repository and branch. Paths are limited
  to the pipeline directories and `common/`. Owner and repository names never appear in a
  prompt.
- `fetch-context` correlates deploys: commits touching the failing pipeline between the
  last successful run and the failure. The one-shot prompt shows the traceback's own lines
  (innermost frame first, ±60 lines, numbered).

## ADR-27: The merger, not the model, owns the facts
**Status:** accepted (phase 5)

**Decision.** `merge()` builds `RCAResponse` from the draft and the evidence:
- The failed step and INC always come from the evidence.
- Only evidence ids that were shown (`alert`, `log`, `dq:…`, `deploy:…`, `inc:…`,
  `code:…#Lx-Ly`) survive.
- Confidence is capped at 0.5 when no code was read and at 0.6 when the budget ran out,
  and set to 0 on `none`. There is no novel-path cap: a deploy-caused defect goes the novel
  way and must still be able to reach the draft-PR threshold in phase 6.
- A proposed `code_change` must be inside the pipeline's directory, have no `..`, be one
  of the files shown (one-shot), and parse with `ast.parse`; otherwise it is dropped.

A parametrised test renders every prompt for all seven scenarios, from both the API and
the archive, and asserts that no scenario key leaks.

## ADR-28: Python 3.11+
**Status:** accepted (phase 5)

`langgraph` 1.2 and `langchain-core` 1.8 require Python ≥ 3.11, so `requires-python` moved
from 3.10 to 3.11. The images already ran 3.12.

## ADR-29: The real and the mock ServiceNow are separate targets
**Status:** accepted (phase 5)

`SERVICENOW_MODE` alone decides the host: `mock` uses `SERVICENOW_MOCK_URL` and a generated
`MOCK_SERVICENOW_USER`/`_PASSWORD`; `pdi` uses `SERVICENOW_INSTANCE_URL` and the real login.
Before this, filling in the instance URL redirected "mock" runs to the real instance, and
the mock shared the real password. Real credentials are rendered into the cluster only in
`pdi` mode.

For the real instance `SERVICENOW_AUTH` is `basic`, `apikey` or `oauth`. The developer
instance used here (release "Brazil") answered 401 to Basic on the Table API although the
same login worked in the browser, so it runs on OAuth (password grant, token reuse, refresh,
one renewal on a 401).

## ADR-30: Credentials reach only the code that needs them
**Status:** accepted (phase 5)

- LiteLLM loads the nearest `.env` into `os.environ` when imported, unless
  `LITELLM_MODE=PRODUCTION`. The gateway and the Holmes runner set it.
- HolmesGPT's process gets none of the copilot's own settings from the environment
  (ServiceNow, GitHub and S3 credentials); it gets the Gemini key and the MCP URLs.
- Unit tests run under a socket guard (`tests/conftest.py`): connecting to anything but a
  throwaway loopback port fails the test. The cluster's published ports count as live.

## ADR-31: A novel diagnosis needs at least one tool result
**Status:** accepted (phase 5)

The prompt asks the agent to verify, but a prompt is not a guarantee: in an acceptance run
HolmesGPT answered `bad_deploy` from the evidence alone, in one call, with 0.99 confidence.
Now an answer without tool calls goes to the ReAct agent with the calls that are left. If
that uses no tool either, the merger caps confidence at 0.6 and sets `needs_human`.

**Addendum (phase 6).** ReAct ignored the instruction too: in an acceptance run it answered
on its first turn. Its first model call now sets `tool_choice="required"`; once a tool has
answered, the model may conclude. The cap stays as the last line of defence.

## ADR-32: A tunnel delivers real alerts; the poller is the backup
**Status:** accepted (2026-12-16)

New Relic runs on the internet and the copilot on a laptop. Its webhook cannot reach
`localhost:12000`, so `make tunnel` opens a cloudflared quick tunnel:

```
New Relic -> https://<random>.trycloudflare.com/nr-alert -> cloudflared -> localhost:12000
          -> Argo Events -> aiops-incident-pipeline
```

Only this direction needs it. Failure events sent to New Relic, NerdGraph queries and
every ServiceNow call are outgoing.

| | Tunnel (webhook) | Poller |
|---|---|---|
| Latency | starts when the alert arrives | waits for the next poll |
| Public URL | yes, while it runs | no |
| Extra install | cloudflared | none |
| Role here | main path and demos | backup when the webhook is lost |

**Security.** Only the webhook port is exposed, and only while the tunnel runs. The Sensor
ignores any request without the `X-Webhook-Secret` header. Traffic passes through
Cloudflare.

**Consequences.** A quick tunnel is free and needs no account, but its URL changes at every
start, so `tunnel.sh --configure` updates New Relic each time. It also has no uptime
guarantee: on 2026-12-16 seven tunnels in a row connected, but their hostnames never
resolved (checked against Cloudflare's own name servers for one of them). `tunnel.sh` therefore configures New Relic only
after the URL has answered from the internet, and points to the poller when none does. A cloud deployment would use
a permanent HTTPS address instead (see `gke-deployment.md`).

## ADR-33: New Relic condition settings for rare, single events
**Status:** accepted (2026-12-16)

A failed run sends one event, then nothing. That shapes the NRQL condition:

- **`EVENT_TIMER`, 60 s**, not `EVENT_FLOW`, which closes a window only when a later event
  arrives: a single failure could wait indefinitely.
- **Title template** built from the facets (`workflowName`, `namespace`, `team`). The
  default title names only the condition, and the copilot reads the run from the title.
- **The issue closes after 10 quiet minutes.** The poller sees only open issues, so it has
  to be running within that time.

Measured once on the real account: event to open issue, 102 s.

## Phase 2 implementation notes

- **Argo Events v1.9.11** (v1.9.12/13 were under two weeks old on 2026-12-12). Installed
  from the release manifests with server-side apply, plus the validating admission webhook,
  which rejects bad EventBus/EventSource/Sensor specs at apply time.
- **Sensor filters are unanchored regular expressions.** Argo Events compiles string
  filter values with Go `regexp` and uses `Match`, so `"ACTIVATED"` would also accept
  `"DEACTIVATED"`. Every filter value is anchored (`^…$`); a unit test enforces it, and
  the cluster test proves a DEACTIVATED webhook and a forged one (no secret) start nothing.
- **Single-node JetStream needs single-replica streams.** With `replicas: 1` the bus runs
  NATS non-clustered, but the controller's default stream config asks for 3 stream
  replicas: the EventSource and Sensor crash-loop with `replicas > 1 not supported in
  non-clustered mode`. Fix: `spec.jetstream.streamConfig: replicas: 1`.
  That field is **immutable**, and the controller refuses to delete a bus while an
  EventSource or Sensor still uses it (and re-checks only on its next reconcile). So
  `setup.sh` recreates it in order: delete Sensor and EventSource, delete the bus, nudge
  the controller, wait, re-apply.
- **New Relic facts used** (docs, 2026-12-12): Event API
  `https://insights-collector.newrelic.com/v1/accounts/<id>/events` (EU:
  `insights-collector.eu01.nr-data.net`), header `Api-Key` with a license key, a JSON array
  body, 1 MB per POST, string values up to 4096 characters. NerdGraph
  `actor.account.aiIssues.issues` returns `title`/`description` as string lists and
  `createdAt` in epoch ms. The mock reproduces exactly these. `setup_newrelic.py` could not
  be run against a real account (no keys); it is tested for idempotency against a fake
  NerdGraph and prints UI steps if the real API refuses anything.
- **Mock ITSM** implements the Table API subset with an encoded-query parser that binds
  every value as a SQL parameter, an allow-listed field set, `u_*` custom fields that can
  be switched off to behave like a developer instance, and a weekly export whose layout
  matches the history export byte for byte (a unit test round-trips the whole history).
- **Exit handler event push** uses only the Python standard library inside the pipeline
  image, raises on any non-2xx (so Argo retries it 4 times with backoff), and gets its URL
  and team from a per-namespace ConfigMap and its key from a Secret.
- **Artifacts and non-root pods:** the first live triage run failed in `investigate` with
  `Permission denied` on `/tmp/in/evidence.json`: Argo's init container wrote the input
  artifact as a different user from the step's non-root uid. A workflow-level
  `securityContext` (`runAsUser`/`fsGroup` 10001, `runAsNonRoot`) puts every container of
  the pod under one identity; a unit test now asserts it.
- **Storage:** both mocks and the poller keep SQLite on PersistentVolumeClaims (kind's
  local-path class), with `strategy: Recreate` because the volumes are ReadWriteOnce.

---

## Phase 1 implementation notes

- **Argo Workflows v4.1.6** (verified 2026-11-17). Its release `install.yaml` ships full CRDs, so it
  must be applied with `kubectl apply --server-side`. The server is patched to
  `server --auth-mode=server` and exposed on NodePort 32746. Per the v4.1.6 docs, executor RBAC needs only
  `workflowtaskresults: create, patch`.
- **`FINAL_MESSAGE`** comes from the exit handler: `record-failure` runs when
  `{{workflow.status}} != Succeeded`, receives `{{workflow.failures}}` as a parameter and exports
  output `final-message` with `globalName: FINAL_MESSAGE`. Found at build time: in Argo v4.1.6 the
  value arrives **JSON-encoded twice**, so the script decodes until it gets a list. A unit test
  covers both single and double encoding.
- **Timeout scenario mechanics:** with zero endpoints, Kubernetes rejects connections at once, so
  `publish-results` keeps retrying the connection until a 30 s deadline and then raises a real
  `TimeoutError`. Argo retries the step twice (3 attempts).
- **Pipeline code delivery:** code is mounted from ConfigMaps (`code-common`, `code-sales-forecast`,
  `code-promo-uplift`) synced from a git working copy, so a "deploy" is a commit plus a sync.
  Tracebacks show `/code/<pkg>/<file>.py`.
- **results-api** lives in `pl-urbancart-ns` (the client-namespaces box in the diagram) and runs
  from the `mocks:dev` image. That image is introduced in phase 1 (the spec lists it in phase 2)
  because results-api needs it; phase 2 extends it with the New Relic and ServiceNow mocks.
- **KB bucket name:** `knowledge-base` replaces the spec's `kb`, which is not a valid S3 bucket
  name. Every spec path `s3://kb/...` (or "S3 `kb/`") maps to `s3://knowledge-base/...`.
- **DuckDB `httpfs`** is pre-installed in the `pipelines:dev` image, so pods never download extensions.

## ADR-34: Step 5 keeps a ledger, so retries post nothing twice
**Status:** accepted (phase 6)

Step 5 talks to four outside systems, and Argo retries a failed step. Without care, a
retry after a Slack timeout would post a second work note and open a second ticket.

**Decision.** The archive is written first; if it can't be, the step fails before any
outward action. `actions.json` in the archive is rewritten after every action and read back
at the start, so a retried step skips what is done. Each action is isolated: its failure
is recorded in `errors` and the others still run. Across runs (a resubmit, a new
`run_id`) idempotency comes from the systems themselves: tickets are found by the label
`nr-<issueId>`, the PR by its branch and a marker with the issue id. A Jira create that
times out is never repeated blindly: the sink searches again first.

**Options considered.** A database of sent messages (rejected: one more stateful
service). Idempotency keys (Slack and Discord webhooks don't support them).

**Consequence.** A crash between an action and the ledger write can still repeat that
one action; at-least-once is the honest guarantee for webhooks.

## ADR-35: Writers are separate, narrow and fenced
**Status:** accepted (phase 6)

The investigation agents only see read-only tools (ADR-11, ADR-25). Phase 6 adds writes,
kept away from them on three levels:

| Level | ServiceNow | GitHub |
|---|---|---|
| Server | `servicenow-mcp`: get, add note, set suggestion; no state changes | a second GitHub MCP server, `github-mcp-writer`, started with `--tools=` (7 tools); the agents' server stays `--read-only` |
| Network | NetworkPolicy: only the MCP Inspector and the API | NetworkPolicy: only pods labelled `incident-copilot/publisher` (the merge-fanout step) |
| Code | marker on every note, length cap, no writes to resolved incidents | branches `copilot/*` only, drafts only, PR base fixed to the pipelines branch |

Neither writer is in `Settings.mcp_servers`, the list HolmesGPT and the ReAct agent are
built from, and a unit test checks it. The GitHub writer holds no token; the step sends its
own.

**Consequence.** The deterministic step does the writing, not an agent: what gets written
is decided by code that can be tested. The ServiceNow MCP server exists for people (the
Inspector) and future agents that are allowed to annotate.

## ADR-36: Manual triage reuses the incident's identity
**Status:** accepted (phase 6)

`POST /triage {namespace, workflow}` must not start a second investigation of a failure
that is already being investigated, nor open a second INC.

**Decision.** The API looks for an open INC that names the workflow and uses its
correlation id (the New Relic issue id) as the run's issue id. The run gets the same name
as the automatic one, so Argo answers "already exists" and the API returns the existing
run with `created: false`. With no INC it uses `manual-<workflow>`, and step 0 records
the source as `manual`. A run already deleted from Argo can still be triaged from its
archived logs with `failed_at`.

**Security.** The API holds no Kubernetes credentials (it talks to the Argo server) and
writes need a bearer token, generated into `.env` by `render_k8s.py`. It is ClusterIP
only; `make api-ui` port-forwards it to 127.0.0.1.


## ADR-37: How the evaluation measures, and what it keeps from the copilot
**Status:** accepted (phase 7)

The spec asks for a held-out 20% of the history, the live runs, hit@3 for three retrieval
modes, and a threshold sweep. Three problems showed up in the first runs.

- **One 20% split was too small.** Only 7 of 21 held-out incidents had readable logs:
  older ones are past the 240-day log retention, and image-pull failures never write a log.
- **A stratified split cannot calibrate the router.** Every held-out pattern is also in the
  index, so similarities were high everywhere and every threshold from 0.50 to 0.85 looked
  the same.
- **Joining live runs on the copilot's own parse of the alert scores the parser with
  itself.** A run whose alert it failed to parse would drop out of the set.

**Decision.**

- **Offline set: 5-fold cross-validation**, stratified by root-cause pattern. Each fold
  still holds 20% out, and every incident is tested once.
- **Leave-pattern-out set** for the calibration: each pattern in turn is removed from the
  index and its incidents replayed. They stand for failures the knowledge base has never
  seen. The sweep uses known and unseen incidents together, and the report gives the share
  of unseen ones sent to the novel path.
- **Recommended threshold:** among thresholds whose one-shot accuracy meets the target
  (90%, at least 3 cases) there and at every higher threshold, the one with the highest
  one-shot rate; on a tie, the highest such threshold.
- **Live set:** each injection is joined with the first triage run that reached a diagnosis
  on the same pipeline within an hour. The harness reads the pipeline from the alert title
  with its own pattern, and resubmitted runs are scored once.
- **Alert-parse accuracy** is scored against what the alert text holds. When the alert does
  not name the workflow, the right answer is "none", not a guess.

**Isolation.** Ground truth (`ground_truth.csv`, `injected.jsonl`, the scenario catalogue)
is read only under `eval/`. A unit test fails if anything in `pipeline/` imports it. The
replay runs the copilot's own modules, and the LLM goes through the same gateway, budget
guard and disk cache. Nothing in the report is entered by hand.

**Trade-offs.** The offline replay runs ReAct, not HolmesGPT (Holmes needs the cluster's
MCP endpoints and its own runtime), so the novel path's offline numbers describe the
fallback. The live set covers HolmesGPT. Live runs span phases 5 to 7, so earlier runs used
earlier prompts and an earlier index; the report says so next to the numbers.

## ADR-38: Categories are decided by how the step failed
**Status:** accepted (phase 7)

The first evaluation found every live OOM run labelled `data_issue`. The model's
explanation was right (a duplicated SKU feed grew `sku_catalog` to 300,000 rows), but the
team's history files these incidents as Resource Limits, because the fix is about memory.
The category guide gave two overlapping definitions and no rule between them.

**Decision.** The guide now says: classify by how the step failed, and name what triggered
it in the root cause. `resource_limits` covers a step killed for exceeding memory/CPU
(OOMKilled, exit 137) "even when unusually large input caused it"; `data_issue` is input
that is wrong "and a check or calculation failed on it". The definitions are generic and
name no scenario. The next report measures whether the change helped.

**Second overlap (same evaluation).** The guide also put "hit a quota" under
`resource_limits`, while the history files a namespace quota that refuses the pod under
Platform/Infra: the step never ran, so it could not exceed its own limits. Every quota
failure in the offline replay was answered `resource_limits`. `resource_limits` now means
the step's *own* memory/CPU limits, and `platform_infra` names "a namespace quota refusing
the pod".

**Third overlap (first real round, 2026-12-28).** A zero sales baseline for a new store made
`uplift-calc` divide by zero. The copilot answered `data_issue`, so the PR gate (code
defects only) opened no PR, although the history files this pattern as a Code Defect fixed
in code. Both readings fit "the input is unusual and a calculation failed on it". The guide
now adds a second test, what fix makes the run pass: `data_issue` when correcting the data
does, `code_defect` when the code fails on input it should handle ("a legitimate edge
case, such as a new entity with no history or a zero value"). The example is generic; it
names no pipeline or scenario. The trade-off: a borderline case can now lean towards
`code_defect`, which can open a draft PR. The PR is a draft on a branch, never merged, so a
wrong lean costs a reviewer's minute, while the wrong lean the other way hid a real bug.

## ADR-39: Read the ServiceNow journal through the incident when the journal table is filtered
**Status:** accepted (phase 7)

The first real round failed six of seven checks that the copilot's note is on the incident.
The note was there (the ServiceNow UI shows it), but the integration user read nothing back:

- `sys_journal_field` answered **200 with an empty list**, not 403. The table's read ACL
  filters every row for this user, and ServiceNow reports filtered rows as "no rows".
- `incident.work_notes` with `sysparm_display_value=false` is always empty: journal
  fields keep no value on the record itself.
- The same incident read with `sysparm_display_value=true` returns
  `comments_and_work_notes` as rendered text, one "`<time> - <user> (Work notes)`" header
  per entry.

The client only treated 403 as "no access", so an empty list looked like "no notes". The
test failure was the visible part. The hidden part was worse: the real-mode KB exporter
would have exported every resolved PDI incident without the person's `RCA:` note, and
the knowledge base would silently learn nothing from real resolutions.

**Options.**
1. Grant the integration user `sys_journal_field` read (role or ACL change). This is the
   cleanest data, but it depends on instance admin work the code cannot verify, and it fails
   the same way again on the next instance.
2. Always read the display text and drop `sys_journal_field`. One request per incident, but
   it loses the structured `element` field (work note vs comment) where it is available.
3. **Chosen:** try `sys_journal_field` first; when it returns nothing, read the incident's
   `comments_and_work_notes` display value (`get_journal_text`). If that is empty too, fall
   back to the `work_notes` field.

**Why this is safe.** The display text has the same header format the PDF export uses,
so the parser that extracts `RCA:` lines needs no change. A unit test feeds it an
incident whose journal holds both a person's `RCA:` and the copilot's `[AI-SUGGESTION]`,
and checks that the person's text wins. The fallback uses the same incident read
permission the copilot already has. No new role is needed. The cost is one extra GET per
exported incident whose journal table is filtered, about 30 a week at this volume.

## ADR-40: LLM tracing through LangSmith, optional and per call
**Status:** accepted (phase 7)

The LLM calls were visible only as `"llm call"` lines in each step's log: purpose,
latency and tool calls, but not the prompt, the answer or the tokens, and spread over
many pods. A demo, or debugging a wrong diagnosis, needs one screen per incident.

**Options.**
1. **LangSmith** (chosen). Plain HTTP ingest, so no new dependency.
   The free Developer plan has 5,000 traces a month, one seat, and stops at the cap until a
   card is added, so it cannot bill by surprise.
2. Langfuse Cloud. A larger free tier, but LiteLLM's integration needs the Langfuse SDK
   at a version our pins don't have.
3. Self-hosted Langfuse or Phoenix in the cluster. No external service, but more memory
   on a laptop-sized cluster and one more thing to run.

**Decision.** `pipeline/llm/tracing.py` holds a small synchronous tracer behind a
`Tracer` protocol (a fake in tests). It is active only when `LANGSMITH_API_KEY` is set.
- **Sending:** after each model call the gateway makes one POST to
  `<LANGSMITH_ENDPOINT>/runs/batch`, with prompt, answer, tokens and latency.
- **Grouping:** the run is named after its purpose (`one_shot`, `react`, `normalise`) and
  tagged with the triage run id.
- **Failure:** a refused or failed trace logs a warning and never fails the call.

**What the first attempt taught.** LiteLLM's built-in LangSmith logger uploads from a
background thread with an asyncio client. In the step pods it failed with "no current
event loop". Batched, it would also lose traces when the pod exits seconds after its last
call. Two account details also mattered:
- LangSmith accounts live in a region. This one answers on
  `aws.api.smith.langchain.com`, and every other host returns 403 for it, so the endpoint
  is a setting.
- A Tracing Only key is org-scoped and needs a workspace id (`LANGSMITH_WORKSPACE_ID`,
  supported). A personal access token does not.

**Security.** A trace holds the prompt and the answer. Prompts are built from an
allow-list of evidence fields (ADR-15) and never contain the repository owner or
name, keys, or anything outside the synthetic data. LiteLLM redacts API keys from trace
metadata. HolmesGPT makes its calls through its own LiteLLM in a separate process, so its
calls are not traced; the step log shows its tool calls.
