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
**Status:** accepted (phase 2 skeleton; steps filled in phases 3–6)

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
**Status:** planned (phase 3)

## ADR-12: LLM budget guard and cache for the free tier; graceful degradation
**Status:** planned (phase 5)

## ADR-13: AI RCAs are suggestions; only human-resolved incidents enter the KB
**Status:** planned (phase 6)

## ADR-14: Draft-PR guardrails
**Status:** planned (phase 6)

## ADR-15: Evidence allow-list
**Status:** planned (phase 3)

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

**Decision.** `scripts/render_k8s.py` renders `infra/k8s/secrets.template.yaml` (every
namespace) and the Sensor from `.env`. Local mock credentials (webhook secret, mock keys,
mock ITSM password) are generated on first run and written back to `.env`; real-mode
credentials are never invented, and a missing one is named. Values are JSON-quoted into
YAML, and the webhook secret is regex-escaped for the Sensor filter.

**Consequences.** Host scripts and the cluster always agree on credentials; nothing
secret is committed. Trade-off: the shared secret appears in the Sensor spec, readable by
anyone allowed to read Sensors in `aiops`. Production would use EventSource `authSecret`
(a Secret reference) behind a gateway that can add the header.

---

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
