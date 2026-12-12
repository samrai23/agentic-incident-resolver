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
