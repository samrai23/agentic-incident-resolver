# Runbook

How to run, break, reset and debug each part. The shell is Git Bash on Windows (or any POSIX
shell), and the kube context is always `kind-incident-copilot`. The examples use
`k=kubectl --context kind-incident-copilot`. First-time setup: [setup-windows.md](setup-windows.md).

## Start, stop, switch modes

| Task | Command |
|---|---|
| Bring everything up (idempotent; real or mock modes come from `.env`) | `make cluster-up` (or `bash scripts/setup_dev_env.sh`) |
| Same, without rebuilding images | `SKIP_BUILD=1 bash scripts/setup_dev_env.sh` |
| Run against the mocks for one session | `NEW_RELIC_MODE=mock SERVICENOW_MODE=mock bash scripts/setup_dev_env.sh` |
| Back to the modes in `.env` | `bash scripts/setup_dev_env.sh` (pods read their config at start, so rerun the script) |
| Real New Relic, alerts by webhook | `make tunnel` |
| Real New Relic, no tunnel | `make poller-on` (polls NerdGraph every 60 s); `make poller-off` to stop |
| Show every UI | `make urls` |
| Delete the cluster | `make cluster-down` (asks first) |

After a Windows reboot, if `kubectl` cannot reach the cluster, run `make fix-apiserver`.

## Break something, then heal it

```bash
make scenarios                              # the seven failures
make inject SCENARIO=missing_dates RUN=1    # change data/deploy/infra, then run the pipeline
make reset                                  # healthy marts, results-api and code again
```

Code faults (`bad_deploy`) in `CODE_REPO_MODE=github` push to the `pipelines` branch and need
`YES_PUSH=1`, both to inject and to reset. Each injection appends a line to
`data/runs/injected.jsonl`. That file is ground truth for the evaluation only.

## Follow one failure

1. **Pipeline:** Argo UI → the client namespace → the Failed workflow. The exit handler
   writes `FINAL_MESSAGE` and sends the failure event.
2. **Alert:** the New Relic issue (or the mock at localhost:9000), and the INC in ServiceNow
   (or the mock at localhost:9100).
3. **Trigger:** Argo UI → Event Flow, or the poller's log: `$k -n aiops logs deploy/poller`.
4. **Triage:** Argo UI → `aiops` → `aiops-pipeline-<issue id>`. Open each step's output
   artifact (`incident.json` … `actions.json`).
5. **Result:**
   - the work note on the INC;
   - the GitHub issue labelled `incident-copilot`;
   - a draft PR from `copilot/<INC>`, when the gate allowed one;
   - `s3://investigations/…/<run_id>/report.md`.
   - `GET /runs/<run_id>` (`make api-ui`) returns all of it in one place.

## Triage by hand

Use `make api-ui`, then open http://localhost:8000/docs.
- **Authorise:** use the bearer token `API_TOKEN` from `.env`.
- **Start a triage:** `POST /triage` with `namespace` and `workflow`. The workflow must exist
  and be Failed; `failed_at` lets you name one that has expired.
- **Reuse the incident:** if an INC is already open for that workflow, the run reuses its
  identity, so the ticket and PR are shared.

From the laptop, with the MCP servers forwarded (`make mcp-forward`):
`make investigate PAYLOAD=file.json`.

## Knowledge base

| Task | Command |
|---|---|
| Load the synthetic history into the ITSM | `make itsm-seed` |
| Upload the history's archived logs | `make history-logs` |
| Refresh now (export → parse → enrich → index) | `make kb-refresh` |
| Same, offline, from `data/generated` into `data/kb` | `make kb-local` |
| Browse the index through MCP | `make mcp-ui` → incident-history → `search_similar_incidents` |

Each refresh writes a report to `s3://knowledge-base/kb/runs/<run>.json`. A rerun with no new
incidents is incremental and does not rebuild the index.

## Evaluation

```bash
make eval-dry     # how many LLM calls a run could make (none made)
make eval         # reports/eval_<date>.md + .json; LIMIT=N caps incidents per fold
make golden       # rebuild only the golden sets (data/eval/)
```

The disk cache (`data/cache/llm`) makes a rerun cost nothing. The budget guard paces calls
to `LLM_RPM`. Change `ROUTER_THRESHOLD` only from a report's recommendation.

## Debugging by component

| Symptom | Look at | Usual cause |
|---|---|---|
| No triage after a failure | `$k -n aiops get sensors,eventsources`, the poller log, `make urls` → mock deliveries | No tunnel in real mode (`make poller-on`); webhook secret mismatch |
| The run has no INC | `incident.json` notes: how the INC was found (`correlation_id`, created, `not_found`, `servicenow_unavailable`) | The ITSM integration had not created it yet after the retries, or ServiceNow was down; triage continues without it |
| fetch-context finds no failed node | `workflow_failure.json` → `source` | The workflow expired from the API (the S3 archive fallback should cover it); logs not in S3 |
| Diagnosis `unknown`, confidence 0 | `rca.json` notes: "degraded: … ServiceUnavailableError" | Gemini outage or budget: the run still archives, tickets and notes; rerun later |
| Novel answer capped at 0.6 | `rca.json` → `tool_calls` empty, `needs_human` | No tool was used (ADR-31) |
| No draft PR | `actions.json` → `skipped.pull_request` | The gate said no (category, confidence, file, size, parse) |
| No ServiceNow note | `actions.json` → `skipped.servicenow` / `errors` | The incident was already resolved, or credentials |
| An MCP server is unreachable | `$k -n aiops get networkpolicy`, `make mcp-ui` | Expected for the writers from any pod other than the publish step or API |
| `kubectl` fails after a reboot | `make fix-apiserver` | Windows took kind's API port |

Logs are JSON with `run_id` on every line: `$k -n aiops logs <pod> -c main | grep <run_id>`.
