# User guide

incident-copilot watches Argo Workflows pipelines. When a step fails, it:

- finds the evidence;
- works out the likely root cause from past incidents and the code;
- writes the result back to the incident, a ticket and the team's channel;
- opens a draft pull request when the cause is a code defect it is confident about.

A person stays in charge: the copilot suggests, never resolves, and never merges.

This guide covers installing, configuring, running, demonstrating and operating it. For
the design, see [architecture.md](architecture.md); for why it is built this way,
[decisions.md](decisions.md).

## 1. What you need

| | Required | Notes |
|---|---|---|
| Windows 10/11, macOS or Linux | yes | Windows: Git Bash (primary) or WSL2; see [setup-windows.md](setup-windows.md) |
| Docker Desktop, 8 GB RAM for it | yes | must be *running* before any `make cluster-*` |
| `kind`, `kubectl`, `make`, Python ≥ 3.11 | yes | `winget install Kubernetes.kind Kubernetes.kubectl ezwinports.make` |
| Gemini API key (free tier) | for diagnoses | without it, runs end with evidence only, flagged for a human |
| GitHub repo + fine-grained token | for code reading, tickets and draft PRs | contents, issues and pull requests: read/write on that repo |
| New Relic account (free) | optional | otherwise the local mock |
| ServiceNow developer instance (free) | optional | otherwise the local mock |
| Slack or Discord webhook | optional | otherwise notifications go to the log |

Everything else (Argo, SeaweedFS, the MCP servers, the mocks) runs inside the local
cluster. All clients, pipelines, incidents and logs are synthetic.

## 2. Install

```bash
git clone <your fork> && cd agentic-incident-resolution
make venv                 # .venv with the package and dev tools
make test                 # unit tests: no cluster, no network
make cluster-up           # kind cluster + everything; creates .env with local mock secrets
make seed                 # healthy data marts
make itsm-seed history-logs kb-refresh   # the incident history and the knowledge base
```

`make cluster-up` is idempotent: rerun it after changing `.env` or pulling new code. Pods
read their configuration when they start, so a rerun is how a change reaches them. Add
`SKIP_BUILD=1` when no code changed.

## 3. Configure (`.env`)

`.env` is the only place for secrets. It is git-ignored; `.env.example` lists every key
with a placeholder. The ones that change behaviour:

| Key | Values | Effect |
|---|---|---|
| `NEW_RELIC_MODE` | `mock` \| `real` | `real` needs `NEW_RELIC_ACCOUNT_ID`, `NEW_RELIC_USER_KEY`, `NEW_RELIC_LICENSE_KEY`; run `make setup-newrelic` once |
| `SERVICENOW_MODE` | `mock` \| `pdi` | `pdi` needs `SERVICENOW_INSTANCE_URL` and a login (`SERVICENOW_AUTH`: basic, OAuth or API key) |
| `CODE_REPO_MODE` | `local` \| `github` | `github` reads code from `GITHUB_PIPELINE_BRANCH` and enables tickets and PRs; run `make code-bootstrap YES_PUSH=1` once |
| `GEMINI_API_KEY`, `LLM_MODEL` | | the model; `LLM_RPM` / `LLM_RPD` cap the shared free-tier budget |
| `ROUTER_THRESHOLD` | 0–1 | known-pattern cut-off; change it only from an evaluation report |
| `TICKET_SINK` | `auto` \| `jira` \| `github_issues` \| `none` | `auto`: Jira if configured, else GitHub Issues |
| `DRAFT_PR_ENABLED`, `PR_CONFIDENCE_THRESHOLD` | | the draft-PR gate |
| `NOTIFIER` | `console` \| `slack` \| `discord` | with `SLACK_WEBHOOK_URL` / `DISCORD_WEBHOOK_URL` |
| `API_TOKEN` | generated | bearer token for the copilot API |
| `LANGSMITH_API_KEY`, `LANGSMITH_PROJECT`, `LANGSMITH_WORKSPACE_ID` | optional | trace every LLM call to LangSmith (free Developer plan); empty key = off. Set `LANGSMITH_ENDPOINT` to your account's region API (shown in LangSmith's settings) when it is not the default host |

The SeaweedFS identity `copilot` / `copilot-secret` is local-only and not a secret.

**Getting real alerts to a laptop.** New Relic has to reach the cluster's webhook. Either:

- run `make tunnel` (a cloudflared tunnel; the script checks the URL answers before giving
  it to New Relic); or
- run `make poller-on`, which polls New Relic every 60 seconds.

Both trigger the same run, and the run is never started twice.

## 4. Use it

**Automatic.** A pipeline fails → New Relic opens an issue → ServiceNow opens an INC → a
triage run `aiops-pipeline-<issue>` starts in the Argo UI → a few minutes later the INC has a
work note starting `[AI-SUGGESTION]`, a GitHub issue exists, and for a confident code defect
there is a draft PR from `copilot/<INC>` into the `pipelines` branch.

**By hand.** Run `make api-ui` and open http://localhost:8000/docs:

- **Authorise** with `API_TOKEN`.
- **`POST /triage`** with `namespace` and `workflow`: triage a failed workflow.
- **`GET /runs/{run_id}`**: everything an earlier run produced.
- **`GET /healthz`**: whether the dependencies are up.

**Confirm a root cause.** On the INC, add a work note starting `RCA:` with the real cause.
Set the root-cause category and resolve it. The next weekly `kb-refresh` (or
`make kb-refresh`) adds it to the knowledge base. Only resolutions a person wrote are
learnt; the copilot's own notes are ignored.

**Try failures.** `make scenarios` lists seven realistic failures. Run
`make inject SCENARIO=<name> RUN=1` to cause one and `make reset` to heal everything. Code
faults in GitHub mode need `YES_PUSH=1`.

## 5. The UIs

Run `make urls` to print them all:

- **Argo UI** (https://localhost:2746): workflows, the triage steps and their artifacts,
  Event Flow, Cron Workflows.
- **MCP Inspector** (`make mcp-ui`): call any read-only tool the agent uses.
- **Copilot API docs** (`make api-ui`).
- **S3 (SeaweedFS)** at localhost:8333: the archive, logs and knowledge base, readable with any S3 client.
- **Mock New Relic and ServiceNow** (localhost:9000 / :9100), in mock mode.
- **LangSmith** (smith.langchain.com → Tracing → project `incident-copilot`), when
  `LANGSMITH_API_KEY` is set: every Gemini call with its prompt, answer, tokens and
  latency. Filter by the tag `aiops-pipeline-<id>` to see one incident's calls.

## 6. Demo

[demo.md](demo.md) is a scripted 20-minute walk-through, in each tool's own UI: a real
failure, the alert, the investigation, what was published, a person closing the loop, and
the evaluation.

## 7. Measure it

```bash
make eval-dry    # how many LLM calls a run could make
make eval        # writes reports/eval_<date>.md + .json
```

The report gives:

- retrieval quality (hit@3: hybrid, dense, BM25);
- diagnosis accuracy per path, and how never-seen failures are routed;
- the router calibration and its recommended threshold;
- live accuracy, deploy-correlation and PR precision, and per-step latency over every
  injected failure.

The README quotes numbers only from these reports.

## 8. Operate

- **Day-to-day tasks and debugging by component:** [runbook.md](runbook.md).
- **Logs:** JSON, with the `run_id` on every line.
- **Every run's record:** `s3://investigations/<date>/<INC>/<run_id>/`.
- **Free tier:** a shared budget guard paces LLM calls across every pod. When Gemini is
  down or the budget is spent, a run still archives the evidence, writes the note and opens
  the ticket, with no guess and no PR.
- **Safety:**
  - The agent's tools are read-only.
  - Writes go through two narrow servers that only the publish step (GitHub) or the API
    (ServiceNow) can reach.
  - PRs are drafts on `copilot/*` branches.
  - Nothing is resolved or merged automatically.
- **Production:** [gke-deployment.md](gke-deployment.md) covers the same setup on GKE.

## 9. Stop and clean up

```bash
make reset          # heal the pipelines
make poller-off     # if you turned it on
make cluster-down   # delete the cluster (asks first)
make clean          # generated data and caches; keeps .venv and the cluster
```
