# Demo script

About 20 minutes, every step shown in a tool's own UI. It runs on real New Relic and a
ServiceNow developer instance (`NEW_RELIC_MODE=real`, `SERVICENOW_MODE=pdi`); with the mocks
it runs the same way, with localhost:9000 and :9100 in place of the SaaS pages. All
clients, pipelines, incidents and logs are synthetic.

## 0. Before the audience arrives

```bash
bash scripts/setup_dev_env.sh      # cluster up in the modes .env sets
make poller-on                     # or: make tunnel (webhook delivery)
make reset                         # every pipeline healthy (YES_PUSH=1 in GitHub mode)
make urls                          # the UIs below
make api-ui &                      # http://localhost:8000/docs
make mcp-ui &                      # http://localhost:6274
```

Open these tabs:

- the Argo UI (https://localhost:2746);
- New Relic → Alerts → Issues;
- ServiceNow → Incidents;
- the GitHub repository's Issues and Pull requests;
- the API docs;
- MCP Inspector.

`curl -s localhost:8000/healthz` is 200 only when Argo, S3, the knowledge base, every MCP
server and the LLM key check out.

## 1. A pipeline breaks for real (2 min)

```bash
make inject SCENARIO=zero_baseline RUN=1
```

The fault changes data, not a flag: a new store with `baseline_sales = 0` reaches the
promotions mart. Show the Argo UI: `promo-uplift-…` in `pl-urbancart-ns` fails at
`uplift-calc`. Open the failed pod's log: `ZeroDivisionError` with a real traceback.

*Say:* nothing in the pipeline, its logs or the workflow names the fault. The copilot has
to work it out from evidence.

## 2. Alert, incident, trigger (2 min)

- **New Relic:** the issue opens from the `ArgoWorkflowFailure` event the exit handler sent.
- **ServiceNow:** an INC appears through the New Relic integration, named after the workflow.
- **Argo UI** → `aiops`: `aiops-pipeline-<issue id>` starts, triggered by the webhook or,
  without a tunnel, by the poller within a minute.

*Say:* one issue gives exactly one triage. The workflow is named after the New Relic issue,
so a duplicate webhook or a poll that sees the same issue starts nothing.

## 3. The investigation (5 min)

Walk the six steps in the Argo UI and open each step's output artifact:

1. **parse-inc:** workflow, namespace, team and INC from the alert.
2. **fetch-context:**
   - the failed node and its exit;
   - the traceback cut to the pipeline's own frames;
   - data-quality findings from DuckDB over the marts;
   - commits since the last success.
3. **rag-retrieve:** the top past incidents (hybrid: dense + BM25) and the failing code read
   from the `pipelines` branch.
4. **score-route:** similarity of the top match, step match, and the rule that decided.
5. **gemini-rca** (known pattern) or **holmes-rca** (new pattern): the diagnosis, with
   citations to evidence ids.
6. **merge-fanout:** what was published.

Then switch to **MCP Inspector**. Call `archived-logs.extract_errors` (or `read_log`) and
`incident-history.search_similar_incidents` by hand: these are the read-only tools the agent
uses on the novel path.

*Say:* the model never decides facts. The failed step, the INC and the similar incidents
come from evidence; a citation that names no real evidence is dropped. A new kind of
failure must use a tool before it can be trusted (ADR-31).

## 4. What it published (3 min)

- **ServiceNow INC:**
  - a work note starting `[AI-SUGGESTION]`: root cause, fix steps, confidence, similar
    incidents, links, run id;
  - the suggested-RCA field filled in;
  - the incident not resolved: a person decides.
- **GitHub Issues:** one issue labelled `incident-copilot` and `nr-<issue>`.
- **GitHub Pull requests:** a *draft* PR from `copilot/<INC>` into `pipelines`, never `main`.
  Its body links the ticket and the run.
- **Notification:** Slack or Discord if configured, else the merge-fanout log.
- **API:** `GET /runs/<run_id>` returns evidence, diagnosis, actions and the report.

*Say:* the PR exists because the gate passed:

- a code defect at confidence ≥ 0.75;
- a `.py` file inside the failing pipeline that parses;
- a real change that drops nothing.

A data problem gets a ticket and a note, never a PR. Resubmitting the run in Argo posts
nothing twice: the step reads its own ledger first.

## 5. A person closes the loop (4 min)

On the INC in ServiceNow:

1. Add a work note: `RCA: promotions loaded a store with zero baseline sales; uplift_calc divided by it.`
2. Set the root-cause category, then resolve with a close code and close notes.

Then:

```bash
make kb-refresh
```

Argo UI → Cron Workflows → `kb-refresh`: export → PDF → parse → enrich → index. Its report
counts the new incident. In MCP Inspector, `incident-history.get_incident <INC>` returns the
person's RCA, not the copilot's note.

*Say:* the copilot learns only from resolutions people confirmed. Its own notes are marked
and dropped by the parser, so it cannot learn its own guesses.

## 6. How good is it (2 min)

Open the latest `reports/eval_<date>.md`:

- hit@3 for hybrid, dense and BM25 retrieval;
- category accuracy per path;
- how often a never-seen kind of failure is sent to the novel path;
- the router calibration table and its recommended threshold;
- accuracy, deploy-correlation precision, PR precision and per-step latency over every live
  injected failure.

*Say:* every number in the README comes from such a report, never from a guess.

## Afterwards

```bash
make reset          # heal the pipeline (YES_PUSH=1 in GitHub mode)
make poller-off     # if you turned it on
```

Close the draft PR and the issue on GitHub if you don't want to keep them.
