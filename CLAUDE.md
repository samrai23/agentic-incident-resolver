# CLAUDE.md: conventions for Claude Code sessions in this repo

`BUILD_SPEC.md` is the source of truth. Read it before changing anything. Build **phase by
phase** (section 18): finish a phase, run its tests, show the result, and stop for approval.

## Coding conventions (BUILD_SPEC section 17)

- Python ≥ 3.10, type hints everywhere, Pydantic v2 models between modules, no raw dicts across boundaries.
- `ruff` for lint and format (`make lint`, `make format`); `pytest` for tests (`make test`).
- Every external system sits behind a protocol with a fake: `LogStore`, `TicketSink`, `Notifier`,
  `LLMGateway`, `HolmesRunner`, ServiceNow client, GitHub tools.
- One job per module; no business logic in steps, API or CLI files.
- Structured JSON logs with `run_id`; no `print` outside scripts.
- Each phase updates the README status table and `docs/decisions.md`.
- Conventional Commits.

## Project rules that are easy to break

- **No real company data.** Clients, pipelines, incidents, logs and hostnames are synthetic.
- **Secrets only in `.env`** (git-ignored); `.env.example` holds placeholders. The SeaweedFS
  identity `copilot`/`copilot-secret` is local-only and documented as such.
- **No scenario leaks.** Scenario keys (`missing_dates`, `oom`, …) must never appear in pipeline
  code, workflow definitions, logs, the ServiceNow export or anything the copilot sees. Tests
  in `tests/unit/test_pipelines_local.py`, `test_manifests.py` and `test_history.py` enforce this.
- **Failures are real.** Inject by changing data, deploys or infrastructure (`scripts/inject_fault.py`),
  never by flags.
- **Never publish unmeasured numbers.** README metrics come only from `reports/eval_*.md`.
- **Ask before** pushing to GitHub, creating repos or SaaS resources, or deleting data.
  `CODE_REPO_MODE=github` pushes need `--yes-push`.
- **Verify at build time**: library APIs, CLI flags, image tags and free-tier limits change.
  Pin versions that have been out for at least two weeks.

## Layout notes

- v3 layout (BUILD_SPEC §2a): `pipeline/` is the Python package (steps `step0_…`–`step5_…`,
  models in `pipeline/models/dataclasses.py`), `mcp_servers/`, `argo/`, `k8s/`, `docker/`,
  `notebooks/`, `batch/`, `config/` (non-secret `config.yaml`, `logging.yaml`).
- Real services (New Relic, ServiceNow PDI, …) are the default wherever they are free; `mocks/`
  are offline test doubles.

- `sample-pipelines/` is the source of the `pipeline-monorepo`; it is never modified by scripts.
  Code runs from `data/pipeline-monorepo` (local git working copy) via ConfigMaps (`make sync-code`).
- `scripts/_lib/` holds shared script helpers (catalog, marts, faults, code repo, history generator).
- History tracebacks are computed from the real source lines, so reformatting pipeline code is fine.
- Shell scripts source `scripts/_common.sh` (Git Bash: `MSYS_NO_PATHCONV=1`, `ROOT` via `pwd -W`).
- kube context is always `kind-incident-copilot`.
