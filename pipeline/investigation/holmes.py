"""HolmesGPT runner for the novel path (BUILD_SPEC 12.4).

HolmesGPT runs as a CLI from its own virtualenv: it pins `mcp==1.30` and an older
LiteLLM, both incompatible with this project's `mcp` 2.x, so it can't share our
environment. `CliHolmesRunner`:

1. renders a Holmes config with **only our read-only MCP servers** enabled. Holmes turns
   on `bash`, `internet`, `docker/core` and kubectl-based toolsets by default; every
   built-in toolset is explicitly disabled, so it can't run shell commands or use the
   pod's service account;
2. runs `holmes ask --prompt-file … --max-steps N --no-interactive --json-output-file …`
   with a timeout, in a throwaway HOME (Holmes caches toolset state under ~/.holmes);
3. reads the JSON result: the answer, the tools it called, and how many LLM calls it made.

Verified against holmesgpt 0.49.0 (flags from `holmes ask --help`, config keys from
`holmes/config.py` and `plugins/toolsets/mcp/toolset_mcp.py`).
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Protocol

import yaml
from pydantic import BaseModel

from pipeline.settings import Settings

log = logging.getLogger("pipeline.investigation.holmes")

# Built-in toolsets of holmesgpt 0.49.0 (`load_builtin_toolsets`). The runner asks the
# installed Holmes for its current list and falls back to this one.
BUILTIN_TOOLSETS_049 = (
    "MongoDBAtlas", "aks/core", "aks/node-health", "argocd/core", "bash", "cilium/core",
    "confluence", "connectivity_check", "coralogix", "core_investigation", "crossplane/core",
    "database/sql", "datadog/general", "datadog/logs", "datadog/metrics", "datadog/traces",
    "docker/core", "elasticsearch/cluster", "elasticsearch/data", "grafana/dashboards",
    "grafana/loki", "grafana/tempo", "helm/core", "hubble/observability",
    "inspektor-gadget/node", "inspektor-gadget/tcpdump", "internet", "kafka/admin",
    "kubernetes/core", "kubernetes/kube-prometheus-stack", "kubernetes/live-metrics",
    "kubernetes/logs", "kubevela/core", "newrelic", "notion", "opensearch/query_assist",
    "openshift/core", "openshift/live-metrics", "openshift/logs", "openshift/security",
    "prometheus/metrics", "prometheus/multi-tenant-metrics", "rabbitmq/core", "robusta",
    "servicenow/tables", "skills", "slab", "victorialogs",
)  # fmt: skip

SERVER_DESCRIPTIONS = {
    "argo_workflows": "Argo Workflows (read-only): workflow summary, failed nodes, pod logs, "
    "recent runs of a pipeline",
    "archived_logs": "Archived step logs in S3 (read-only), also for workflows Argo deleted",
    "data_quality": "Data-quality checks on the client data marts (read-only, DuckDB)",
    "incident_history": "Resolved past incidents with their root cause and fix (read-only)",
    "kubernetes": "Kubernetes (read-only): pods, events, logs; never Secrets",
    "pipeline_code": "Pipeline source code as deployed (read-only): files with line numbers, "
    "recent commits, one commit's changed files",
}

_LIST_BUILTINS = (
    "from holmes.plugins.toolsets import load_builtin_toolsets;"
    "print('\\n'.join(sorted(t.name for t in load_builtin_toolsets(None, None))))"
)


class HolmesUnavailable(RuntimeError):
    """Holmes is not installed, timed out, or failed: the caller falls back to ReAct."""


class HolmesResult(BaseModel):
    answer: str
    tool_calls: list[str]  # "server.tool" as Holmes reports them
    llm_calls: int
    finish_reason: str | None = None


class HolmesRunner(Protocol):
    def investigate(self, prompt: str, *, max_steps: int, timeout_s: float) -> HolmesResult: ...


def render_config(
    model: str, mcp_servers: dict[str, str], builtins: tuple[str, ...] | list[str]
) -> dict[str, object]:
    return {
        "model": model,
        "toolsets": {name: {"enabled": False} for name in builtins},
        "mcp_servers": {
            name: {
                "description": SERVER_DESCRIPTIONS.get(name, name),
                "config": {"mode": "streamable-http", "url": url},
            }
            for name, url in mcp_servers.items()
        },
    }


def parse_result(data: dict[str, object]) -> HolmesResult:
    calls = []
    for call in data.get("tool_calls") or []:  # type: ignore[union-attr]
        if isinstance(call, dict) and call.get("tool_name"):
            toolset = call.get("toolset_name")
            calls.append(f"{toolset}.{call['tool_name']}" if toolset else str(call["tool_name"]))
    answer = str(data.get("result") or data.get("unprocessed_result") or "")
    return HolmesResult(
        answer=answer,
        tool_calls=calls,
        llm_calls=int(data.get("num_llm_calls") or 0),  # type: ignore[arg-type]
        finish_reason=data.get("finish_reason") or None,  # type: ignore[arg-type]
    )


ROOT = Path(__file__).resolve().parents[2]
LOCAL_VENV_BINS = (
    ROOT / ".venv-holmes" / "Scripts" / "holmes.exe",
    ROOT / ".venv-holmes" / "bin" / "holmes",
)
STRIPPED_ENV = frozenset(
    {"KUBECONFIG", "OPENAI_API_KEY", "AZURE_API_KEY", "ANTHROPIC_API_KEY", "AWS_ACCESS_KEY_ID"}
)


class CliHolmesRunner:
    def __init__(
        self,
        binary: str,
        model: str,
        api_key: str,
        mcp_servers: dict[str, str],
    ) -> None:
        self.binary = binary
        self.model = model
        self.api_key = api_key
        self.mcp_servers = dict(mcp_servers)
        self._builtins: list[str] | None = None

    def executable(self) -> str | None:
        """The configured binary, else the repo's isolated `.venv-holmes` (laptop runs)."""
        found = shutil.which(self.binary)
        if found:
            return found
        if Path(self.binary).is_file():
            return self.binary
        if self.binary == "holmes":
            for candidate in LOCAL_VENV_BINS:
                if candidate.is_file():
                    return str(candidate)
        return None

    def _write_config(self, work: Path) -> Path:
        config = work / "config.yaml"
        config.write_text(
            yaml.safe_dump(render_config(self.model, self.mcp_servers, self.builtin_toolsets())),
            encoding="utf-8",
        )
        return config

    def _env(self, work: Path) -> dict[str, str]:
        """No kubeconfig, no other providers' keys, none of the copilot's own settings (its
        ServiceNow, GitHub and S3 credentials), an empty HOME: only what we configure."""
        env = {
            k: v
            for k, v in os.environ.items()
            if k not in STRIPPED_ENV and k.lower() not in Settings.model_fields
        }
        env.update(
            {
                "GEMINI_API_KEY": self.api_key,
                "HOME": str(work),
                "USERPROFILE": str(work),
                "PYTHONUTF8": "1",
                "PYTHONIOENCODING": "utf-8",
                "ENABLE_TELEMETRY": "false",
                "LITELLM_LOCAL_MODEL_COST_MAP": "True",
                "LITELLM_MODE": "PRODUCTION",  # never load a `.env`
                "NO_COLOR": "1",
            }
        )
        return env

    def list_toolsets(self, timeout_s: float = 180) -> str:
        """`holmes toolset list` with the config the copilot uses (demo / audit)."""
        exe = self.executable()
        if exe is None:
            raise HolmesUnavailable(f"holmes is not installed ({self.binary!r} not found)")
        with tempfile.TemporaryDirectory(prefix="holmes-") as tmp:
            work = Path(tmp)
            proc = subprocess.run(
                [exe, "toolset", "list", "--config", str(self._write_config(work))],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout_s,
                env=self._env(work),
                cwd=work,
            )
        if proc.returncode != 0:
            raise HolmesUnavailable(f"holmes exited {proc.returncode}: {proc.stderr[-800:]}")
        return proc.stdout

    def builtin_toolsets(self) -> list[str]:
        """Ask the installed Holmes which built-in toolsets exist (to disable them all)."""
        if self._builtins is not None:
            return self._builtins
        names = set(BUILTIN_TOOLSETS_049)
        exe = self.executable()
        if exe:
            bindir = Path(exe).parent
            python = next(
                (p for p in (bindir / "python", bindir / "python.exe") if p.is_file()), None
            )
            if python is not None:
                try:
                    with tempfile.TemporaryDirectory(prefix="holmes-") as tmp:
                        out = subprocess.run(
                            [str(python), "-c", _LIST_BUILTINS],
                            capture_output=True,
                            text=True,
                            timeout=120,
                            env=self._env(Path(tmp)),
                        )
                    if out.returncode == 0:
                        names |= {n.strip() for n in out.stdout.splitlines() if n.strip()}
                except (OSError, subprocess.TimeoutExpired) as exc:
                    log.warning("cannot list holmes toolsets", extra={"error": str(exc)})
        self._builtins = sorted(names)
        return self._builtins

    def investigate(self, prompt: str, *, max_steps: int, timeout_s: float) -> HolmesResult:
        exe = self.executable()
        if exe is None:
            raise HolmesUnavailable(f"holmes is not installed ({self.binary!r} not found)")
        with tempfile.TemporaryDirectory(prefix="holmes-") as tmp:
            work = Path(tmp)
            config = self._write_config(work)
            prompt_file = work / "prompt.md"
            result_file = work / "result.json"
            prompt_file.write_text(prompt, encoding="utf-8")
            env = self._env(work)
            cmd = [
                exe, "ask",
                "--prompt-file", str(prompt_file),
                "--config", str(config),
                "--model", self.model,
                "--max-steps", str(max_steps),
                "--no-interactive",
                "--no-echo",
                "--json-output-file", str(result_file),
            ]  # fmt: skip
            log.info(
                "holmes ask", extra={"max_steps": max_steps, "servers": list(self.mcp_servers)}
            )
            try:
                proc = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=timeout_s,
                    env=env,
                    cwd=work,
                )
            except subprocess.TimeoutExpired as exc:
                raise HolmesUnavailable(f"holmes timed out after {timeout_s:g}s") from exc
            if proc.returncode != 0 or not result_file.is_file():
                tail = (proc.stderr or proc.stdout or "")[-800:]
                raise HolmesUnavailable(f"holmes exited {proc.returncode}: {tail}")
            try:
                data = json.loads(result_file.read_text(encoding="utf-8"))
            except ValueError as exc:
                raise HolmesUnavailable(f"holmes wrote unreadable JSON: {exc}") from exc
        result = parse_result(data)
        if not result.answer.strip():
            raise HolmesUnavailable("holmes returned an empty answer")
        log.info(
            "holmes done",
            extra={"llm_calls": result.llm_calls, "tool_calls": result.tool_calls[:20]},
        )
        return result


class FakeHolmesRunner:
    def __init__(self, result: HolmesResult | Exception) -> None:
        self.result = result
        self.prompts: list[str] = []

    def investigate(self, prompt: str, *, max_steps: int, timeout_s: float) -> HolmesResult:
        self.prompts.append(prompt)
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


def main(argv: list[str] | None = None) -> int:
    """`python -m pipeline.investigation.holmes toolsets`: what Holmes may use, as configured."""
    import argparse

    from pipeline.settings import get_settings

    ap = argparse.ArgumentParser(description=main.__doc__)
    ap.add_argument("command", choices=["toolsets", "config"])
    args = ap.parse_args(argv)
    s = get_settings()
    runner = CliHolmesRunner(
        s.holmes_bin, s.llm_model, s.gemini_api_key.get_secret_value(), s.mcp_servers
    )
    if args.command == "config":
        sys.stdout.write(
            yaml.safe_dump(render_config(s.llm_model, s.mcp_servers, runner.builtin_toolsets()))
        )
        return 0
    sys.stdout.write(runner.list_toolsets())
    return 0


if __name__ == "__main__":
    sys.exit(main())
