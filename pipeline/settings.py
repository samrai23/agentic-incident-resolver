"""Configuration from the environment (and `.env` for local runs).

One `Settings` object holds every variable from `.env.example`. Commands don't validate
everything up front: each one calls `settings.require(<group>, ...)`, which raises
`MissingSettings` naming **every** missing variable that command needs, so a user fixes
their `.env` in one pass instead of one error at a time.

Precedence: process environment > `.env` file > `config/config.yaml` > defaults below.
Secrets belong only in `.env`; `config.yaml` holds non-secret tunables. Inside the cluster
there is no `.env`: variables come from Secrets/ConfigMaps rendered by
`scripts/setup_dev_env.sh`, and `config.yaml` ships in the image.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

# Placeholder values that count as "not set" (copied from .env.example unchanged).
_PLACEHOLDERS = {"", "change-me", "gemini/"}

# The package sits next to config/ both in the repo and in the image (/app).
DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / "config" / "config.yaml"


class MissingSettings(RuntimeError):
    """Raised when a command needs variables that are unset or still placeholders."""

    def __init__(self, command: str, missing: list[str]) -> None:
        self.command = command
        self.missing = missing
        super().__init__(
            f"{command} needs these variables in .env (or the environment): " + ", ".join(missing)
        )


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=value lines; supports quotes and trailing `` # comments``."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if value[:1] in {'"', "'"} and value.count(value[0]) >= 2:
            value = value[1 : value.index(value[0], 1)]
        elif value.startswith("#"):
            value = ""  # `KEY=   # comment`: an empty value with a comment
        else:
            hash_at = value.find(" #")
            if hash_at != -1:
                value = value[:hash_at]
            value = value.strip()
        values[key] = value
    return values


def _find_dotenv() -> Path | None:
    explicit = os.environ.get("INCIDENT_COPILOT_ENV_FILE")
    if explicit:
        return Path(explicit)
    here = Path.cwd()
    for folder in (here, *here.parents):
        candidate = folder / ".env"
        if candidate.is_file() and (folder / "pyproject.toml").is_file():
            return candidate
    return None


class Settings(BaseModel):
    """Typed view of the environment. Field names are the lower-cased variable names."""

    model_config = ConfigDict(frozen=True, extra="ignore")

    # LLM (phase 5)
    gemini_api_key: SecretStr = SecretStr("")
    llm_model: str = ""
    llm_model_strong: str = ""
    llm_rpm: int = 10
    llm_rpd: int = 400
    novel_path: Literal["holmes", "react"] = "holmes"
    novel_max_llm_calls: int = Field(default=8, ge=2, le=50)
    llm_timeout_s: float = Field(default=120.0, ge=5)
    llm_max_retries: int = Field(default=6, ge=0, le=10)  # 429/5xx/timeouts, with backoff
    llm_cache_enabled: bool = False  # disk cache of identical requests (eval and tests)
    llm_cache_dir: str = "data/cache/llm"
    llm_state_db: str = "data/cache/llm-budget.sqlite"  # shared budget counter
    react_max_tool_calls: int = Field(default=10, ge=1, le=50)
    # Optional LLM tracing to LangSmith (free Developer plan). Off while the key is empty.
    langsmith_api_key: SecretStr = SecretStr("")
    langsmith_project: str = "incident-copilot"
    langsmith_endpoint: str = ""  # region API, e.g. https://aws.api.smith.langchain.com
    langsmith_workspace_id: str = ""  # needed by org-scoped (Tracing Only / service) keys
    holmes_bin: str = "holmes"  # the image sets HOLMES_BIN=/opt/holmes/bin/holmes
    code_window_lines: int = Field(default=60, ge=10, le=400)  # +/- lines around a frame
    deploy_lookback_days: int = Field(default=7, ge=1, le=90)  # when no successful run is known

    # Monitoring / trigger
    new_relic_mode: Literal["mock", "real"] = "mock"
    new_relic_account_id: str = "0"
    new_relic_user_key: SecretStr = SecretStr("")
    new_relic_license_key: SecretStr = SecretStr("")
    new_relic_region: Literal["US", "EU"] = "US"
    new_relic_mock_url: str = "http://localhost:9000"
    webhook_shared_secret: SecretStr = SecretStr("")
    poll_interval_s: int = Field(default=60, ge=5)
    poll_ledger_path: str = "data/runs/poller-ledger.sqlite"

    # ServiceNow
    servicenow_mode: Literal["mock", "pdi"] = "mock"
    servicenow_instance_url: str = ""  # the real instance (SERVICENOW_MODE=pdi)
    # The ITSM mock (SERVICENOW_MODE=mock): localhost on a laptop, the Service in the cluster.
    servicenow_mock_url: str = "http://localhost:9100"
    # The mock's own login, generated by `make cluster-up`. Kept apart from the real
    # instance's credentials so neither leaks into, or breaks, the other.
    mock_servicenow_user: str = ""
    mock_servicenow_password: SecretStr = SecretStr("")
    servicenow_user: str = ""
    servicenow_password: SecretStr = SecretStr("")
    # How the real instance authenticates REST calls (the mock always uses Basic). Recent
    # releases protect the Table API with access policies and may ship no Basic profile:
    # use OAuth (password grant for the integration user) or an API key there.
    servicenow_auth: Literal["basic", "apikey", "oauth"] = "basic"
    servicenow_api_key: SecretStr = SecretStr("")
    servicenow_client_id: str = ""
    servicenow_client_secret: SecretStr = SecretStr("")
    create_missing_inc: bool = True  # step0: create the INC if New Relic didn't
    inc_lookup_attempts: int = Field(default=4, ge=1, le=20)
    inc_lookup_delay_s: float = Field(default=5.0, ge=0, le=60)

    # Argo / storage
    argo_base_url: str = "https://localhost:2746"
    argo_verify_tls: bool = False
    argo_token: SecretStr = SecretStr("")
    argo_ui_url: str = "https://localhost:2746"  # links for people (the API's answers)
    triage_namespace: str = "aiops"
    s3_endpoint: str = "http://localhost:8333"
    s3_access_key: str = "copilot"
    s3_secret_key: SecretStr = SecretStr("copilot-secret")
    artifacts_bucket: str = "argo-artifacts"
    artifacts_root: str = "argo-wf-artifacts"
    marts_bucket: str = "marts"
    archive_bucket: str = "investigations"
    kb_bucket: str = "knowledge-base"

    # Evidence + routing
    top_k: int = Field(default=5, ge=1, le=50)
    date_window_days: int = Field(default=2, ge=0, le=14)
    steps_to_ignore: tuple[str, ...] = ("record-failure", "push-failure-event")
    log_window_lines: int = Field(default=100, ge=10, le=1000)
    holmes_timeout_s: int = Field(default=300, ge=30)

    # Knowledge base (phase 4)
    embedding_model: str = "BAAI/bge-small-en-v1.5"
    embedding_cache_dir: str = "data/cache/models"  # images: /opt/models (baked in)
    kb_prefix: str = "kb/"
    kb_export_weeks: int = Field(default=2, ge=1, le=520)  # weekly run; 1 week of overlap
    kb_backfill_weeks: int = Field(default=156, ge=1, le=520)  # first build: whole history
    kb_reload_interval_s: float = Field(default=30.0, ge=0)  # manifest check interval
    router_threshold: float = 0.9  # calibrated by make eval on 2026-12-28

    # GitHub (phase 5)
    github_personal_access_token: SecretStr = SecretStr("")
    github_owner: str = ""
    github_pipeline_repo: str = "pipeline-monorepo"
    # The branch holding the deployed pipeline code (a dedicated branch when the pipelines
    # share a repository with other code, so nothing the copilot does touches `main`).
    github_pipeline_branch: str = "main"
    github_mcp_url: str = "http://localhost:8082/"
    code_repo_mode: Literal["local", "github"] = "local"
    code_repo_path: str = "data/pipeline-monorepo"  # local mode: git working copy

    # MCP servers the novel path may call (read-only). Cluster DNS names come from the
    # ConfigMap; locally `make mcp-forward` maps them to these ports.
    mcp_argo_url: str = "http://localhost:18001/mcp"
    mcp_log_url: str = "http://localhost:18002/mcp"
    mcp_dq_url: str = "http://localhost:18003/mcp"
    mcp_history_url: str = "http://localhost:18004/mcp"
    mcp_k8s_url: str = "http://localhost:18080/mcp"
    # Writes incidents, so it is deliberately not in `mcp_servers` (the agents' tool list).
    mcp_servicenow_url: str = "http://localhost:18005/mcp"

    # Publishing (phase 6)
    notifier: Literal["console", "slack", "discord"] = "console"
    slack_webhook_url: SecretStr = SecretStr("")
    discord_webhook_url: SecretStr = SecretStr("")
    # auto: Jira when configured, else GitHub Issues when configured, else none.
    ticket_sink: Literal["auto", "jira", "github_issues", "none"] = "auto"
    jira_base_url: str = ""
    jira_email: str = ""
    jira_api_token: SecretStr = SecretStr("")
    jira_project_key: str = "OPS"
    jira_issue_type: str = "Task"
    draft_pr_enabled: bool = True
    pr_confidence_threshold: float = Field(default=0.75, ge=0, le=1)
    pr_max_lines: int = Field(default=200, ge=1, le=2000)
    # A second GitHub MCP server that offers write tools; only step 5 talks to it.
    github_mcp_write_url: str = "http://localhost:8083/"
    api_token: SecretStr = SecretStr("")  # bearer token of the copilot API

    # Logging
    log_level: str = "INFO"

    @field_validator("steps_to_ignore", mode="before")
    @classmethod
    def _csv(cls, v: object) -> object:
        """Env vars carry lists as comma-separated text."""
        if isinstance(v, str):
            return tuple(x.strip() for x in v.split(",") if x.strip())
        return v

    # ------------------------------------------------------------------ derived
    @property
    def nerdgraph_url(self) -> str:
        if self.new_relic_mode == "mock":
            return f"{self.new_relic_mock_url.rstrip('/')}/graphql"
        return (
            "https://api.eu.newrelic.com/graphql"
            if self.new_relic_region == "EU"
            else "https://api.newrelic.com/graphql"
        )

    @property
    def event_api_url(self) -> str:
        if self.new_relic_mode == "mock":
            base = self.new_relic_mock_url.rstrip("/")
            return f"{base}/v1/accounts/{self.new_relic_account_id}/events"
        host = (
            "insights-collector.eu01.nr-data.net"
            if self.new_relic_region == "EU"
            else "insights-collector.newrelic.com"
        )
        return f"https://{host}/v1/accounts/{self.new_relic_account_id}/events"

    @property
    def mcp_servers(self) -> dict[str, str]:
        """Read-only MCP servers of the novel path: name -> streamable-http URL."""
        return {
            "argo_workflows": self.mcp_argo_url,
            "archived_logs": self.mcp_log_url,
            "data_quality": self.mcp_dq_url,
            "incident_history": self.mcp_history_url,
            "kubernetes": self.mcp_k8s_url,
        }

    @property
    def servicenow_login(self) -> tuple[str, str]:
        """User and password for the ITSM the mode points at (Basic, or OAuth's grant)."""
        if self.servicenow_mode == "mock":
            return self.mock_servicenow_user, self.mock_servicenow_password.get_secret_value()
        return self.servicenow_user, self.servicenow_password.get_secret_value()

    @property
    def servicenow_url(self) -> str:
        """The mode decides: a PDI URL left in .env must never be used in mock mode."""
        if self.servicenow_mode == "mock":
            return self.servicenow_mock_url.rstrip("/")
        return self.servicenow_instance_url.rstrip("/")

    # ------------------------------------------------------------------ validation
    def missing(self, *groups: str) -> list[str]:
        """Names of unset variables needed by the given groups (in a stable order)."""
        need: list[str] = []
        for group in groups:
            for var in _requirements(self, group):
                if var not in need:
                    need.append(var)
        return [v for v in need if _is_unset(self, v)]

    def require(self, command: str, *groups: str) -> Settings:
        missing = self.missing(*groups)
        if missing:
            raise MissingSettings(command, missing)
        return self


def _requirements(s: Settings, group: str) -> tuple[str, ...]:
    if group == "servicenow":
        if s.servicenow_mode == "pdi" and s.servicenow_auth == "apikey":
            return ("SERVICENOW_INSTANCE_URL", "SERVICENOW_API_KEY")
        if s.servicenow_mode == "pdi" and s.servicenow_auth == "oauth":
            return (
                "SERVICENOW_INSTANCE_URL",
                "SERVICENOW_USER",
                "SERVICENOW_PASSWORD",
                "SERVICENOW_CLIENT_ID",
                "SERVICENOW_CLIENT_SECRET",
            )
        if s.servicenow_mode == "pdi":
            return ("SERVICENOW_INSTANCE_URL", "SERVICENOW_USER", "SERVICENOW_PASSWORD")
        return ("MOCK_SERVICENOW_USER", "MOCK_SERVICENOW_PASSWORD")
    if group == "newrelic_query":
        if s.new_relic_mode == "real":
            return ("NEW_RELIC_ACCOUNT_ID", "NEW_RELIC_USER_KEY")
        return ("NEW_RELIC_USER_KEY",)
    if group == "newrelic_events":
        if s.new_relic_mode == "real":
            return ("NEW_RELIC_ACCOUNT_ID", "NEW_RELIC_LICENSE_KEY")
        return ("NEW_RELIC_LICENSE_KEY",)
    if group == "webhook":
        return ("WEBHOOK_SHARED_SECRET",)
    if group == "argo":
        return ("ARGO_BASE_URL",)
    if group == "s3":
        return ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY")
    if group == "llm":
        return ("GEMINI_API_KEY", "LLM_MODEL")
    if group == "github":
        return ("GITHUB_PERSONAL_ACCESS_TOKEN", "GITHUB_OWNER", "GITHUB_PIPELINE_REPO")
    if group == "jira":
        return ("JIRA_BASE_URL", "JIRA_EMAIL", "JIRA_API_TOKEN", "JIRA_PROJECT_KEY")
    if group == "slack":
        return ("SLACK_WEBHOOK_URL",)
    if group == "discord":
        return ("DISCORD_WEBHOOK_URL",)
    if group == "api":
        return ("API_TOKEN",)
    if group == "code":
        if s.code_repo_mode == "github":
            return ("GITHUB_PERSONAL_ACCESS_TOKEN", "GITHUB_OWNER", "GITHUB_PIPELINE_REPO")
        return ("CODE_REPO_PATH",)
    raise ValueError(f"unknown settings group {group!r}")


def _is_unset(s: Settings, var: str) -> bool:
    value = getattr(s, var.lower())
    if isinstance(value, SecretStr):
        value = value.get_secret_value()
    return str(value).strip() in _PLACEHOLDERS


def load_config_file(path: Path) -> dict[str, object]:
    """Flatten config.yaml's sections into Settings field values.

    Sections only group keys for readers; every leaf must be a Settings field, so a typo
    fails loudly instead of being ignored.
    """
    if not path.is_file():
        return {}
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    flat: dict[str, object] = {}
    for section, entries in raw.items():
        if not isinstance(entries, dict):
            raise ValueError(f"{path}: section {section!r} must be a mapping")
        for key, value in entries.items():
            if key not in Settings.model_fields:
                raise ValueError(f"{path}: unknown setting {section}.{key}")
            if key in flat:
                raise ValueError(f"{path}: setting {key!r} appears twice")
            flat[key] = value
    return flat


def _config_path() -> Path:
    return Path(os.environ.get("INCIDENT_COPILOT_CONFIG") or DEFAULT_CONFIG)


def load_settings(
    env: dict[str, str] | None = None,
    dotenv: Path | None = None,
    config: Path | None = None,
) -> Settings:
    """Build Settings: `env` (default: os.environ) over `.env` over config.yaml."""
    data: dict[str, object] = dict(load_config_file(config or _config_path()))
    values: dict[str, str] = {}
    path = dotenv if dotenv is not None else (None if env is not None else _find_dotenv())
    if path is not None:
        values.update(parse_env_file(path))
    values.update(os.environ if env is None else env)
    fields = Settings.model_fields
    data.update({k.lower(): v for k, v in values.items() if k.lower() in fields and v != ""})
    return Settings.model_validate(data)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return load_settings()
