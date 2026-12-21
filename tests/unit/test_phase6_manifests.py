"""Phase 6 manifests: who may reach the writing servers, and what they can do."""

from __future__ import annotations

from pathlib import Path

import yaml

import render_k8s

ROOT = Path(__file__).resolve().parents[2]


def docs(rel: str) -> dict[tuple[str, str], dict]:
    return {
        (d["kind"], d["metadata"]["name"]): d
        for d in yaml.safe_load_all((ROOT / rel).read_text(encoding="utf-8"))
        if d
    }


def test_writing_servers_are_fenced_by_network_policy():
    m = docs("k8s/mcp-servers.yaml")
    sn = m[("NetworkPolicy", "servicenow-mcp-ingress")]["spec"]
    assert sn["podSelector"] == {"matchLabels": {"app": "servicenow-mcp"}}
    assert [p["podSelector"]["matchLabels"] for p in sn["ingress"][0]["from"]] == [
        {"app": "mcp-inspector"},
        {"app": "copilot-api"},
    ]
    gh = m[("NetworkPolicy", "github-mcp-writer-ingress")]["spec"]
    assert gh["ingress"][0]["from"] == [
        {"podSelector": {"matchLabels": {"incident-copilot/publisher": "true"}}}
    ]
    [tpl] = yaml.safe_load_all((ROOT / "argo/workflow-template.yaml").read_text(encoding="utf-8"))
    labelled = [
        t["name"]
        for t in tpl["spec"]["templates"]
        if (t.get("metadata") or {}).get("labels", {}).get("incident-copilot/publisher") == "true"
    ]
    assert labelled == ["merge-fanout"]  # the investigation pods can't reach the writer


def test_writer_offers_only_the_tools_step5_needs():
    c = docs("k8s/mcp-servers.yaml")[("Deployment", "github-mcp-writer")]["spec"]["template"]
    args = c["spec"]["containers"][0]["args"]
    [tools] = [a for a in args if a.startswith("--tools=")]
    assert set(tools.removeprefix("--tools=").split(",")) == {
        "get_file_contents", "create_branch", "create_or_update_file", "create_pull_request",
        "list_pull_requests", "issue_write", "list_issues",
    }  # fmt: skip
    assert not any("merge" in a or "delete" in a for a in args)
    reader = docs("k8s/mcp-servers.yaml")[("Deployment", "github-mcp")]["spec"]["template"]
    assert "--read-only" in reader["spec"]["containers"][0]["args"]


def test_api_runs_hardened_without_kubernetes_credentials():
    m = docs("k8s/api.yaml")
    assert m[("ServiceAccount", "copilot-api")]["automountServiceAccountToken"] is False
    pod = m[("Deployment", "copilot-api")]["spec"]["template"]["spec"]
    assert pod["serviceAccountName"] == "copilot-api" and pod["securityContext"]["runAsNonRoot"]
    [c] = pod["containers"]
    assert c["securityContext"]["readOnlyRootFilesystem"] is True
    assert c["readinessProbe"]["httpGet"]["path"] == "/livez"
    assert m[("Service", "copilot-api")]["spec"].get("type", "ClusterIP") == "ClusterIP"


def test_api_token_is_generated_once_and_publish_defaults_render(tmp_path):
    env = tmp_path / ".env"
    env.write_text("API_TOKEN=\nNOTIFIER=\n", "utf-8")
    values = render_k8s.resolve_values({"API_TOKEN": "", "NOTIFIER": ""}, env)
    assert len(values["API_TOKEN"]) >= 24 and values["NOTIFIER"] == "console"
    assert values["TICKET_SINK"] == "auto" and values["DRAFT_PR_ENABLED"] == "true"
    rendered = {
        (d["kind"], d["metadata"]["name"]): d
        for d in yaml.safe_load_all(render_k8s.render_secrets(values))
        if d
    }
    cfg = rendered[("ConfigMap", "copilot-config")]["data"]
    assert cfg["GITHUB_MCP_WRITE_URL"] == "http://github-mcp-writer:8083/"
    assert cfg["MCP_SERVICENOW_URL"] == "http://servicenow-mcp:8005/mcp"
    secret = rendered[("Secret", "copilot-secrets")]["stringData"]
    assert secret["API_TOKEN"] == values["API_TOKEN"]
    assert "API_TOKEN" not in cfg  # a secret stays out of the ConfigMap
