"""Phase 2 manifests: rendering from .env, security posture, the exit-handler event script."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import ClassVar

import pytest
import yaml

import render_k8s
from _lib.catalog import ALL_SCENARIO_KEYS, CLIENTS
from _lib.envfile import parse_env_file
from pipeline.models import ArgoWorkflowFailureEvent

ROOT = Path(__file__).resolve().parents[2]
PHASE2_FILES = [
    "k8s/serviceaccounts.yaml",
    "k8s/mocks.yaml",
    "k8s/poller.yaml",
    "k8s/secrets-template.yaml",
    "argo/eventbus.yaml",
    "argo/eventsource.yaml",
    "argo/sensor.yaml",
    "argo/workflow-template.yaml",
]


def docs(rel: str) -> list[dict]:
    return [d for d in yaml.safe_load_all((ROOT / rel).read_text(encoding="utf-8")) if d]


@pytest.mark.parametrize("rel", PHASE2_FILES)
def test_manifests_parse_and_leak_nothing(rel: str) -> None:
    text = (ROOT / rel).read_text(encoding="utf-8")
    assert docs(rel)
    for key in ALL_SCENARIO_KEYS:
        assert not re.search(rf"\b{re.escape(key)}\b", text), f"{key} leaked into {rel}"


def test_long_running_pods_are_hardened() -> None:
    for rel in ("k8s/mocks.yaml", "k8s/poller.yaml"):
        for d in docs(rel):
            if d["kind"] != "Deployment":
                continue
            pod = d["spec"]["template"]["spec"]
            assert pod["securityContext"]["runAsNonRoot"] is True
            for c in pod["containers"]:
                assert c["securityContext"]["readOnlyRootFilesystem"] is True
                assert c["securityContext"]["allowPrivilegeEscalation"] is False
                assert "limits" in c["resources"] and c.get("livenessProbe")
            assert d["spec"]["strategy"]["type"] == "Recreate"  # SQLite on an RWO volume


def test_poller_ships_scaled_to_zero_and_pipeline_has_deadline() -> None:
    [deploy] = [d for d in docs("k8s/poller.yaml") if d["kind"] == "Deployment"]
    assert deploy["spec"]["replicas"] == 0
    [tpl] = docs("argo/workflow-template.yaml")
    assert tpl["spec"]["activeDeadlineSeconds"] <= 3600
    # init (artifact loader) and main containers must share one non-root uid
    assert tpl["spec"]["securityContext"]["runAsUser"] == 10001
    assert tpl["spec"]["securityContext"]["runAsNonRoot"] is True
    templates = {t["name"]: t for t in tpl["spec"]["templates"]}
    assert list(templates) == [
        "pipeline",
        "investigate",
        "parse-inc",
        "fetch-context",
        "rag-retrieve",
        "score-route",
        "gemini-rca",
        "holmes-rca",
        "merge-fanout",
    ]
    main = [s[0]["name"] for s in templates["pipeline"]["steps"]]
    assert main == [
        "parse-inc",
        "fetch-context",
        "rag-retrieve",
        "score-route",
        "investigate",
        "merge-fanout",
    ]
    # the branch: two `when` steps in one group; the output artifact picks the one that ran
    [group] = templates["investigate"]["steps"]
    assert {s["name"]: s["when"] for s in group} == {
        "gemini-rca": "{{inputs.parameters.path}} == one_shot",
        "holmes-rca": "{{inputs.parameters.path}} == novel",
    }
    [rca] = templates["investigate"]["outputs"]["artifacts"]
    assert "steps['gemini-rca']" in rca["fromExpression"]
    merge_args = templates["pipeline"]["steps"][-1][0]["arguments"]["artifacts"]
    assert merge_args == [  # the diagnosis and the evidence it was made from
        {"name": "rca", "from": "{{steps.investigate.outputs.artifacts.rca}}"},
        {"name": "route", "from": "{{steps.score-route.outputs.artifacts.route}}"},
    ]
    llm_steps = {"gemini-rca", "holmes-rca"}  # a retry re-spends LLM budget: retry once only
    for name, t in templates.items():
        if "container" not in t:
            continue
        assert t["retryStrategy"]["limit"] == ("1" if name in llm_steps else "2")
        assert "exitCode) != 2" in t["retryStrategy"]["expression"]


def test_sensor_rbac_is_create_only_in_aiops() -> None:
    roles = {(d["kind"], d["metadata"]["name"]): d for d in docs("k8s/serviceaccounts.yaml")}
    submitter = roles[("Role", "pipeline-submitter")]
    assert submitter["metadata"]["namespace"] == "aiops"
    assert submitter["rules"] == [
        {"apiGroups": ["argoproj.io"], "resources": ["workflows"], "verbs": ["create", "get"]}
    ]
    reader = roles[("ClusterRole", "incident-copilot-reader")]
    verbs = {v for rule in reader["rules"] for v in rule["verbs"]}
    assert verbs <= {"get", "list", "watch"}  # cluster-wide access is read-only


# --------------------------------------------------------------------------- rendering
@pytest.fixture
def env_file(tmp_path) -> Path:
    path = tmp_path / ".env"
    path.write_text(
        "NEW_RELIC_MODE=mock\nWEBHOOK_SHARED_SECRET=change-me\nSERVICENOW_MODE=mock\n"
        "SERVICENOW_USER=\nSERVICENOW_PASSWORD=\nNEW_RELIC_LICENSE_KEY=\n",
        "utf-8",
    )
    return path


def test_mock_credentials_are_generated_once_and_persisted(env_file) -> None:
    first = render_k8s.resolve_values(parse_env_file(env_file), env_file)
    saved = parse_env_file(env_file)
    assert saved["WEBHOOK_SHARED_SECRET"] == first["WEBHOOK_SHARED_SECRET"] != "change-me"
    assert saved["MOCK_SERVICENOW_PASSWORD"] and saved["NEW_RELIC_LICENSE_KEY"].startswith("mock-")
    assert not saved.get("SERVICENOW_PASSWORD")  # the real login is never invented
    second = render_k8s.resolve_values(parse_env_file(env_file), env_file)
    assert second["WEBHOOK_SHARED_SECRET"] == first["WEBHOOK_SHARED_SECRET"]  # stable


def test_real_mode_never_invents_credentials(env_file) -> None:
    with pytest.raises(render_k8s.RenderError, match="NEW_RELIC_LICENSE_KEY"):
        render_k8s.resolve_values({"NEW_RELIC_MODE": "real"}, env_file)


def test_rendered_secrets_cover_every_namespace(env_file) -> None:
    values = render_k8s.resolve_values({"WEBHOOK_SHARED_SECRET": 'we"ird: #secret'}, env_file)
    rendered = list(yaml.safe_load_all(render_k8s.render_secrets(values)))
    by_ns = {(d["metadata"]["namespace"], d["metadata"]["name"]): d for d in rendered if d}
    assert by_ns[("aiops", "copilot-secrets")]["stringData"]["WEBHOOK_SHARED_SECRET"] == (
        'we"ird: #secret'  # quoting survives YAML
    )
    for client in CLIENTS.values():
        cm = by_ns[(client.namespace, "incident-monitoring")]["data"]
        assert cm["TEAM"] == client.team
        assert cm["NR_EVENT_URL"].endswith("/v1/accounts/0/events")
        assert by_ns[(client.namespace, "newrelic-license")]["stringData"]["license-key"]


def test_rendered_sensor_matches_only_the_exact_secret(env_file) -> None:
    secret = "a.b+c-d_e"
    values = render_k8s.resolve_values({"WEBHOOK_SHARED_SECRET": secret}, env_file)
    sensor = next(
        d for d in yaml.safe_load_all(render_k8s.render_sensor(values)) if d["kind"] == "Sensor"
    )
    [pattern] = next(
        f["value"]
        for f in sensor["spec"]["dependencies"][0]["filters"]["data"]
        if f["path"] == "header.X-Webhook-Secret.0"
    )
    rx = re.compile(pattern)  # Python re agrees with RE2 on these escapes
    assert rx.match(secret)
    for wrong in ("aXb+c-d_e", secret + "x", "x" + secret, ""):
        assert not rx.match(wrong)


# --------------------------------------------------------------------------- exit handler
class _Recorder(BaseHTTPRequestHandler):
    received: ClassVar[list[tuple[dict, bytes]]] = []

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        _Recorder.received.append((dict(self.headers), body))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"success":true}')

    def log_message(self, *args) -> None:
        pass


@pytest.mark.parametrize("pipeline", ["sales-forecast", "promo-uplift"])
def test_push_failure_event_script_sends_the_spec_event(pipeline: str) -> None:
    [tpl] = docs(f"argo/pipelines/{pipeline}.yaml")
    templates = {t["name"]: t for t in tpl["spec"]["templates"]}
    handler = templates["exit-handler"]["steps"]
    assert [g[0]["name"] for g in handler] == ["record-failure", "push-failure-event"]
    assert all(g[0]["when"] == "{{workflow.status}} != Succeeded" for g in handler)
    push = templates["push-failure-event"]
    assert int(push["retryStrategy"]["limit"]) >= 3
    env_vars = {e["name"]: e for e in push["script"]["env"]}
    assert env_vars["PIPELINE"]["value"] == pipeline
    assert env_vars["NR_LICENSE_KEY"]["valueFrom"]["secretKeyRef"]["name"] == "newrelic-license"

    _Recorder.received = []
    server = HTTPServer(("127.0.0.1", 0), _Recorder)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        env = os.environ | {
            "WORKFLOW_NAME": f"{pipeline}-x7k2p",
            "NAMESPACE": "pl-freshmart-ns",
            "CLIENT": "freshmart",
            "PIPELINE": pipeline,
            "TEAM": "forecasting",
            "WORKFLOW_STATUS": "Failed",
            "FINAL_MESSAGE": "step [step] Failed: Error (exit code 1)",
            "NR_EVENT_URL": f"http://127.0.0.1:{server.server_port}/v1/accounts/0/events",
            "NR_LICENSE_KEY": "lic",
        }
        result = subprocess.run(
            [sys.executable, "-c", push["script"]["source"]],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        server.shutdown()
    assert result.returncode == 0, result.stderr
    [(headers, body)] = _Recorder.received
    assert headers["Api-Key"] == "lic"
    [event] = json.loads(body)
    parsed = ArgoWorkflowFailureEvent.model_validate(event)
    assert parsed.workflow_name == f"{pipeline}-x7k2p" and parsed.team == "forecasting"
    assert parsed.pipeline == pipeline


def test_push_failure_event_fails_loudly_on_rejection() -> None:
    [tpl] = docs("argo/pipelines/sales-forecast.yaml")
    push = next(t for t in tpl["spec"]["templates"] if t["name"] == "push-failure-event")

    class Reject(_Recorder):
        def do_POST(self) -> None:
            self.rfile.read(int(self.headers["Content-Length"]))
            self.send_response(403)
            self.end_headers()
            self.wfile.write(b"invalid license key")

    server = HTTPServer(("127.0.0.1", 0), Reject)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        result = subprocess.run(
            [sys.executable, "-c", push["script"]["source"]],
            env=os.environ
            | {
                "WORKFLOW_NAME": "w",
                "NAMESPACE": "n",
                "NR_EVENT_URL": f"http://127.0.0.1:{server.server_port}/x",
                "NR_LICENSE_KEY": "bad",
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
    finally:
        server.shutdown()
    assert result.returncode != 0 and "HTTP 403" in result.stderr  # so Argo retries it


def test_api_key_reaches_pods_only_for_a_real_instance(env_file) -> None:
    base = {"SERVICENOW_AUTH": "apikey", "SERVICENOW_API_KEY": "k-123"}
    mock = render_k8s.resolve_values(base, env_file)
    assert mock["SERVICENOW_AUTH"] == "basic" and mock["CLUSTER_SERVICENOW_API_KEY"] == ""
    pdi = {"SERVICENOW_MODE": "pdi", "SERVICENOW_INSTANCE_URL": "https://dev0.example"}
    real = render_k8s.resolve_values(base | pdi, env_file)
    assert real["SERVICENOW_AUTH"] == "apikey" and real["CLUSTER_SERVICENOW_API_KEY"] == "k-123"
    docs = {
        (d["metadata"]["namespace"], d["metadata"]["name"]): d
        for d in yaml.safe_load_all(render_k8s.render_secrets(real))
        if d
    }
    for key in (("aiops", "copilot-secrets"), ("monitoring", "mock-newrelic-secrets")):
        assert docs[key]["stringData"]["SERVICENOW_API_KEY"] == "k-123"
    with pytest.raises(render_k8s.RenderError, match="SERVICENOW_API_KEY"):
        render_k8s.resolve_values({"SERVICENOW_AUTH": "apikey"} | pdi, env_file)


def test_oauth_client_reaches_pods_only_in_oauth_mode(env_file) -> None:
    pdi = {"SERVICENOW_MODE": "pdi", "SERVICENOW_INSTANCE_URL": "https://dev0.example"}
    oauth = pdi | {
        "SERVICENOW_AUTH": "oauth",
        "SERVICENOW_USER": "copilot",
        "SERVICENOW_PASSWORD": "pw",
        "SERVICENOW_CLIENT_ID": "cid",
        "SERVICENOW_CLIENT_SECRET": "cs",
        "SERVICENOW_API_KEY": "unused",
    }
    v = render_k8s.resolve_values(oauth, env_file)
    assert v["SERVICENOW_AUTH"] == "oauth" and v["CLUSTER_SERVICENOW_CLIENT_SECRET"] == "cs"
    assert v["CLUSTER_SERVICENOW_API_KEY"] == ""  # only what the mode uses
    with pytest.raises(render_k8s.RenderError, match="SERVICENOW_CLIENT_SECRET"):
        render_k8s.resolve_values(
            {k: x for k, x in oauth.items() if k != "SERVICENOW_CLIENT_SECRET"}, env_file
        )
