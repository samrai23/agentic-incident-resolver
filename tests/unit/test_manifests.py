"""Static checks of the Kubernetes / Argo manifests against BUILD_SPEC section 8."""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest
import yaml

from _lib.catalog import ALL_SCENARIO_KEYS, PIPELINES

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra"
KEY_FORMAT = (
    "argo-wf-artifacts/{{workflow.namespace}}/{{workflow.creationTimestamp.Y}}/"
    "{{workflow.creationTimestamp.m}}/{{workflow.creationTimestamp.d}}/{{workflow.name}}/{{pod.name}}"
)


def _docs(path: Path) -> list[dict]:
    return [d for d in yaml.safe_load_all(path.read_text(encoding="utf-8")) if d]


def test_every_manifest_parses():
    files = list(INFRA.rglob("*.yaml"))
    assert files
    for f in files:
        _docs(f)


def test_kind_port_mappings():
    cfg = _docs(INFRA / "kind-cluster.yaml")[0]
    assert cfg["name"] == "incident-copilot"
    ports = {m["hostPort"]: m["containerPort"] for m in cfg["nodes"][0]["extraPortMappings"]}
    assert set(ports) == {2746, 8333, 9000, 9100, 12000}
    assert ports[2746] == 32746
    assert all(30000 <= p <= 32767 for p in ports.values())
    assert "@sha256:" in cfg["nodes"][0]["image"]


@pytest.mark.parametrize("name", sorted(PIPELINES))
def test_workflow_template_shape(name):
    wt = _docs(INFRA / "argo" / "workflow-templates" / f"{name}.yaml")[0]
    spec = wt["spec"]
    assert wt["kind"] == "WorkflowTemplate" and wt["metadata"]["name"] == name
    assert spec["archiveLogs"] is True
    assert spec["ttlStrategy"]["secondsAfterCompletion"] == 259200
    assert spec["podGC"]["strategy"] == "OnPodSuccess"
    assert spec["onExit"] == "exit-handler"
    templates = {t["name"]: t for t in spec["templates"]}
    steps = [s[0] for s in templates["main"]["steps"]]
    # One template per step, named after the step, in pipeline order.
    assert [s["name"] for s in steps] == list(PIPELINES[name].steps)
    assert all(s["name"] == s["template"] for s in steps)
    for step in PIPELINES[name].steps:
        c = templates[step]["container"]
        assert c["image"] == "pipelines:dev"
        assert (
            c["command"][-1]
            == f"/code/{PIPELINES[name].package}/{PIPELINES[name].step_files[step]}"
        )
        assert c["resources"]["limits"]["memory"]
    rec = templates["record-failure"]
    out = rec["outputs"]["parameters"][0]
    assert out["globalName"] == "FINAL_MESSAGE"
    handler = templates["exit-handler"]["steps"][0][0]
    assert handler["when"] == "{{workflow.status}} != Succeeded"
    assert handler["arguments"]["parameters"][0]["value"] == "{{workflow.failures}}"


def test_publish_results_retries_twice():
    wt = _docs(INFRA / "argo" / "workflow-templates" / "promo-uplift.yaml")[0]
    t = next(t for t in wt["spec"]["templates"] if t["name"] == "publish-results")
    assert t["retryStrategy"]["limit"] == "2"


def test_artifact_repository_key_format():
    docs = _docs(INFRA / "k8s" / "client-namespace.template.yaml")
    cm = next(d for d in docs if d["kind"] == "ConfigMap")
    key = cm["metadata"]["annotations"]["workflows.argoproj.io/default-artifact-repository"]
    repo = yaml.safe_load(cm["data"][key])
    assert repo["s3"]["keyFormat"] == KEY_FORMAT
    assert repo["s3"]["bucket"] == "argo-artifacts"
    role = next(d for d in docs if d["kind"] == "Role")
    assert role["rules"][0]["resources"] == ["workflowtaskresults"]


def test_buckets_job_creates_all_buckets():
    job = _docs(INFRA / "k8s" / "buckets-job.yaml")[0]
    script = job["spec"]["template"]["spec"]["containers"][0]["args"][0]
    for b in ("argo-artifacts", "marts", "investigations", "knowledge-base"):
        assert b in script


def test_no_scenario_names_in_workflow_definitions():
    for f in (INFRA / "argo").rglob("*.yaml"):
        text = f.read_text(encoding="utf-8")
        for key in ALL_SCENARIO_KEYS:
            assert not re.search(rf"(?<![A-Za-z0-9_]){key}(?![A-Za-z0-9_])", text, re.I), (f, key)


@pytest.mark.parametrize("name", sorted(PIPELINES))
@pytest.mark.parametrize("encodings", [1, 2])
def test_record_failure_script_builds_final_message(name, encodings, tmp_path, monkeypatch):
    """Argo v4 may hand {{workflow.failures}} over JSON-encoded twice; both must work."""
    import json
    import subprocess
    import sys

    wt = _docs(INFRA / "argo" / "workflow-templates" / f"{name}.yaml")[0]
    source = next(t for t in wt["spec"]["templates"] if t["name"] == "record-failure")["script"][
        "source"
    ]
    failures = [
        {
            "displayName": "train-model",
            "templateName": "train-model",
            "phase": "Failed",
            "message": "OOMKilled (exit code 137)",
        },
    ]
    payload = failures
    for _ in range(encodings):
        payload = json.dumps(payload)
    script = source.replace("/tmp/final_message.txt", (tmp_path / "fm.txt").as_posix())
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env={**os.environ, "FAILURES": payload, "WF_STATUS": "Failed"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert (tmp_path / "fm.txt").read_text() == (
        "train-model [train-model] Failed: OOMKilled (exit code 137)"
    )
