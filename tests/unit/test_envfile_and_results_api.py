from __future__ import annotations

from fastapi.testclient import TestClient

from _lib.envfile import parse_env_file
from mocks.results_api.app import app


def test_parse_env_file(tmp_path):
    f = tmp_path / ".env"
    f.write_text(
        "# comment\n"
        "LLM_MODEL=gemini/            # a Flash-Lite model\n"
        'QUOTED="a # not a comment"\n'
        "export S3_ENDPOINT=http://localhost:8333\n"
        "EMPTY=\n"
        "EMPTY_COMMENTED=   # optional, e.g. a Flash model\n"
        "not a pair\n",
        encoding="utf-8",
    )
    env = parse_env_file(f)
    assert env == {
        "LLM_MODEL": "gemini/",
        "QUOTED": "a # not a comment",
        "S3_ENDPOINT": "http://localhost:8333",
        "EMPTY": "",
        "EMPTY_COMMENTED": "",
    }
    from pipeline.settings import parse_env_file as settings_parser

    assert settings_parser(f) == env  # the package and the scripts agree


def test_env_example_has_every_spec_variable():
    from _lib.paths import ROOT

    env = parse_env_file(ROOT / ".env.example")
    for key in (
        "GEMINI_API_KEY",
        "LLM_MODEL",
        "LLM_RPM",
        "LLM_RPD",
        "NOVEL_PATH",
        "NEW_RELIC_MODE",
        "WEBHOOK_SHARED_SECRET",
        "SERVICENOW_MODE",
        "ARGO_BASE_URL",
        "S3_ENDPOINT",
        "EMBEDDING_MODEL",
        "ROUTER_THRESHOLD",
        "GITHUB_PIPELINE_REPO",
        "NOTIFIER",
        "PR_CONFIDENCE_THRESHOLD",
    ):
        assert key in env
    assert env["ROUTER_THRESHOLD"] == "0.9"  # calibrated by make eval on 2026-12-28
    assert env["GEMINI_API_KEY"] == "" and env["GITHUB_PERSONAL_ACCESS_TOKEN"] == ""


def test_results_api_roundtrip():
    client = TestClient(app)
    assert client.get("/healthz").json() == {"status": "ok"}
    r = client.post(
        "/results",
        json={"client": "urbancart", "pipeline": "promo-uplift", "summary": {"promotions": 40}},
    )
    assert r.status_code == 202 and r.json()["accepted"] is True
    assert client.get("/results").json()[-1]["client"] == "urbancart"
    assert client.post("/results", json={"client": "x"}).status_code == 422
