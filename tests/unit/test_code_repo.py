from __future__ import annotations

import shutil

import pytest

from _lib import code_repo
from _lib.code_repo import CodeRepo, PushNotConfirmed
from _lib.faults import BAD_DEPLOY_FILE, BAD_DEPLOY_MESSAGE
from _lib.paths import SAMPLE_PIPELINES

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="git not installed")


@pytest.fixture
def repo(tmp_path) -> CodeRepo:
    r = CodeRepo(path=tmp_path / "pipeline-monorepo", mode="local")
    r.ensure()
    return r


def test_ensure_imports_sample_pipelines_and_tags_healthy(repo):
    assert repo.is_healthy()
    assert (repo.path / "sales_forecast" / "feature_builder.py").exists()
    assert not list(repo.path.rglob("__pycache__"))
    assert repo.git("tag", "--list", code_repo.HEALTHY_TAG) == code_repo.HEALTHY_TAG
    repo.ensure()  # idempotent
    assert int(repo.git("rev-list", "--count", "HEAD")) == 1


def test_bad_deploy_then_restore(repo):
    source_before = (SAMPLE_PIPELINES / BAD_DEPLOY_FILE).read_bytes()
    sha = repo.push_bad_deploy()
    assert not repo.is_healthy()
    assert repo.git("log", "-1", "--format=%s", sha) == BAD_DEPLOY_MESSAGE
    assert "unit_qty" in (repo.path / BAD_DEPLOY_FILE).read_text(encoding="utf-8")
    changed = repo.git("show", "--name-only", "--format=", sha).splitlines()
    assert changed == [BAD_DEPLOY_FILE]

    revert = repo.restore_healthy()
    assert revert and repo.is_healthy()
    assert int(repo.git("rev-list", "--count", "HEAD")) == 3, "history is never rewritten"
    assert repo.restore_healthy() is None, "second restore is a no-op"
    assert (SAMPLE_PIPELINES / BAD_DEPLOY_FILE).read_bytes() == source_before


def test_github_mode_refuses_unconfirmed_push(tmp_path, monkeypatch):
    r = CodeRepo(path=tmp_path / "gh", mode="github", remote_url="https://example.invalid/x.git")
    monkeypatch.setattr(r, "ensure", lambda: None)
    with pytest.raises(PushNotConfirmed):
        r._push(confirm_push=False)
