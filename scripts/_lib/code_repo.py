"""The `pipeline-monorepo` working copy that pipeline code is synced from.

* ``local`` mode (default): a git repo at data/pipeline-monorepo, initialised from
  sample-pipelines/ with tag ``healthy``. No network, nothing leaves the machine.
* ``github`` mode: a clone of branch ``GITHUB_PIPELINE_BRANCH`` of
  ``GITHUB_OWNER/GITHUB_PIPELINE_REPO``. When the pipelines share a repository with other
  code they live on a dedicated branch (e.g. ``pipelines``) so nothing here touches
  ``main``. ``bootstrap`` creates that branch once from sample-pipelines/. Pushing always
  needs explicit confirmation (``confirm_push=True``), only ever adds commits to that
  branch (bad deploy / revert), and never rewrites history.

The source directory sample-pipelines/ is never modified.
"""

from __future__ import annotations

import base64
import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

from _lib.faults import BAD_DEPLOY_FILE, BAD_DEPLOY_MESSAGE, apply_bad_deploy
from _lib.paths import DATA, LOCAL_CODE_REPO, SAMPLE_PIPELINES

HEALTHY_TAG = "healthy"
BOT_NAME = "pipeline-dev"
BOT_EMAIL = "pipeline-dev@example.com"
DEPLOY_AUTHOR = "Robin Vale <robin.vale@example.com>"  # fictional developer


class PushNotConfirmed(RuntimeError):
    pass


@dataclass
class CodeRepo:
    path: Path
    mode: str = "local"
    remote_url: str | None = None
    branch: str = "main"
    token: str | None = None  # GitHub PAT for clone/fetch/push; passed via env, never stored

    def _env(self) -> dict[str, str] | None:
        """git config injected through GIT_CONFIG_* env vars: the token never appears in
        a command line, a remote URL or .git/config."""
        if self.mode != "github" or not self.token:
            return None
        basic = base64.b64encode(f"x-access-token:{self.token}".encode()).decode()
        return {
            **os.environ,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
            "GIT_CONFIG_VALUE_0": f"AUTHORIZATION: basic {basic}",
            "GIT_CONFIG_KEY_1": "credential.helper",
            "GIT_CONFIG_VALUE_1": "",
        }

    @property
    def healthy_tag(self) -> str:
        """`healthy` locally; branch-scoped on GitHub, where tags are repository-wide."""
        return HEALTHY_TAG if self.mode == "local" else f"{self.branch}-{HEALTHY_TAG}"

    # ---- git helpers -----------------------------------------------------------
    def git(self, *args: str, check: bool = True) -> str:
        proc = subprocess.run(
            ["git", "-C", str(self.path), *args],
            capture_output=True,
            text=True,
            check=False,
            env=self._env(),
        )
        if check and proc.returncode != 0:
            raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
        return proc.stdout.strip()

    def head(self) -> str:
        return self.git("rev-parse", "HEAD")

    def _identity(self) -> None:
        self.git("config", "user.name", BOT_NAME)
        self.git("config", "user.email", BOT_EMAIL)
        self.git("config", "core.autocrlf", "false")

    # ---- lifecycle -------------------------------------------------------------
    def ensure(self) -> None:
        """Create (local) or clone/update (github) the working copy."""
        if self.mode == "github":
            if not (self.path / ".git").exists():
                if not self.remote_url:
                    raise RuntimeError("github mode needs GITHUB_OWNER and GITHUB_PIPELINE_REPO")
                self.path.parent.mkdir(parents=True, exist_ok=True)
                proc = subprocess.run(
                    ["git", "clone", "--branch", self.branch, "--single-branch",
                     self.remote_url, str(self.path)],
                    capture_output=True, text=True, check=False, env=self._env(),
                )  # fmt: skip
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"cannot clone branch {self.branch!r} of {self.remote_url}: "
                        f"{proc.stderr.strip()} (first time: `make code-bootstrap`)"
                    )
            self._identity()
            self.git("fetch", "--tags", "origin", self.branch)
            self.git("checkout", self.branch)
            self.git("reset", "--hard", f"origin/{self.branch}")
            return
        if (self.path / ".git").exists():
            return
        self.path.mkdir(parents=True, exist_ok=True)
        _copy_tree(SAMPLE_PIPELINES, self.path)
        self.git("init", "-b", "main")
        self._identity()
        self.git("add", "-A")
        self.git("commit", "-m", "chore: import sample pipelines")
        self.git("tag", "-f", self.healthy_tag)

    def bootstrap(self, confirm_push: bool = False) -> str:
        """GitHub mode, once: create the pipelines branch from sample-pipelines/ and push it.

        The branch starts as an orphan (no history shared with the rest of the repo), so
        its log is the pipelines' deploy history only. Refuses if the branch exists.
        """
        if self.mode != "github" or not self.remote_url:
            raise RuntimeError("bootstrap is for github mode (GITHUB_OWNER/GITHUB_PIPELINE_REPO)")
        remote = subprocess.run(
            ["git", "ls-remote", "--heads", self.remote_url, self.branch],
            capture_output=True, text=True, check=False, env=self._env(),
        )  # fmt: skip
        if remote.returncode != 0:
            raise RuntimeError(f"cannot reach {self.remote_url}: {remote.stderr.strip()}")
        if remote.stdout.strip():
            raise RuntimeError(f"branch {self.branch!r} already exists on {self.remote_url}")
        if not confirm_push:
            raise PushNotConfirmed(
                f"refusing to create branch {self.branch!r} on GitHub without --yes-push"
            )
        if self.path.exists():
            _rmtree(self.path)
        self.path.mkdir(parents=True)
        _copy_tree(SAMPLE_PIPELINES, self.path)
        self.git("init", "-b", self.branch)
        self._identity()
        self.git("add", "-A")
        self.git("commit", "-m", "chore: import sample pipelines")
        self.git("tag", "-f", self.healthy_tag)
        self.git("remote", "add", "origin", self.remote_url)
        self.git("push", "origin", f"HEAD:refs/heads/{self.branch}")
        self.git("push", "origin", f"refs/tags/{self.healthy_tag}")
        self.git("fetch", "origin", self.branch)
        self.git("branch", "--set-upstream-to", f"origin/{self.branch}")
        return self.head()

    def rebuild(self) -> None:
        """Local mode only: discard the working copy and re-import sample-pipelines/."""
        if self.mode != "local":
            raise RuntimeError("rebuild is only available in local mode")
        if self.path.exists():
            _rmtree(self.path)
        self.ensure()

    # ---- scenario 7 ------------------------------------------------------------
    def push_bad_deploy(self, confirm_push: bool = False) -> str:
        self.ensure()
        target = self.path / BAD_DEPLOY_FILE
        target.write_text(apply_bad_deploy(target.read_text(encoding="utf-8")), encoding="utf-8")
        self.git("add", BAD_DEPLOY_FILE)
        self.git("commit", f"--author={DEPLOY_AUTHOR}", "-m", BAD_DEPLOY_MESSAGE)
        sha = self.head()
        self._push(confirm_push)
        return sha

    def restore_healthy(self, confirm_push: bool = False) -> str | None:
        """Add a commit restoring the tree of tag `healthy` (no history rewrite)."""
        self.ensure()
        self.git("checkout", self.healthy_tag, "--", ".")
        # Files added after `healthy` must go too.
        added = self.git("diff", "--name-only", "--diff-filter=A", self.healthy_tag, "HEAD")
        for rel in filter(None, added.splitlines()):
            self.git("rm", "-q", "-f", "--", rel)
        self.git("add", "-A")
        if not self.git("status", "--porcelain"):
            return None
        self.git("commit", "-m", "revert: restore pipelines to the healthy release")
        sha = self.head()
        self._push(confirm_push)
        return sha

    def is_healthy(self) -> bool:
        """True when HEAD's tree equals the `healthy` tag's tree."""
        proc = subprocess.run(
            ["git", "-C", str(self.path), "diff", "--quiet", self.healthy_tag, "HEAD"], check=False
        )
        return proc.returncode == 0

    def _push(self, confirm_push: bool) -> None:
        if self.mode != "github":
            return
        if not confirm_push:
            raise PushNotConfirmed(
                "refusing to push to GitHub without confirmation (re-run with --yes-push)"
            )
        self.git("push", "origin", f"HEAD:refs/heads/{self.branch}")


def repo_from_env(env: dict[str, str]) -> CodeRepo:
    mode = env.get("CODE_REPO_MODE", "local") or "local"
    if mode == "github":
        owner = env.get("GITHUB_OWNER", "")
        name = env.get("GITHUB_PIPELINE_REPO", "pipeline-monorepo")
        branch = env.get("GITHUB_PIPELINE_BRANCH", "") or "main"
        url = f"https://github.com/{owner}/{name}.git" if owner else None
        return CodeRepo(
            path=DATA / "pipeline-monorepo-github",
            mode="github",
            remote_url=url,
            branch=branch,
            token=env.get("GITHUB_PERSONAL_ACCESS_TOKEN") or None,
        )
    return CodeRepo(path=LOCAL_CODE_REPO, mode="local")


def _copy_tree(src: Path, dst: Path) -> None:
    for item in src.rglob("*"):
        if "__pycache__" in item.parts or item.suffix == ".pyc":
            continue
        rel = item.relative_to(src)
        if item.is_dir():
            (dst / rel).mkdir(parents=True, exist_ok=True)
        else:
            (dst / rel).parent.mkdir(parents=True, exist_ok=True)
            # Normalise to LF so the repo matches .gitattributes regardless of checkout.
            (dst / rel).write_bytes(item.read_bytes().replace(b"\r\n", b"\n"))


def _rmtree(path: Path) -> None:
    """rmtree that also removes read-only files (git objects on Windows)."""
    import os
    import stat
    import sys

    def _force(func, p, _exc) -> None:
        os.chmod(p, stat.S_IWRITE)
        func(p)

    if sys.version_info >= (3, 12):
        shutil.rmtree(path, onexc=_force)
    else:  # pragma: no cover
        shutil.rmtree(path, onerror=_force)


def _cli(argv: list[str] | None = None) -> int:
    """python -m _lib.code_repo {ensure|rebuild|status}  (run with scripts/ on PYTHONPATH)"""
    import argparse

    from _lib.envfile import load_env

    ap = argparse.ArgumentParser(prog="code_repo")
    ap.add_argument("command", choices=["ensure", "rebuild", "status", "bootstrap"])
    ap.add_argument("--yes-push", action="store_true", help="allow pushing to GitHub")
    args = ap.parse_args(argv)
    repo = repo_from_env(load_env())
    if args.command == "bootstrap":
        sha = repo.bootstrap(confirm_push=args.yes_push)
        print(f"created {repo.branch} at {sha[:7]} on {repo.remote_url} (tag {repo.healthy_tag})")
        return 0
    if args.command == "rebuild":
        repo.rebuild()
    else:
        repo.ensure()
    # Machine-readable lines consumed by scripts/sync_code.sh
    print(f"CODE_DIR={repo.path.as_posix()}")
    print(f"CODE_SHA={repo.head()}")
    print(f"CODE_MODE={repo.mode}")
    print(f"CODE_HEALTHY={'yes' if repo.is_healthy() else 'no'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
