"""Thin kubectl wrappers used by inject/reset (no Python Kubernetes client needed)."""

from __future__ import annotations

import shutil
import subprocess

KUBE_CONTEXT = "kind-incident-copilot"


def kubectl(*args: str, check: bool = True, capture: bool = True) -> str:
    if shutil.which("kubectl") is None:
        raise RuntimeError("kubectl not found on PATH (see docs/setup-windows.md)")
    cmd = ["kubectl", "--context", KUBE_CONTEXT, *args]
    proc = subprocess.run(cmd, check=False, capture_output=capture, text=True)
    if check and proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {(proc.stderr or '').strip()}")
    return proc.stdout or ""


def scale(namespace: str, deployment: str, replicas: int, wait: bool = True) -> None:
    kubectl("-n", namespace, "scale", f"deployment/{deployment}", f"--replicas={replicas}")
    if wait and replicas > 0:
        kubectl("-n", namespace, "rollout", "status", f"deployment/{deployment}", "--timeout=180s")
    elif wait:
        kubectl(
            "-n",
            namespace,
            "wait",
            "--for=delete",
            "pod",
            "-l",
            f"app={deployment}",
            "--timeout=120s",
            check=False,
        )
