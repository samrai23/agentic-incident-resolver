"""Shared fixtures. No test here needs a cluster or the network unless marked `cluster`."""

from __future__ import annotations

import os
import socket
from datetime import date
from pathlib import Path

import pytest

from _lib.marts import LocalMartStore, SeedParams, seed_all

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures"
FIXED_AS_OF = "2026-11-16"


def pytest_collection_modifyitems(config, items):
    if os.environ.get("RUN_CLUSTER_TESTS") == "1":
        return
    skip = pytest.mark.skip(
        reason="cluster test: set RUN_CLUSTER_TESTS=1 with a running kind cluster"
    )
    for item in items:
        if "cluster" in item.keywords:
            item.add_marker(skip)


@pytest.fixture(autouse=True)
def _isolated_settings(request, monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """Unit tests never read the developer's .env (it may point at real services)."""
    if request.node.get_closest_marker("cluster"):
        yield
        return
    from pipeline.settings import get_settings

    monkeypatch.setenv("INCIDENT_COPILOT_ENV_FILE", str(tmp_path / "no-such.env"))
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


# Ports the kind cluster publishes on localhost (k8s/kind-cluster.yaml).
CLUSTER_PORTS = frozenset({2746, 8333, 9000, 9100, 12000, 16443})


class NetworkBlocked(AssertionError):
    """Not an OSError on purpose: the code under test must not swallow it as "unavailable"."""


@pytest.fixture(autouse=True)
def _no_live_services(request, monkeypatch: pytest.MonkeyPatch):
    """Unit tests may use throwaway loopback servers, never the internet or the cluster."""
    if request.node.get_closest_marker("cluster"):
        return
    real_connect = socket.socket.connect

    def connect(self, address):
        if self.family in (socket.AF_INET, socket.AF_INET6):
            host, port = address[0], address[1]
            if host not in ("127.0.0.1", "::1", "localhost") or port in CLUSTER_PORTS:
                raise NetworkBlocked(f"unit test tried to reach {host}:{port}")
        return real_connect(self, address)

    monkeypatch.setattr(socket.socket, "connect", connect)


@pytest.fixture
def seed_params() -> SeedParams:
    return SeedParams(as_of=FIXED_AS_OF, seed=42)


@pytest.fixture
def mart_dir(tmp_path: Path, seed_params: SeedParams) -> Path:
    """Healthy marts for both clients in a temp directory."""
    root = tmp_path / "marts"
    seed_all(LocalMartStore(root), seed_params, ["freshmart", "urbancart"])
    return root


@pytest.fixture
def pipeline_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mart_dir: Path):
    """Point the sample pipelines at local marts/work dirs; returns a setter for CLIENT."""
    work = tmp_path / "work"
    monkeypatch.setenv("MARTS_BASE", str(mart_dir))
    monkeypatch.setenv("WORK_BASE", str(work))
    monkeypatch.delenv("S3_ENDPOINT", raising=False)

    def use(client: str) -> Path:
        monkeypatch.setenv("CLIENT", client)
        return mart_dir

    return use


# --------------------------------------------------------------------------- phase 4
@pytest.fixture(scope="session")
def kb_history(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The default synthetic history (seed 42, 120 incidents, as of 2026-11-16) with its
    archived logs, ground truth and the rendered weekly PDF."""
    from _lib.history import HistoryGenerator, write_outputs
    from pipeline.knowledge.report_pdf import render

    out = tmp_path_factory.mktemp("kb-history")
    write_outputs(HistoryGenerator(42, date(2026, 11, 16)).generate(120), out, 42)
    render(out / "servicenow_export.csv", out / "report.pdf")
    return out
