"""Repository paths used by the scripts."""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SAMPLE_PIPELINES = ROOT / "sample-pipelines"
DATA = ROOT / "data"
GENERATED = DATA / "generated"
RUNS = DATA / "runs"
INJECTED_LOG = RUNS / "injected.jsonl"
LOCAL_CODE_REPO = DATA / "pipeline-monorepo"
