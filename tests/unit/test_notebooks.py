"""Every notebook runs top to bottom (offline, against captured failures)."""

from __future__ import annotations

from pathlib import Path

import nbformat
import pytest
from nbclient import NotebookClient

ROOT = Path(__file__).resolve().parents[2]
NOTEBOOKS = sorted((ROOT / "notebooks").glob("*.ipynb"))


def test_the_v3_notebooks_exist() -> None:
    assert {p.stem for p in NOTEBOOKS} >= {
        "aiops_dev_setup",
        "argo_failure_inspector",
        "log_explorer",
        "run_local",
    }


def test_notebooks_are_generated_from_the_script() -> None:
    import build_notebooks

    for name, cells in build_notebooks.NOTEBOOKS.items():
        committed = (ROOT / "notebooks" / f"{name}.ipynb").read_text(encoding="utf-8")
        assert committed == nbformat.writes(build_notebooks.build(name, cells)) + "\n", (
            f"notebooks/{name}.ipynb is stale: run python scripts/build_notebooks.py"
        )


@pytest.mark.parametrize("path", NOTEBOOKS, ids=lambda p: p.stem)
def test_notebook_executes(path: Path) -> None:
    nb = nbformat.read(path, as_version=4)
    NotebookClient(
        nb, timeout=180, kernel_name="python3", resources={"metadata": {"path": str(ROOT)}}
    ).execute()
    errors = [o for c in nb.cells for o in c.get("outputs", []) if o.get("output_type") == "error"]
    assert not errors
