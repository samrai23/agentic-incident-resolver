"""Artifact I/O shared by the triage steps: typed JSON in, typed JSON out.

Argo moves the files between steps (output artifact → S3 → input artifact), so each step
only ever sees local paths. Writes are atomic (temp file + rename): a step killed mid-write
never leaves a half-written artifact for Argo to upload.
"""

from __future__ import annotations

import argparse
import os
import tempfile
from pathlib import Path
from typing import TypeVar

from pydantic import BaseModel

M = TypeVar("M", bound=BaseModel)


def read_model(path: str | Path, model: type[M]) -> M:
    return model.model_validate_json(Path(path).read_text(encoding="utf-8"))


def write_model(path: str | Path, value: BaseModel) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(value.model_dump_json(indent=2))
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return target


def base_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--run-id",
        default=os.environ.get("RUN_ID", ""),
        help="triage run id (the workflow name); env RUN_ID",
    )
    parser.add_argument("--out", required=True, help="output artifact path")
    return parser
