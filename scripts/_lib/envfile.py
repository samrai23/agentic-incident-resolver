"""Tiny .env reader for scripts (no extra dependency).

Supports ``KEY=value``, optional quotes and trailing `` # comments``. Values already
present in the process environment win over the file.
"""

from __future__ import annotations

import os
from pathlib import Path

from _lib.paths import ROOT


def parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if value[:1] in {'"', "'"} and value.count(value[0]) >= 2:
            value = value[1 : value.index(value[0], 1)]
        elif value.startswith("#"):
            value = ""  # `KEY=   # comment`: an empty value with a comment
        else:
            hash_at = value.find(" #")
            if hash_at != -1:
                value = value[:hash_at]
            value = value.strip()
        values[key] = value
    return values


def load_env(path: Path | None = None) -> dict[str, str]:
    """Merge .env (or .env.example as fallback for defaults) under os.environ."""
    path = path or ROOT / ".env"
    merged = parse_env_file(ROOT / ".env.example")
    merged.update(parse_env_file(path))
    merged.update({k: v for k, v in os.environ.items() if k in merged or k.startswith("S3_")})
    return merged
