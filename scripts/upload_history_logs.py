"""Put the synthetic history's archived step logs into S3 at their real archive keys.

    python scripts/upload_history_logs.py                  # data/generated/history_logs -> S3
    python scripts/upload_history_logs.py --dry-run

Keys are exactly what Argo's `archiveLogs` writes (`argo-wf-artifacts/<ns>/<Y>/<m>/<d>/
<workflow>/<pod>/main.log`), so the knowledge refresh enriches old incidents with the same
code that reads live failures.

Order matters: the archive rebuild numbers a step's retries by S3 LastModified. Logs are
uploaded in the order they were written (`_index.json`), and the retries of one step are
spaced more than a second apart, because S3 timestamps have one-second resolution.
Idempotent: objects whose content is already there (same MD5 ETag) are skipped.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from _lib.paths import GENERATED
from pipeline.clients.logstore import INDEX_FILE, parse_key
from pipeline.clients.objectstore import S3ObjectStore
from pipeline.settings import MissingSettings, load_settings

DEFAULT_DIR = GENERATED / "history_logs"
RETRY_SPACING_S = 1.1


def plan(base: Path, root: str) -> list[tuple[str, Path, datetime]]:
    """(key, file, written_at) for every step log, in the order the logs were written."""
    index_file = base / INDEX_FILE
    index = json.loads(index_file.read_text(encoding="utf-8")) if index_file.is_file() else {}
    out = []
    for path in sorted(base.rglob("main.log")):
        key = path.relative_to(base).as_posix()
        if parse_key(key, root) is None:
            continue
        written = index.get(key)
        ts = (
            datetime.fromisoformat(written)
            if written
            else datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
        )
        out.append((key, path, ts))
    return sorted(out, key=lambda t: (t[2], t[0]))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--dir", type=Path, default=DEFAULT_DIR)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    s = load_settings()
    if not args.dir.is_dir():
        print(f"{args.dir} not found: run `make data` first")
        return 2
    items = plan(args.dir, s.artifacts_root)
    if args.dry_run:
        print(f"would upload {len(items)} step logs to s3://{s.artifacts_bucket}/")
        return 0
    try:
        store = S3ObjectStore.from_settings(s, s.artifacts_bucket)
    except MissingSettings as exc:
        print(f"upload_history_logs: {exc}")
        return 2

    uploaded = skipped = 0
    last_put: dict[tuple[str, str], float] = {}  # (workflow, step) -> monotonic time
    for key, path, _ in items:
        data = path.read_bytes()
        if store.etag(key) == hashlib.md5(data).hexdigest():  # S3 ETag, not security
            skipped += 1
            continue
        obj = parse_key(key, s.artifacts_root)
        assert obj is not None
        step_id = (obj.workflow, obj.step)
        if step_id in last_put:
            wait = RETRY_SPACING_S - (time.monotonic() - last_put[step_id])
            if wait > 0:
                time.sleep(wait)
        store.put(key, data, "text/plain")
        last_put[step_id] = time.monotonic()
        uploaded += 1
    print(
        f"history logs -> s3://{s.artifacts_bucket}/: {uploaded} uploaded, "
        f"{skipped} already present ({len(items)} total)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
