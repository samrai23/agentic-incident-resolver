"""Archived step logs (Argo `archiveLogs`) in S3, and a local-directory twin for tests.

Argo writes every pod's main container log to

    s3://<bucket>/<root>/<namespace>/<Y>/<m>/<d>/<workflow>/<pod>/main.log

(the key format in the namespace's artifact repository; the date is the workflow's
creation date). Pod names are `<workflow>-<template>-<node hash>`, and our templates are
named after their steps, so the step can be read back from the key. That is what lets the
collector rebuild a failure after Argo has dropped the workflow from its API (TTL).
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol

from pydantic import BaseModel

from pipeline.settings import Settings

LOG_FILE = "main.log"
INDEX_FILE = "_index.json"
MAX_READ_BYTES = 2_000_000  # a step log larger than this is read from its tail only


class LogObject(BaseModel):
    key: str
    namespace: str
    workflow: str
    pod: str
    step: str
    last_modified: datetime
    size: int


def step_from_pod(pod: str, workflow: str) -> str:
    """`sales-forecast-x7k2p-train-model-1305269400` -> `train-model`."""
    rest = pod[len(workflow) + 1 :] if pod.startswith(workflow + "-") else pod
    return re.sub(r"-\d+$", "", rest)


def day_prefixes(root: str, namespace: str, around: date, window_days: int) -> list[str]:
    """Date folders to scan, nearest first (the incident date, then ±1, ±2, …)."""
    order = [0]
    for d in range(1, window_days + 1):
        order += [-d, d]
    return [
        f"{root}/{namespace}/{(around + timedelta(days=d)).strftime('%Y/%m/%d')}/" for d in order
    ]


def parse_key(key: str, root: str) -> LogObject | None:
    """Split an archive key into its parts; None if it isn't a step log."""
    parts = key.split("/")
    root_parts = root.strip("/").split("/")
    # root.. / ns / Y / m / d / workflow / pod / main.log
    if parts[: len(root_parts)] != root_parts or parts[-1] != LOG_FILE:
        return None
    tail = parts[len(root_parts) :]
    if len(tail) != 7:
        return None
    namespace, _, _, _, workflow, pod, _ = tail
    return LogObject(
        key=key,
        namespace=namespace,
        workflow=workflow,
        pod=pod,
        step=step_from_pod(pod, workflow),
        last_modified=datetime.min.replace(tzinfo=timezone.utc),
        size=0,
    )


class LogStore(Protocol):
    bucket: str
    root: str

    def list_logs(self, prefix: str) -> list[LogObject]: ...
    def read(self, key: str, max_bytes: int = MAX_READ_BYTES) -> str: ...


def find_workflow_logs(
    store: LogStore,
    namespace: str,
    workflow: str | None,
    around: date,
    window_days: int,
) -> list[LogObject]:
    """Step logs of `workflow` (or of every workflow when None) within ±window days.

    Ordered by creation time, so retries of one step appear as attempts 1, 2, 3.
    """
    found: dict[str, LogObject] = {}
    for prefix in day_prefixes(store.root, namespace, around, window_days):
        if workflow:
            prefix = f"{prefix}{workflow}/"
        for obj in store.list_logs(prefix):
            if workflow is None or obj.workflow == workflow:
                found[obj.key] = obj
        if workflow and found:
            break  # a workflow's logs all live under its creation date
    return sorted(found.values(), key=lambda o: (o.last_modified, o.key))


def tail_lines(text: str, tail: int | None) -> str:
    if tail is None or tail <= 0:
        return text
    return "\n".join(text.splitlines()[-tail:])


class S3LogStore:
    def __init__(self, client, bucket: str, root: str) -> None:  # boto3 S3 client
        self._s3 = client
        self.bucket = bucket
        self.root = root.strip("/")

    @classmethod
    def from_settings(cls, s: Settings) -> S3LogStore:
        import boto3  # heavy import, only when S3 is really used
        from botocore.config import Config

        s.require("S3 log store", "s3")
        client = boto3.client(
            "s3",
            endpoint_url=s.s3_endpoint,
            aws_access_key_id=s.s3_access_key,
            aws_secret_access_key=s.s3_secret_key.get_secret_value(),
            region_name="us-east-1",
            config=Config(retries={"max_attempts": 4, "mode": "standard"}, connect_timeout=5),
        )
        return cls(client, s.artifacts_bucket, s.artifacts_root)

    def list_logs(self, prefix: str) -> list[LogObject]:
        out: list[LogObject] = []
        paginator = self._s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                obj = parse_key(item["Key"], self.root)
                if obj is not None:
                    out.append(
                        obj.model_copy(
                            update={"last_modified": item["LastModified"], "size": item["Size"]}
                        )
                    )
        return out

    def read(self, key: str, max_bytes: int = MAX_READ_BYTES) -> str:
        head = self._s3.head_object(Bucket=self.bucket, Key=key)
        size = int(head.get("ContentLength", 0))
        kwargs = {"Bucket": self.bucket, "Key": key}
        if size > max_bytes:
            kwargs["Range"] = f"bytes={size - max_bytes}-"
        body = self._s3.get_object(**kwargs)["Body"].read()
        return body.decode("utf-8", errors="replace")


class LocalLogStore:
    """The same layout under a local directory (fixtures, offline runs)."""

    def __init__(self, base: Path, bucket: str = "argo-artifacts", root: str = "argo-wf-artifacts"):
        self.base = Path(base)
        self.bucket = bucket
        self.root = root.strip("/")
        # Optional `_index.json` (key -> ISO LastModified) keeps the real S3 timestamps, so
        # attempt order survives a git checkout, which resets file mtimes.
        index = self.base / INDEX_FILE
        self._index: dict[str, datetime] = {}
        if index.is_file():
            raw = json.loads(index.read_text(encoding="utf-8"))
            self._index = {k: datetime.fromisoformat(v) for k, v in raw.items()}

    def list_logs(self, prefix: str) -> list[LogObject]:
        folder = self.base / prefix
        start = folder if folder.is_dir() else folder.parent
        out: list[LogObject] = []
        if not start.is_dir():
            return out
        for path in sorted(start.rglob(LOG_FILE)):
            key = path.relative_to(self.base).as_posix()
            if not key.startswith(prefix):
                continue
            obj = parse_key(key, self.root)
            if obj is not None:
                stat = path.stat()
                modified = self._index.get(key) or datetime.fromtimestamp(
                    stat.st_mtime, tz=timezone.utc
                )
                out.append(obj.model_copy(update={"last_modified": modified, "size": stat.st_size}))
        return out

    def read(self, key: str, max_bytes: int = MAX_READ_BYTES) -> str:
        data = (self.base / key).read_bytes()
        return data[-max_bytes:].decode("utf-8", errors="replace")


def s3_uri(store: LogStore, key: str) -> str:
    return f"s3://{store.bucket}/{key}"
