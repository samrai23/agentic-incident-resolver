"""Plain object storage for the knowledge base (`knowledge-base` bucket) and the
investigation archive (`investigations` bucket): S3 in the cluster, a local directory
offline. Same keys either way.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Protocol

from pipeline.settings import Settings


class ObjectStore(Protocol):
    bucket: str

    def get(self, key: str) -> bytes | None: ...
    def put(
        self, key: str, data: bytes, content_type: str = "application/octet-stream"
    ) -> None: ...
    def list(self, prefix: str) -> list[str]: ...
    def etag(self, key: str) -> str | None: ...
    def uri(self, key: str) -> str: ...


def make_s3_client(s: Settings):
    """boto3 S3 client for SeaweedFS (or any S3 endpoint) with bounded retries."""
    import boto3  # heavy import, only when S3 is really used
    from botocore.config import Config

    s.require("S3", "s3")
    return boto3.client(
        "s3",
        endpoint_url=s.s3_endpoint,
        aws_access_key_id=s.s3_access_key,
        aws_secret_access_key=s.s3_secret_key.get_secret_value(),
        region_name="us-east-1",
        config=Config(
            retries={"max_attempts": 4, "mode": "standard"}, connect_timeout=5, read_timeout=60
        ),
    )


class S3ObjectStore:
    def __init__(self, client, bucket: str) -> None:
        self._s3 = client
        self.bucket = bucket

    @classmethod
    def from_settings(cls, s: Settings, bucket: str) -> S3ObjectStore:
        return cls(make_s3_client(s), bucket)

    def _missing(self, exc: Exception) -> bool:
        code = getattr(exc, "response", {}).get("Error", {}).get("Code", "")
        return code in {"NoSuchKey", "404", "NotFound"}

    def get(self, key: str) -> bytes | None:
        try:
            return self._s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except Exception as exc:
            if self._missing(exc):
                return None
            raise

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        self._s3.put_object(Bucket=self.bucket, Key=key, Body=data, ContentType=content_type)

    def list(self, prefix: str) -> list[str]:
        keys: list[str] = []
        for page in self._s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        ):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return sorted(keys)

    def etag(self, key: str) -> str | None:
        try:
            return str(self._s3.head_object(Bucket=self.bucket, Key=key)["ETag"]).strip('"')
        except Exception as exc:
            if self._missing(exc):
                return None
            raise

    def uri(self, key: str) -> str:
        return f"s3://{self.bucket}/{key}"


class LocalObjectStore:
    """`<base>/<key>` on disk; the bucket name is only used for display."""

    def __init__(self, base: Path, bucket: str = "local") -> None:
        self.base = Path(base)
        self.bucket = bucket

    def _path(self, key: str) -> Path:
        if ".." in Path(key).parts or key.startswith("/"):
            raise ValueError(f"unsafe key: {key!r}")
        return self.base / key

    def get(self, key: str) -> bytes | None:
        path = self._path(key)
        return path.read_bytes() if path.is_file() else None

    def put(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)  # atomic: readers never see half a file

    def list(self, prefix: str) -> list[str]:
        if not self.base.is_dir():
            return []
        keys = (p.relative_to(self.base).as_posix() for p in self.base.rglob("*") if p.is_file())
        return sorted(k for k in keys if k.startswith(prefix) and not k.endswith(".tmp"))

    def etag(self, key: str) -> str | None:
        data = self.get(key)
        return hashlib.md5(data).hexdigest() if data is not None else None

    def uri(self, key: str) -> str:
        return (self.base / key).as_posix()
