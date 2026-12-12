"""Deterministic healthy marts and a small store abstraction (S3 or local directory).

Layout: ``<bucket or dir>/<client>/<table>.parquet`` plus ``_seed.json`` recording the
parameters used, so ``reset`` and ``inject`` can regenerate the exact healthy tables.
"""

from __future__ import annotations

import io
import json
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Protocol

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

TABLES = ("transactions", "sku_catalog", "promotions")
N_STORES = 8
N_WEEKS = 52
SKUS_PER_STORE = 150
SKU_POOL = 400
PROMOS_PER_STORE = 5
SEED_FILE = "_seed.json"


@dataclass(frozen=True)
class SeedParams:
    as_of: str  # ISO date; the last full week ends before this date
    seed: int = 42

    def as_of_date(self) -> date:
        return date.fromisoformat(self.as_of)


def _client_rng(params: SeedParams, client: str, table: str) -> np.random.Generator:
    # Stable across Python runs (no hash randomisation): derive from bytes.
    salt = int.from_bytes(f"{client}/{table}".encode(), "little") % (2**32)
    return np.random.default_rng([params.seed, salt])


def store_ids(n: int = N_STORES) -> list[str]:
    return [f"S{i:03d}" for i in range(1, n + 1)]


def week_starts(as_of: date, n_weeks: int = N_WEEKS) -> list[date]:
    """Mondays of the last ``n_weeks`` complete weeks before ``as_of``."""
    this_monday = as_of - timedelta(days=as_of.weekday())
    last_full = this_monday - timedelta(days=7)
    return [last_full - timedelta(days=7 * i) for i in range(n_weeks - 1, -1, -1)]


def build_transactions(params: SeedParams, client: str) -> pd.DataFrame:
    rng = _client_rng(params, client, "transactions")
    weeks = week_starts(params.as_of_date())
    rows = []
    for s_idx, store in enumerate(store_ids()):
        base = 40_000 + 6_000 * s_idx + rng.normal(0, 2_000)
        price = 4.0 + 0.25 * s_idx
        for w_idx, wk in enumerate(weeks):
            season = 1 + 0.15 * np.sin(2 * np.pi * w_idx / 52)
            sales = round(float(base * season + rng.normal(0, 1_500)), 2)
            units = int(max(sales / price + rng.normal(0, 50), 1))
            rows.append((store, wk, sales, units))
    # week_start stays a datetime.date -> Parquet DATE (date32).
    return pd.DataFrame(rows, columns=["store_id", "week_start", "sales", "units"])


def build_sku_catalog(params: SeedParams, client: str) -> pd.DataFrame:
    rng = _client_rng(params, client, "sku_catalog")
    rows = []
    for store in store_ids():
        picks = np.sort(rng.choice(SKU_POOL, size=SKUS_PER_STORE, replace=False))
        rows.extend((f"SKU{p + 1:05d}", store) for p in picks)
    return pd.DataFrame(rows, columns=["sku_id", "store_id"])


def build_promotions(params: SeedParams, client: str) -> pd.DataFrame:
    rng = _client_rng(params, client, "promotions")
    rows = []
    n = 0
    for store in store_ids():
        for _ in range(PROMOS_PER_STORE):
            n += 1
            baseline = round(float(rng.uniform(2_000, 9_000)), 2)
            discount = float(rng.choice([5.0, 10.0, 15.0, 20.0, 25.0]))
            lift = 1 + discount / 100 * float(rng.uniform(0.8, 2.2))
            rows.append((f"PR{n:04d}", store, discount, round(baseline * lift, 2), baseline))
    return pd.DataFrame(
        rows, columns=["promo_id", "store_id", "discount_pct", "promo_sales", "baseline_sales"]
    )


BUILDERS = {
    "transactions": build_transactions,
    "sku_catalog": build_sku_catalog,
    "promotions": build_promotions,
}


def build_table(params: SeedParams, client: str, table: str) -> pd.DataFrame:
    return BUILDERS[table](params, client)


def to_parquet_bytes(df: pd.DataFrame) -> bytes:
    table = pa.Table.from_pandas(df, preserve_index=False)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


def from_parquet_bytes(data: bytes) -> pd.DataFrame:
    return pq.read_table(io.BytesIO(data)).to_pandas()


class MartStore(Protocol):
    def put(self, key: str, data: bytes) -> None: ...
    def get(self, key: str) -> bytes: ...
    def describe(self) -> str: ...


class LocalMartStore:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def put(self, key: str, data: bytes) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def get(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def describe(self) -> str:
        return str(self.root)


class S3MartStore:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, bucket: str = "marts"):
        import boto3
        from botocore.config import Config

        self.bucket = bucket
        self.endpoint = endpoint
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
        )

    def put(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def describe(self) -> str:
        return f"s3://{self.bucket} @ {self.endpoint}"


def table_key(client: str, table: str) -> str:
    return f"{client}/{table}.parquet"


def write_table(store: MartStore, client: str, table: str, df: pd.DataFrame) -> None:
    store.put(table_key(client, table), to_parquet_bytes(df))


def read_table(store: MartStore, client: str, table: str) -> pd.DataFrame:
    return from_parquet_bytes(store.get(table_key(client, table)))


def seed_all(store: MartStore, params: SeedParams, clients: list[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for client in clients:
        for table in TABLES:
            df = build_table(params, client, table)
            write_table(store, client, table, df)
            counts[f"{client}/{table}"] = len(df)
    store.put(SEED_FILE, json.dumps(asdict(params) | {"clients": clients}).encode())
    return counts


def load_seed_params(store: MartStore) -> tuple[SeedParams, list[str]]:
    raw = json.loads(store.get(SEED_FILE))
    return SeedParams(as_of=raw["as_of"], seed=int(raw["seed"])), list(raw["clients"])


def store_from_env(env: dict[str, str], local_dir: str | None = None) -> MartStore:
    if local_dir:
        return LocalMartStore(Path(local_dir))
    return S3MartStore(env["S3_ENDPOINT"], env["S3_ACCESS_KEY"], env["S3_SECRET_KEY"])
