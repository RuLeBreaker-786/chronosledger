"""Tiny storage abstraction so the exact same pipeline code runs on S3 (Lambda) and on a local folder.

Partitioned tables are written as ONE deterministic file per partition:
    <prefix>/<table>/purchase_year=YYYY/purchase_month=M/part-0.parquet
Re-writing a partition replaces that single object atomically, which is what makes the
pipeline idempotent without needing a table format like Iceberg/Delta.
"""
from __future__ import annotations

import io
import os
import re
import shutil
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from . import config

_PART_RE = re.compile(r"purchase_year=(\d+)/purchase_month=(\d+)/")


class Storage:
    """Interface. Keys are always '/'-separated relative paths, e.g. 'silver/orders/...'."""

    def read_bytes(self, key: str) -> bytes: ...
    def write_bytes(self, key: str, data: bytes) -> None: ...
    def delete(self, key: str) -> None: ...
    def list(self, prefix: str) -> list[str]: ...
    def exists(self, key: str) -> bool: ...

    # ---------- parquet helpers (shared by both backends) ----------
    def read_parquet(self, key: str, columns=None) -> pd.DataFrame:
        return pq.read_table(io.BytesIO(self.read_bytes(key)), columns=columns).to_pandas()

    def write_parquet(self, key: str, df: pd.DataFrame) -> None:
        table = pa.Table.from_pandas(df.reset_index(drop=True), preserve_index=False)
        # Stable physical types for Athena/Glue: an all-NULL column must still be a string, and
        # pandas' pyarrow-backed 'large_string' is normalised to plain 'string'.
        fixed = pa.schema([
            f.with_type(pa.string()) if (pa.types.is_null(f.type) or pa.types.is_large_string(f.type)) else f
            for f in table.schema
        ])
        table = table.cast(fixed)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy",
                       coerce_timestamps="ms", allow_truncated_timestamps=True)
        self.write_bytes(key, buf.getvalue())

    # ---------- partitioned-table helpers ----------
    @staticmethod
    def part_key(layer: str, table: str, part: tuple[int, int]) -> str:
        y, m = part
        return f"{layer}/{table}/purchase_year={y}/purchase_month={m}/part-0.parquet"

    def list_partitions(self, layer: str, table: str) -> list[tuple[int, int]]:
        parts = set()
        for k in self.list(f"{layer}/{table}/"):
            mt = _PART_RE.search(k)
            if mt and k.endswith(".parquet"):
                parts.add((int(mt.group(1)), int(mt.group(2))))
        return sorted(parts)

    def read_partition(self, layer: str, table: str, part, columns=None) -> pd.DataFrame | None:
        key = self.part_key(layer, table, part)
        if not self.exists(key):
            return None
        return self.read_parquet(key, columns=columns)

    def write_partition(self, layer: str, table: str, part, df: pd.DataFrame) -> None:
        key = self.part_key(layer, table, part)
        df = df.drop(columns=[c for c in config.PART_COLS if c in df.columns])
        if df.empty:
            if self.exists(key):
                self.delete(key)
            return
        self.write_parquet(key, df)

    def read_table(self, layer: str, table: str, columns=None, parts=None) -> pd.DataFrame:
        """Read many partitions (in parallel) and add the partition columns back from the path."""
        parts = self.list_partitions(layer, table) if parts is None else parts

        def _one(p):
            df = self.read_partition(layer, table, p, columns=columns)
            if df is None:
                return None
            df["purchase_year"], df["purchase_month"] = p
            return df

        with ThreadPoolExecutor(max_workers=16) as ex:
            frames = [f for f in ex.map(_one, parts) if f is not None]
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)


class LocalStorage(Storage):
    def __init__(self, root: str):
        self.root = os.path.abspath(root)

    def _p(self, key):
        return os.path.join(self.root, *key.split("/"))

    def read_bytes(self, key):
        with open(self._p(key), "rb") as f:
            return f.read()

    def write_bytes(self, key, data):
        path = self._p(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)  # atomic, like an S3 PUT

    def delete(self, key):
        if os.path.exists(self._p(key)):
            os.remove(self._p(key))

    def exists(self, key):
        return os.path.exists(self._p(key))

    def list(self, prefix):
        base = self._p(prefix.rstrip("/"))
        out = []
        if not os.path.isdir(base):
            return out
        for dirpath, _, files in os.walk(base):
            for fn in files:
                full = os.path.join(dirpath, fn)
                out.append(os.path.relpath(full, self.root).replace(os.sep, "/"))
        return sorted(out)

    def wipe(self):
        shutil.rmtree(self.root, ignore_errors=True)


class S3Storage(Storage):
    """Credentials come from the Lambda execution role (or your local AWS profile). Nothing hardcoded."""

    def __init__(self, bucket: str, client=None):
        import boto3
        from botocore.config import Config

        self.bucket = bucket
        self.s3 = client or boto3.client("s3", config=Config(max_pool_connections=32,
                                                              retries={"mode": "standard"}))

    def read_bytes(self, key):
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def write_bytes(self, key, data):
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def delete(self, key):
        self.s3.delete_object(Bucket=self.bucket, Key=key)

    def exists(self, key):
        # LIST (not HEAD) so a missing key is a clean "False" under a prefix-scoped s3:ListBucket policy
        resp = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=key, MaxKeys=1)
        return any(o["Key"] == key for o in resp.get("Contents", []))

    def list(self, prefix):
        out = []
        for page in self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            out.extend(o["Key"] for o in page.get("Contents", []))
        return out
