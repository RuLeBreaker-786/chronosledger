"""Process ONE object that landed in bronze/: validate -> quarantine -> silver upsert -> gold refresh."""
from __future__ import annotations

import time

import pandas as pd

from . import config, gold, obs, silver
from .storage import Storage
from .validate import FileRejected, parse_key, read_csv, validate  # noqa: F401 (re-export)


def _quarantine_key(table: str, batch: str, source_key: str) -> str:
    fname = source_key.rsplit("/", 1)[-1].rsplit(".", 1)[0]
    # deterministic name => re-uploading the same file overwrites, never duplicates
    return f"{config.QUARANTINE}/source_table={table}/{batch}__{fname}.parquet"


def process_object(storage: Storage, key: str) -> dict:
    t0 = time.time()
    table, batch = parse_key(key)
    df = read_csv(storage.read_bytes(key), table)
    valid, bad = validate(df, table)
    run_ts = pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s")

    qkey = _quarantine_key(table, batch, key)
    if len(bad):
        bad.insert(0, "source_file", key)
        bad.insert(0, "batch_id", batch)
        bad["quarantined_at"] = run_ts
        storage.write_parquet(qkey, bad)
    elif storage.exists(qkey):
        storage.delete(qkey)

    omap = silver.load_order_map(storage)
    touched = set()
    if table == "orders":
        t, stats = silver.upsert(storage, table, valid, omap)
        touched |= t
        omap = silver.load_order_map(storage)
        for child in config.CHILD_TABLES:  # early-arriving children can now find their order
            touched |= silver.promote_unknown(storage, child, omap)
    else:
        touched |= silver.promote_unknown(storage, table, omap)
        t, stats = silver.upsert(storage, table, valid, omap)
        touched |= t

    gold_stats = gold.refresh(storage, touched, batch, run_ts)
    duration_ms = int((time.time() - t0) * 1000)

    result = {
        "source_key": key, "table": table, "batch_id": batch,
        "rows_read": len(df), "rows_quarantined": len(bad), **stats,
        "silver_partitions_touched": len(touched), **gold_stats, "duration_ms": duration_ms,
    }
    obs.log("file_processed", **result)
    obs.metrics(
        {"Table": table},
        {"RowsIngested": len(df), "RowsValid": stats["rows_valid"], "RowsQuarantined": len(bad),
         "DuplicatesInFile": stats["duplicates_in_file"], "RowsInserted": stats["rows_inserted"],
         "RowsAlreadyPresent": stats["rows_already_present"], "BatchDurationMs": duration_ms},
        {"BatchDurationMs": "Milliseconds"},
    )
    return result
