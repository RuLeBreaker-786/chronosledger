"""Stage 2b: idempotent, partition-level upserts into silver/.

* Dedup by natural key inside the file AND against what is already in silver (keep latest).
* Only the partitions touched by the incoming rows are rewritten (incremental, cheap).
* Child rows whose order is not known yet go to the sentinel partition (0, 0) and are
  promoted to their real month as soon as the order arrives (handles out-of-order files).
"""
from __future__ import annotations

import pandas as pd

from . import config
from .storage import Storage

S = config.SILVER


def load_order_map(storage: Storage) -> pd.DataFrame:
    df = storage.read_table(S, "orders", columns=["order_id", "customer_id"])
    if df.empty:
        return pd.DataFrame(columns=["order_id", "customer_id", *config.PART_COLS])
    return df


def assign_partitions(df: pd.DataFrame, table: str, omap: pd.DataFrame) -> pd.DataFrame:
    df = df.drop(columns=[c for c in config.PART_COLS if c in df.columns])
    if table == "orders":
        ts = pd.to_datetime(df["order_purchase_timestamp"])
        return df.assign(purchase_year=ts.dt.year.astype(int), purchase_month=ts.dt.month.astype(int))
    join_col = "customer_id" if table == "customers" else "order_id"
    lookup = omap[[join_col, *config.PART_COLS]].drop_duplicates(join_col)
    out = df.merge(lookup, on=join_col, how="left")
    for c in config.PART_COLS:
        out[c] = pd.to_numeric(out[c]).fillna(0).astype(int)
    return out


def _merge_into(storage: Storage, table: str, part, rows: pd.DataFrame, incoming_wins=True):
    keys = config.TABLES[table]["keys"]
    existing = storage.read_partition(S, table, part)
    before = 0 if existing is None else len(existing)
    frames = [rows] if existing is None else ([existing, rows] if incoming_wins else [rows, existing])
    combined = pd.concat([f.drop(columns=[c for c in config.PART_COLS if c in f.columns]) for f in frames],
                         ignore_index=True)
    combined = combined.drop_duplicates(subset=keys, keep="last").sort_values(keys)
    storage.write_partition(S, table, part, combined)
    return len(combined) - before  # net new keys


def upsert(storage: Storage, table: str, valid: pd.DataFrame, omap: pd.DataFrame):
    keys = config.TABLES[table]["keys"]
    stats = {"rows_valid": len(valid)}
    deduped = valid.drop_duplicates(subset=keys, keep="last")
    stats["duplicates_in_file"] = len(valid) - len(deduped)
    if deduped.empty:
        stats.update(rows_inserted=0, rows_already_present=0)
        return set(), stats

    rows = assign_partitions(deduped, table, omap)
    touched = set()

    if table == "orders" and not omap.empty:
        # An order whose purchase timestamp changed must leave its old partition.
        old = omap[["order_id", *config.PART_COLS]].merge(
            rows[["order_id", *config.PART_COLS]], on="order_id", suffixes=("_old", ""))
        moved = old[(old.purchase_year_old != old.purchase_year) | (old.purchase_month_old != old.purchase_month)]
        for (y, m), g in moved.groupby(["purchase_year_old", "purchase_month_old"]):
            part_df = storage.read_partition(S, "orders", (y, m))
            storage.write_partition(S, "orders", (y, m), part_df[~part_df.order_id.isin(g.order_id)])
            touched.add((int(y), int(m)))

    inserted = 0
    for (y, m), g in rows.groupby(config.PART_COLS):
        inserted += _merge_into(storage, table, (int(y), int(m)), g)
        touched.add((int(y), int(m)))
    stats["rows_inserted"] = inserted
    stats["rows_already_present"] = len(deduped) - inserted  # replays / updates of known keys
    return touched, stats


def promote_unknown(storage: Storage, table: str, omap: pd.DataFrame):
    """Move rows parked in the (0, 0) partition to their real month once the order exists."""
    if table == "orders":
        return set()
    parked = storage.read_partition(S, table, config.UNKNOWN_PART)
    if parked is None or parked.empty or omap.empty:
        return set()
    resolved = assign_partitions(parked, table, omap)
    movable = resolved[resolved.purchase_year != 0]
    if movable.empty:
        return set()
    touched = {config.UNKNOWN_PART}
    for (y, m), g in movable.groupby(config.PART_COLS):
        _merge_into(storage, table, (int(y), int(m)), g, incoming_wins=False)  # newer real copy wins
        touched.add((int(y), int(m)))
    remaining = resolved[resolved.purchase_year == 0]
    storage.write_partition(S, table, config.UNKNOWN_PART, remaining)
    return touched
