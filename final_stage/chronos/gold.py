"""Stage 3: incremental reconciliation into gold/.

Only partitions touched by the current file are recomputed. Because every silver table is
partitioned by the order's purchase month, one gold partition only needs the matching silver
partition of each table (orders, items, payments, customers are co-located).
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd

from . import config
from .storage import Storage

S, G = config.SILVER, config.GOLD
FACT, AGG = config.GOLD_FACT, config.GOLD_AGG

FACT_COLUMNS = [
    "order_id", "customer_id", "customer_unique_id", "customer_city", "customer_state",
    "order_status", "order_purchase_timestamp", "order_delivered_customer_date",
    "order_estimated_delivery_date", "item_count", "expected_total", "payment_count",
    "paid_total", "amount_diff", "reconciliation_status", "is_late_delivery",
    "delivery_delay_days", "previous_reconciliation_status", "status_batch_id", "status_changed_at",
]


def _empty(cols):
    return pd.DataFrame({c: pd.Series(dtype="object") for c in cols})


def build_fact(storage: Storage, part, run_ts: pd.Timestamp, batch_id: str) -> pd.DataFrame:
    orders = storage.read_partition(S, "orders", part)
    items = storage.read_partition(S, "order_items", part, columns=["order_id", "price", "freight_value"])
    pays = storage.read_partition(S, "order_payments", part, columns=["order_id", "payment_value"])
    custs = storage.read_partition(S, "customers", part)

    orders = orders if orders is not None else _empty(config.TABLES["orders"]["columns"])
    items = items if items is not None else _empty(["order_id", "price", "freight_value"])
    pays = pays if pays is not None else _empty(["order_id", "payment_value"])
    custs = custs if custs is not None else _empty(config.TABLES["customers"]["columns"])

    # 1) PRE-AGGREGATE each side to 1 row per order_id BEFORE joining (no fan-out double counting)
    items_agg = (items.assign(line_total=items.price.astype(float) + items.freight_value.astype(float))
                 .groupby("order_id", as_index=False)
                 .agg(expected_total=("line_total", "sum"), item_count=("line_total", "size")))
    pay_agg = (pays.assign(payment_value=pays.payment_value.astype(float))
               .groupby("order_id", as_index=False)
               .agg(paid_total=("payment_value", "sum"), payment_count=("payment_value", "size")))

    # 2) orders (1 row per order) LEFT JOIN the aggregates + customer attributes
    cust_cols = ["customer_id", "customer_unique_id", "customer_city", "customer_state"]
    fact = (orders.merge(items_agg, on="order_id", how="left")
                  .merge(pay_agg, on="order_id", how="left")
                  .merge(custs[cust_cols].drop_duplicates("customer_id"), on="customer_id", how="left"))

    # 3) payments with no matching order -> ORPHAN_PAYMENT rows
    orphans = pay_agg[~pay_agg.order_id.isin(orders.order_id)].copy()
    fact["_has_order"] = True
    orphans["_has_order"] = False
    fact = pd.concat([fact, orphans], ignore_index=True) if len(orphans) else fact

    for c in ["expected_total", "paid_total"]:
        fact[c] = fact[c].astype(float).fillna(0.0).round(2)
    for c in ["item_count", "payment_count"]:
        fact[c] = fact[c].fillna(0).astype("int64")
    fact["amount_diff"] = (fact.paid_total - fact.expected_total).round(2)

    has_order = fact["_has_order"].astype(bool)
    fact["reconciliation_status"] = np.select(
        [~has_order,
         fact.paid_total == 0,
         fact.amount_diff.abs() <= config.MONEY_TOLERANCE],
        ["ORPHAN_PAYMENT", "UNPAID_PENDING", "MATCHED"],
        default="AMOUNT_MISMATCH",
    )

    # 4) Delivery SLA: NULL when the order has not been delivered
    for c in ["order_purchase_timestamp", "order_delivered_customer_date", "order_estimated_delivery_date"]:
        fact[c] = pd.to_datetime(fact[c])
    delivered = fact.order_delivered_customer_date
    est = fact.order_estimated_delivery_date
    known = delivered.notna() & est.notna()
    fact["is_late_delivery"] = pd.array(np.where(known, delivered > est, False), dtype="boolean")
    fact.loc[~known, "is_late_delivery"] = pd.NA
    fact["delivery_delay_days"] = ((delivered - est).dt.total_seconds() / 86400).round(2)
    fact.loc[~known, "delivery_delay_days"] = np.nan

    # 5) Incremental state tracking. previous_reconciliation_status = the status this order had at the
    #    end of the PREVIOUS batch (changes between files of the same batch are collapsed).
    prev = storage.read_partition(G, FACT, part, columns=["order_id", "reconciliation_status",
                                                          "previous_reconciliation_status",
                                                          "status_batch_id", "status_changed_at"])
    if prev is not None and not prev.empty:
        prev.columns = ["order_id", "_old_status", "_old_prev", "_old_batch", "_old_changed"]
        fact = fact.merge(prev, on="order_id", how="left")
    else:
        fact["_old_status"], fact["_old_prev"], fact["_old_batch"] = None, None, None
        fact["_old_changed"] = pd.Series(pd.NaT, index=fact.index, dtype="datetime64[ms]")
    is_new = fact._old_status.isna()
    changed = ~is_new & (fact._old_status != fact.reconciliation_status)
    same_batch = fact._old_batch == batch_id
    fact["previous_reconciliation_status"] = np.where(changed & ~same_batch, fact._old_status, fact._old_prev)
    fact["status_batch_id"] = np.where(changed | is_new, batch_id, fact._old_batch)
    fact["status_changed_at"] = pd.to_datetime(fact._old_changed)
    fact.loc[changed | is_new, "status_changed_at"] = run_ts

    for c in FACT_COLUMNS:
        if c not in fact.columns:
            fact[c] = None
    return fact[FACT_COLUMNS].sort_values("order_id").reset_index(drop=True)


def build_agg(fact: pd.DataFrame) -> pd.DataFrame:
    f = fact[fact.reconciliation_status != "ORPHAN_PAYMENT"].copy()
    if f.empty:
        return pd.DataFrame()
    f["customer_state"] = f.customer_state.fillna("UNKNOWN")
    f["_mismatch"] = (f.reconciliation_status == "AMOUNT_MISMATCH").astype(int)
    f["_unpaid"] = (f.reconciliation_status == "UNPAID_PENDING").astype(int)
    f["_late"] = f.is_late_delivery.astype("Float64")
    agg = f.groupby("customer_state", as_index=False).agg(
        total_orders=("order_id", "count"),
        total_expected_total=("expected_total", "sum"),
        total_paid_total=("paid_total", "sum"),
        unique_customers=("customer_unique_id", "nunique"),
        mismatch_orders=("_mismatch", "sum"),
        unpaid_pending_orders=("_unpaid", "sum"),
        delivered_orders=("_late", "count"),
        late_orders=("_late", "sum"),
        avg_delivery_delay_days=("delivery_delay_days", "mean"),
    )
    agg["mismatch_rate_pct"] = (100 * agg.mismatch_orders / agg.total_orders).round(2)
    agg["late_delivery_rate_pct"] = (100 * agg.late_orders / agg.delivered_orders.replace(0, np.nan)).round(2)
    for c in ["total_expected_total", "total_paid_total", "avg_delivery_delay_days"]:
        agg[c] = agg[c].astype(float).round(2)
    for c in ["late_orders", "delivered_orders", "mismatch_orders", "unpaid_pending_orders"]:
        agg[c] = agg[c].astype("int64")
    return agg.sort_values("customer_state").reset_index(drop=True)


def refresh(storage: Storage, parts, batch_id: str, run_ts: pd.Timestamp | None = None) -> dict:
    run_ts = run_ts or pd.Timestamp.now(tz="UTC").tz_localize(None).floor("s")

    def _one(part):
        fact = build_fact(storage, part, run_ts, batch_id)
        storage.write_partition(G, FACT, part, fact)
        if part != config.UNKNOWN_PART:
            storage.write_partition(G, AGG, part, build_agg(fact))
        return fact.reconciliation_status.value_counts().to_dict()

    totals: dict = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for counts in ex.map(_one, sorted(parts)):
            for k, v in counts.items():
                totals[k] = totals.get(k, 0) + int(v)
    return {"gold_partitions_refreshed": len(parts), "status_counts_in_refreshed_parts": totals}
