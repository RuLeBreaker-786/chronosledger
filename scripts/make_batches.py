#!/usr/bin/env python3
"""Stage 1 splitter: turn the 4 Olist CSVs into two incremental batches (+ poison files for the DLQ demo).

Output layout mirrors the bronze/ layout used in the cloud:
    <out>/<table>/batch_id=<batch>/<file>.csv      ->   s3://<bucket>/bronze/<table>/batch_id=<batch>/<file>.csv

Usage:
    python scripts/make_batches.py --raw ./data/raw --out ./data/batches
"""
import argparse
import json
import os
import uuid

import numpy as np
import pandas as pd

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "customers": "olist_customers_dataset.csv",
}


def corrupt(df: pd.DataFrame, table: str, n: int, rng: np.random.Generator) -> pd.DataFrame:
    """Copy n real rows and break each one in a table-specific way."""
    if n == 0:
        return df.iloc[0:0]
    bad = df.sample(n=n, random_state=int(rng.integers(1e9)), replace=len(df) < n).copy().reset_index(drop=True)
    kinds = {
        "orders": ["null_key", "bad_ts", "bad_delivered_ts"],
        "order_items": ["null_key", "neg_price", "neg_freight"],
        "order_payments": ["null_key", "zero_payment", "neg_payment"],
        "customers": ["null_key"],
    }[table]
    for i in range(len(bad)):
        k = kinds[i % len(kinds)]
        if k == "null_key":
            bad.loc[i, "customer_id" if table == "customers" else "order_id"] = np.nan
        elif k == "bad_ts":
            bad.loc[i, "order_purchase_timestamp"] = str(rng.choice(["2018-02-30 25:61:00", "not-a-date", "31/12/2017"]))
        elif k == "bad_delivered_ts":
            bad.loc[i, "order_delivered_customer_date"] = "yesterday"
        elif k == "neg_price":
            bad.loc[i, "price"] = str(-abs(float(bad.loc[i, "price"])))
        elif k == "neg_freight":
            bad.loc[i, "freight_value"] = str(-1 - abs(float(bad.loc[i, "freight_value"])))
        elif k == "zero_payment":
            bad.loc[i, "payment_value"] = "0"
        elif k == "neg_payment":
            bad.loc[i, "payment_value"] = str(-abs(float(bad.loc[i, "payment_value"])))
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, help="folder with the 4 Kaggle CSVs")
    ap.add_argument("--out", required=True)
    ap.add_argument("--delayed-pct", type=float, default=0.10)
    ap.add_argument("--dup-pct", type=float, default=0.05)
    ap.add_argument("--orphan-pct", type=float, default=0.01)
    ap.add_argument("--invalid-pct", type=float, default=0.02)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    rng = np.random.default_rng(a.seed)

    src = {t: pd.read_csv(os.path.join(a.raw, f), dtype=str, keep_default_na=False, na_values=[""])
           for t, f in FILES.items()}
    pays = src["order_payments"]

    # Hold back ALL payments of 10% of orders -> those orders are UNPAID_PENDING after batch 1
    pay_orders = pays.order_id.unique()
    delayed_orders = set(rng.choice(pay_orders, size=int(len(pay_orders) * a.delayed_pct), replace=False))
    is_delayed = pays.order_id.isin(delayed_orders)

    b1 = {"orders": src["orders"], "order_items": src["order_items"], "customers": src["customers"],
          "order_payments": pays[~is_delayed]}

    b2 = {}
    for t, df in b1.items():
        dups = df.sample(frac=a.dup_pct, random_state=a.seed)  # replayed rows (network retries)
        b2[t] = [dups]
    b2["order_payments"].insert(0, pays[is_delayed])  # the delayed gateway callbacks

    n_orphans = int(len(pays) * a.orphan_pct)
    orphans = pd.DataFrame({
        "order_id": [uuid.UUID(int=int(rng.integers(2**63)) << 64 | int(rng.integers(2**63))).hex
                     for _ in range(n_orphans)],
        "payment_sequential": "1",
        "payment_type": rng.choice(["credit_card", "boleto", "voucher", "debit_card"], n_orphans),
        "payment_installments": rng.integers(1, 10, n_orphans).astype(str),
        "payment_value": rng.uniform(10, 500, n_orphans).round(2).astype(str),
    })
    b2["order_payments"].append(orphans)

    manifest = {"batch_001": {}, "batch_002": {}}
    for t in FILES:
        b2_df = pd.concat(b2[t], ignore_index=True)
        n_bad = max(3, int(round(len(b2_df) * a.invalid_pct / (1 - a.invalid_pct))))
        bad = corrupt(src[t], t, n_bad, rng)
        b2[t] = pd.concat([b2_df, bad], ignore_index=True).sample(frac=1, random_state=a.seed)
        manifest["batch_002"][t] = {"rows": len(b2[t]), "invalid_injected": n_bad}
        manifest["batch_001"][t] = {"rows": len(b1[t])}
    manifest["batch_002"]["order_payments"].update(
        delayed_rows=int(is_delayed.sum()), delayed_orders=len(delayed_orders), orphan_rows=n_orphans)

    for batch, data in (("batch_001", b1), ("batch_002", b2)):
        for t, df in data.items():
            d = os.path.join(a.out, t, f"batch_id={batch}")
            os.makedirs(d, exist_ok=True)
            df.to_csv(os.path.join(d, FILES[t]), index=False)

    # Poison files for the DLQ demo
    pd_dir = os.path.join(a.out, "_poison")
    os.makedirs(os.path.join(pd_dir, "orders", "batch_id=poison"), exist_ok=True)
    os.makedirs(os.path.join(pd_dir, "unknown_table", "batch_id=poison"), exist_ok=True)
    with open(os.path.join(pd_dir, "orders", "batch_id=poison", "wrong_schema.csv"), "w") as f:
        f.write("foo,bar\n1,2\n")
    with open(os.path.join(pd_dir, "unknown_table", "batch_id=poison", "mystery.csv"), "w") as f:
        f.write("order_id\nabc\n")

    with open(os.path.join(a.out, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
