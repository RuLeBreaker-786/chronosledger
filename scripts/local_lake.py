#!/usr/bin/env python3
"""Local simulator of the whole cloud pipeline (no AWS account needed).

  local folder ./lake          == S3 bucket
  in-process FIFO queue        == SQS FIFO (EventBridge 'Object Created' message shape)
  ./lake/_dlq/messages.jsonl   == SQS dead-letter queue
  DuckDB                       == Athena (same SQL, hive-partitioned Parquet)

Commands
  python scripts/local_lake.py ingest  --batch batch_001          # "upload" a batch to bronze/
  python scripts/local_lake.py ingest  --batch batch_002
  python scripts/local_lake.py ingest  --batch batch_002          # replay => idempotency proof
  python scripts/local_lake.py poison                             # DLQ proof
  python scripts/local_lake.py report                             # status counts, totals, quarantine, DLQ
  python scripts/local_lake.py pruning                            # partition pruning proof
  python scripts/local_lake.py sql "SELECT * FROM agg_state_monthly_kpis LIMIT 5"
"""
import argparse
import glob
import json
import os
import shutil
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "src"))

from chronos.dispatch import handle_records  # noqa: E402
from chronos.storage import LocalStorage  # noqa: E402

BUCKET = "local-lake"
TABLE_ORDER = ["orders", "customers", "order_items", "order_payments"]


def s3_event(key):
    return {"version": "0", "id": str(uuid.uuid4()), "detail-type": "Object Created", "source": "aws.s3",
            "detail": {"bucket": {"name": BUCKET}, "object": {"key": key}}}


def make_dlq_sink(lake):
    def _send(record, reason, key):
        os.makedirs(os.path.join(lake, "_dlq"), exist_ok=True)
        with open(os.path.join(lake, "_dlq", "messages.jsonl"), "a") as f:
            f.write(json.dumps({"messageId": record["messageId"], "error_reason": reason,
                                "source_key": key, "body": record["body"]}) + "\n")
    return _send


def run_queue(lake, bodies, max_receive=3):
    """Deliver messages one at a time (FIFO, single group) with retry + redrive to DLQ."""
    st = LocalStorage(lake)
    dlq = make_dlq_sink(lake)
    for body in bodies:
        rec = {"messageId": str(uuid.uuid4()), "body": body, "attributes": {}}
        for attempt in range(1, max_receive + 1):
            rec["attributes"]["ApproximateReceiveCount"] = str(attempt)
            if not handle_records([rec], st, BUCKET, dlq):
                break
        else:
            dlq(rec, "MAX_RECEIVE_COUNT_EXCEEDED", None)


def upload(lake, src_root, rel_paths):
    keys = []
    for rel in rel_paths:
        key = "bronze/" + rel.replace(os.sep, "/")
        dst = os.path.join(lake, *key.split("/"))
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copyfile(os.path.join(src_root, rel), dst)
        keys.append(key)
    return keys


def cmd_ingest(a):
    rels = []
    for t in TABLE_ORDER:
        rels += [os.path.relpath(p, a.batches)
                 for p in sorted(glob.glob(os.path.join(a.batches, t, f"batch_id={a.batch}", "*.csv")))]
    if not rels:
        sys.exit(f"no files for {a.batch} under {a.batches}")
    if a.shuffle:
        import random
        random.shuffle(rels)
    t0 = time.time()
    keys = upload(a.lake, a.batches, rels)
    run_queue(a.lake, [json.dumps(s3_event(k)) for k in keys])
    print(f"\n== {a.batch}: {len(keys)} files processed in {time.time() - t0:.1f}s ==")
    cmd_report(a)


def cmd_poison(a):
    src = os.path.join(a.batches, "_poison")
    rels = [os.path.relpath(p, src) for p in sorted(glob.glob(os.path.join(src, "**", "*.csv"), recursive=True))]
    keys = upload(a.lake, src, rels)
    bodies = [json.dumps(s3_event(k)) for k in keys] + ["this is not json {", json.dumps({"hello": "world"})]
    run_queue(a.lake, bodies)
    print("\n== DLQ contents ==")
    with open(os.path.join(a.lake, "_dlq", "messages.jsonl")) as f:
        for line in f:
            m = json.loads(line)
            print(f"  {m['error_reason'][:90]:<92} key={m['source_key']}")
    print("\nPipeline still healthy -> run `report` and see gold unchanged.")


def duck(lake):
    import duckdb
    con = duckdb.connect()
    def view(name, path):
        if glob.glob(os.path.join(lake, path)):
            con.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet('{os.path.join(lake, path)}', "
                        f"hive_partitioning = true, union_by_name = true)")
    for t in ["orders", "order_items", "order_payments", "customers"]:
        view(f"silver_{t}", f"silver/{t}/*/*/*.parquet")
    view("fact_order_reconciliation", "gold/fact_order_reconciliation/*/*/*.parquet")
    view("agg_state_monthly_kpis", "gold/agg_state_monthly_kpis/*/*/*.parquet")
    view("quarantine", "quarantine/source_table=*/*.parquet")
    sql_file = os.path.join(HERE, "..", "sql", "common", "payment_method_breakdown.sql")
    if glob.glob(os.path.join(lake, "silver/order_payments/*/*/*.parquet")):
        con.execute(open(sql_file).read())
    return con


def show(con, title, q):
    print(f"\n-- {title}")
    print(con.execute(q).df().to_string(index=False))


def cmd_report(a):
    con = duck(a.lake)
    show(con, "Reconciliation status counts (gold.fact_order_reconciliation)",
         "SELECT reconciliation_status, COUNT(*) AS n FROM fact_order_reconciliation GROUP BY 1 ORDER BY 1")
    show(con, "Gold totals (must NOT change when a batch is replayed)",
         "SELECT COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS distinct_ids, "
         "ROUND(SUM(expected_total),2) AS gmv, ROUND(SUM(paid_total),2) AS paid FROM fact_order_reconciliation")
    show(con, "Silver row counts",
         "SELECT 'orders' t, COUNT(*) n FROM silver_orders UNION ALL SELECT 'order_items', COUNT(*) FROM silver_order_items "
         "UNION ALL SELECT 'order_payments', COUNT(*) FROM silver_order_payments UNION ALL SELECT 'customers', COUNT(*) FROM silver_customers")
    try:
        show(con, "Quarantine by table / reason",
             "SELECT source_table, batch_id, split_part(error_reason, ':', 1) AS reason, COUNT(*) n "
             "FROM quarantine GROUP BY ALL ORDER BY 1,2,3")
    except Exception:
        print("\n-- Quarantine: empty")
    show(con, "Orders whose status changed between runs",
         "SELECT previous_reconciliation_status AS from_status, reconciliation_status AS to_status, COUNT(*) n "
         "FROM fact_order_reconciliation WHERE previous_reconciliation_status IS NOT NULL GROUP BY ALL ORDER BY 1,2")


def cmd_pruning(a):
    con = duck(a.lake)
    base = os.path.join(a.lake, "gold", "fact_order_reconciliation")

    def scanned(where):
        files = con.execute(f"SELECT DISTINCT filename FROM read_parquet('{base}/*/*/*.parquet', hive_partitioning=true, "
                            f"filename=true) {where}").fetchall()
        return len(files), sum(os.path.getsize(f[0]) for f in files)

    q_all = "SELECT customer_state, SUM(expected_total) FROM fact_order_reconciliation GROUP BY 1"
    q_one = q_all.replace("GROUP BY", "WHERE purchase_year = 2017 AND purchase_month = 11 GROUP BY")
    for label, q, where in (("ALL MONTHS", q_all, ""),
                            ("2017-11 ONLY", q_one, "WHERE purchase_year = 2017 AND purchase_month = 11")):
        plan = con.execute("EXPLAIN ANALYZE " + q).fetchall()[0][1]
        n, b = scanned(where)
        hints = [ln.strip(" │") for ln in plan.splitlines() if "Scanning Files" in ln or "Total Files Read" in ln]
        print(f"{label:<14} files read: {n:>3}   bytes read: {b:>10,}   duckdb: {' | '.join(h.strip() for h in hints)}")


def cmd_sql(a):
    print(duck(a.lake).execute(a.query).df().to_string(index=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default="./lake")
    ap.add_argument("--batches", default="./data/batches")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("ingest"); p.add_argument("--batch", required=True); p.add_argument("--shuffle", action="store_true")
    sp.add_parser("poison"); sp.add_parser("report"); sp.add_parser("pruning")
    p = sp.add_parser("sql"); p.add_argument("query")
    sp.add_parser("reset")
    a = ap.parse_args()
    if a.cmd == "reset":
        shutil.rmtree(a.lake, ignore_errors=True); print("lake wiped"); return
    {"ingest": cmd_ingest, "poison": cmd_poison, "report": cmd_report,
     "pruning": cmd_pruning, "sql": cmd_sql}[a.cmd](a)


if __name__ == "__main__":
    main()
