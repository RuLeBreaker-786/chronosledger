#!/usr/bin/env python3
"""Helpers for the live AWS demo. Uses your normal AWS CLI credentials (profile / SSO / env).
No keys are ever stored in this repo.

  python scripts/aws_demo.py upload  --batch batch_001          # put batch files into s3://<lake>/bronze/
  python scripts/aws_demo.py wait                               # wait until the ingest queue is drained
  python scripts/aws_demo.py query   sql/athena/02_status_counts.sql
  python scripts/aws_demo.py pruning                            # 06 vs 07, prints Data Scanned
  python scripts/aws_demo.py poison                             # malformed file + malformed message
  python scripts/aws_demo.py dlq                                # peek at the DLQ (does not delete)
  python scripts/aws_demo.py logs                               # last file_processed log lines

Bucket / queue / workgroup names are read from `terraform output` (infra/terraform).
"""
import argparse
import glob
import json
import os
import subprocess
import sys
import time
import uuid

import boto3

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
TF_DIR = os.path.join(ROOT, "infra", "terraform")
TABLE_ORDER = ["orders", "customers", "order_items", "order_payments"]


def tf_outputs():
    out = subprocess.run(["terraform", f"-chdir={TF_DIR}", "output", "-json"], check=True,
                         capture_output=True, text=True).stdout
    return {k: v["value"] for k, v in json.loads(out).items()}


def cmd_upload(a, o):
    s3 = boto3.client("s3")
    for t in TABLE_ORDER:
        for path in sorted(glob.glob(os.path.join(a.batches, t, f"batch_id={a.batch}", "*.csv"))):
            key = "bronze/" + os.path.relpath(path, a.batches).replace(os.sep, "/")
            s3.upload_file(path, o["lake_bucket"], key)
            print(f"uploaded s3://{o['lake_bucket']}/{key}")
    print("EventBridge -> SQS -> Lambda will now process the files. Run `wait` next.")


def queue_depth(sqs, url):
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=[
        "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]) + int(attrs["ApproximateNumberOfMessagesNotVisible"])


def cmd_wait(a, o):
    sqs = boto3.client("sqs")
    time.sleep(10)  # give EventBridge a moment to deliver
    while (n := queue_depth(sqs, o["ingest_queue_url"])) > 0:
        print(f"  {n} message(s) in flight...")
        time.sleep(10)
    print("Queue drained. DLQ depth:", queue_depth(sqs, o["dlq_url"]))


def run_query(o, sql):
    ath = boto3.client("athena")
    qid = ath.start_query_execution(QueryString=sql, WorkGroup=o["athena_workgroup"],
                                    QueryExecutionContext={"Database": o["glue_database"]})["QueryExecutionId"]
    while True:
        q = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if q["Status"]["State"] != "SUCCEEDED":
        sys.exit(f"Query {q['Status']['State']}: {q['Status'].get('StateChangeReason')}")
    rows = ath.get_query_results(QueryExecutionId=qid, MaxResults=100)["ResultSet"]["Rows"]
    return [[c.get("VarCharValue", "") for c in r["Data"]] for r in rows], q["Statistics"]["DataScannedInBytes"]


def print_rows(rows):
    if not rows:
        return
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    for r in rows:
        print("  " + "  ".join(c.ljust(w) for c, w in zip(r, widths)))


def cmd_query(a, o):
    rows, scanned = run_query(o, open(a.file).read())
    print_rows(rows)
    print(f"\nData scanned: {scanned:,} bytes")


def cmd_pruning(a, o):
    for f in ("06_pruning_single_month.sql", "07_pruning_all_months.sql"):
        _, scanned = run_query(o, open(os.path.join(ROOT, "sql", "athena", f)).read())
        print(f"{f:<32} Data scanned: {scanned:>12,} bytes")


def cmd_poison(a, o):
    s3, sqs = boto3.client("s3"), boto3.client("sqs")
    src = os.path.join(a.batches, "_poison")
    for path in sorted(glob.glob(os.path.join(src, "**", "*.csv"), recursive=True)):
        key = "bronze/" + os.path.relpath(path, src).replace(os.sep, "/")
        s3.upload_file(path, o["lake_bucket"], key)
        print("uploaded poison file", key)
    sqs.send_message(QueueUrl=o["ingest_queue_url"], MessageBody="this is not json {",
                     MessageGroupId="lake-writer", MessageDeduplicationId=str(uuid.uuid4()))
    print("sent a malformed message straight to the ingest queue")


def cmd_dlq(a, o):
    sqs = boto3.client("sqs")
    msgs = sqs.receive_message(QueueUrl=o["dlq_url"], MaxNumberOfMessages=10, VisibilityTimeout=5,
                               MessageAttributeNames=["All"]).get("Messages", [])
    for m in msgs:
        attrs = {k: v.get("StringValue") for k, v in m.get("MessageAttributes", {}).items()}
        print(json.dumps(attrs), "|", m["Body"][:120])
    print(f"{len(msgs)} message(s) shown (left in the DLQ)")


def cmd_logs(a, o):
    logs = boto3.client("logs")
    group = f"/aws/lambda/{o['lambda_function']}"
    ev = logs.filter_log_events(logGroupName=group, filterPattern='{ $.event = "file_processed" }',
                                startTime=int((time.time() - 3600) * 1000))["events"]
    for e in ev[-10:]:
        d = json.loads(e["message"])
        print({k: d[k] for k in ("source_key", "rows_read", "rows_quarantined", "rows_inserted",
                                 "rows_already_present", "duration_ms")})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batches", default=os.path.join(ROOT, "data", "batches"))
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("upload").add_argument("--batch", required=True)
    sp.add_parser("query").add_argument("file")
    for c in ("wait", "pruning", "poison", "dlq", "logs"):
        sp.add_parser(c)
    a = ap.parse_args()
    o = tf_outputs()
    globals()[f"cmd_{a.cmd}"](a, o)


if __name__ == "__main__":
    main()
