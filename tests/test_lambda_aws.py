"""Runs the real Lambda handler + S3Storage against mocked S3/SQS (moto). Skipped if moto is missing."""
import importlib
import json
import os
import sys

import pytest

moto = pytest.importorskip("moto")
import boto3  # noqa: E402

HERE = os.path.dirname(__file__)  # Owner: Member 5 (Platform)
sys.path.insert(0, os.path.join(HERE, "..", "src"))
sys.path.insert(0, os.path.join(HERE, "..", "lambda_fn"))
from conftest import CUSTOMERS, ITEMS, ORDERS, PAY_B1, PAY_B2  # noqa: E402


def ev(bucket, key, mid):
    body = json.dumps({"source": "aws.s3", "detail-type": "Object Created",
                       "detail": {"bucket": {"name": bucket}, "object": {"key": key}}})
    return {"messageId": mid, "body": body, "attributes": {"ApproximateReceiveCount": "1"}}


@moto.mock_aws
def test_handler_end_to_end(monkeypatch):
    os.environ.setdefault("AWS_DEFAULT_REGION", "ap-south-1")
    s3 = boto3.client("s3", region_name="ap-south-1")
    s3.create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
    sqs = boto3.client("sqs", region_name="ap-south-1")
    dlq = sqs.create_queue(QueueName="dlq.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
    monkeypatch.setenv("LAKE_BUCKET", "lake")
    monkeypatch.setenv("DLQ_URL", dlq)
    handler = importlib.reload(importlib.import_module("handler"))

    files = [("orders", ORDERS), ("customers", CUSTOMERS), ("order_items", ITEMS), ("order_payments", PAY_B1)]
    for i, (t, body) in enumerate(files):
        key = f"bronze/{t}/batch_id=b1/{t}.csv"
        s3.put_object(Bucket="lake", Key=key, Body=body.encode())
        assert handler.handler({"Records": [ev("lake", key, f"m{i}")]}, None) == {"batchItemFailures": []}

    key = "bronze/order_payments/batch_id=b2/p.csv"
    s3.put_object(Bucket="lake", Key=key, Body=PAY_B2.encode())
    handler.handler({"Records": [ev("lake", key, "m9")]}, None)

    st = handler._storage
    fact = st.read_table("gold", "fact_order_reconciliation").set_index("order_id")
    assert fact.loc["o2", "reconciliation_status"] == "MATCHED"
    assert fact.loc["o2", "previous_reconciliation_status"] == "UNPAID_PENDING"
    assert fact.loc["ghost", "reconciliation_status"] == "ORPHAN_PAYMENT"

    # poison message -> DLQ, not a failure
    out = handler.handler({"Records": [{"messageId": "bad", "body": "{{nope", "attributes": {}}]}, None)
    assert out == {"batchItemFailures": []}
    msgs = sqs.receive_message(QueueUrl=dlq, MessageAttributeNames=["All"])["Messages"]
    assert msgs[0]["MessageAttributes"]["error_reason"]["StringValue"].startswith("BODY_NOT_JSON")
