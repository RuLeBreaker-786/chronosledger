"""AWS Lambda entry point.

Trigger: SQS FIFO queue <- EventBridge rule <- S3 'Object Created' events under bronze/.
Credentials come from the Lambda execution role; the bucket and DLQ come from env vars set by Terraform.
"""
import os

import boto3

from chronos.dispatch import handle_records
from chronos.storage import S3Storage

BUCKET = os.environ["LAKE_BUCKET"]
DLQ_URL = os.environ["DLQ_URL"]

_sqs = boto3.client("sqs")
_storage = S3Storage(BUCKET)


def _send_to_dlq(record, reason, key):
    attrs = {"error_reason": {"DataType": "String", "StringValue": reason[:1000]}}
    if key:
        attrs["source_key"] = {"DataType": "String", "StringValue": key}
    _sqs.send_message(QueueUrl=DLQ_URL, MessageBody=record["body"], MessageAttributes=attrs,
                      MessageGroupId="poison", MessageDeduplicationId=record["messageId"])


def handler(event, context):
    failures = handle_records(event.get("Records", []), _storage, BUCKET, _send_to_dlq)
    return {"batchItemFailures": failures}
