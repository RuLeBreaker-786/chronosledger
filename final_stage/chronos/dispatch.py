"""Queue-message dispatch shared by the AWS Lambda handler and the local simulator.

Error strategy
* Poison input (malformed message body, unknown table, unreadable / wrong-schema CSV) is
  deterministic: retrying cannot help, so the message is copied straight to the DLQ, the bad file is
  kept under quarantine/rejected_files/ and the message is ACKed -> the pipeline keeps flowing.
* Anything else (throttling, S3 hiccup, bug) is reported as a batch-item failure; SQS retries it and
  after maxReceiveCount the queue's redrive policy moves it to the same DLQ automatically.
"""
from __future__ import annotations

import json
import urllib.parse
from typing import Callable

from . import obs
from .pipeline import process_object
from .storage import Storage
from .validate import FileRejected


class PoisonMessage(Exception):
    pass


def extract_objects(body: str):
    """Supports EventBridge 'Object Created' events and classic S3 notifications."""
    try:
        msg = json.loads(body)
    except (TypeError, ValueError) as e:
        raise PoisonMessage(f"BODY_NOT_JSON: {str(body)[:200]!r}") from e
    if not isinstance(msg, dict):
        raise PoisonMessage("BODY_NOT_OBJECT")
    if msg.get("source") == "aws.s3" and "detail" in msg:
        d = msg["detail"]
        try:
            return [(d["bucket"]["name"], d["object"]["key"])]
        except (KeyError, TypeError) as e:
            raise PoisonMessage("EVENT_MISSING_BUCKET_OR_KEY") from e
    if "Records" in msg:
        try:
            return [(r["s3"]["bucket"]["name"], urllib.parse.unquote_plus(r["s3"]["object"]["key"]))
                    for r in msg["Records"]]
        except (KeyError, TypeError) as e:
            raise PoisonMessage("S3_RECORD_MALFORMED") from e
    if msg.get("Event") == "s3:TestEvent":
        return []
    raise PoisonMessage(f"UNRECOGNISED_EVENT_SHAPE: keys={sorted(msg)[:10]}")


def handle_records(records: list[dict], storage: Storage, bucket: str,
                   send_to_dlq: Callable[[dict, str, str | None], None]) -> list[dict]:
    """Returns SQS 'batchItemFailures' (messages to retry)."""
    failures: list[dict] = []
    for record in records:
        if failures:  # FIFO: after a failure, hand back the rest so ordering is preserved
            failures.append({"itemIdentifier": record["messageId"]})
            continue
        key = None
        try:
            for b, key in extract_objects(record["body"]):
                if b != bucket or not key.startswith("bronze/") or key.endswith("/"):
                    obs.log("skipped_object", bucket=b, key=key)
                    continue
                process_object(storage, key)
        except (PoisonMessage, FileRejected) as e:
            reason = str(e)
            if key:
                try:
                    storage.write_bytes(f"quarantine/rejected_files/{key}", storage.read_bytes(key))
                except Exception as ce:  # noqa: BLE001
                    obs.log("rejected_file_copy_failed", level="WARN", key=key, error=str(ce))
            send_to_dlq(record, reason, key)
            obs.log("routed_to_dlq", level="ERROR", message_id=record["messageId"], reason=reason, source_key=key)
            obs.metrics({"Pipeline": "chronosledger"}, {"MessagesRoutedToDLQ": 1})
        except Exception as e:  # noqa: BLE001
            obs.log("processing_failed_will_retry", level="ERROR", message_id=record["messageId"],
                    source_key=key, error=f"{type(e).__name__}: {e}",
                    receive_count=record.get("attributes", {}).get("ApproximateReceiveCount"))
            failures.append({"itemIdentifier": record["messageId"]})
    return failures
