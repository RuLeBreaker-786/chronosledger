"""Owner: Member 1 (Ingestion & events). Poison handling never stalls the pipeline."""
import json

from chronos.dispatch import handle_records
from chronos.storage import LocalStorage


def test_poison_goes_to_dlq_without_crashing(tmp_path):
    st = LocalStorage(str(tmp_path))
    st.write_bytes("bronze/orders/batch_id=x/bad.csv", b"foo,bar\n1,2\n")
    dlq = []
    recs = [{"messageId": "1", "body": "not json"},
            {"messageId": "2", "body": json.dumps({"source": "aws.s3", "detail": {
                "bucket": {"name": "lake"}, "object": {"key": "bronze/orders/batch_id=x/bad.csv"}}})}]
    failures = handle_records(recs, st, "lake", lambda r, reason, key: dlq.append(reason))
    assert failures == [] and len(dlq) == 2
    assert dlq[1].startswith("SCHEMA_MISMATCH")
    assert st.exists("quarantine/rejected_files/bronze/orders/batch_id=x/bad.csv")


def test_s3_test_event_is_ignored(tmp_path):
    st = LocalStorage(str(tmp_path))
    out = handle_records([{"messageId": "t", "body": json.dumps({"Event": "s3:TestEvent"})}], st, "lake",
                         lambda *a: (_ for _ in ()).throw(AssertionError("should not DLQ")))
    assert out == []
