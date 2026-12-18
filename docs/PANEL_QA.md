# Likely panel questions, with answers

The owner answers first. Anyone should be able to follow up.

## Design and trade-offs
**Q: Why not Spark or Glue?** *(M5)*
The data is about 100k orders, roughly 45 MB of CSV. pandas in Lambda processes a file in seconds, with no cluster start-up, and the cost is close to zero. The layout and logic carry over to Glue (PySpark) with Iceberg `MERGE INTO` once files reach GBs. We kept that path open by splitting the work per partition.

**Q: How is it idempotent without Delta or Iceberg?** *(M3)*
1. We deduplicate by natural key inside the file and against the existing partition, keeping the latest copy.
2. Each partition is exactly **one deterministic object** (`part-0.parquet`), so a rewrite replaces it atomically.
3. Quarantine file names are deterministic too.

A replay therefore produces byte-for-byte the same data. The logs show `rows_inserted: 0`.

**Q: What if two files are processed at the same time?** *(M1)*
They can't be. EventBridge puts every event into one FIFO message group, so SQS hands Lambda one message at a time. We chose this instead of a Lambda concurrency limit of 1, because that throttles SQS polling and pushes healthy messages toward the DLQ. To get more throughput, use a message group per table or per month.

**Q: Why EventBridge? Why not S3 notifications straight to SQS?** *(M1)*
S3 notifications can't target FIFO queues. EventBridge also gives a declarative prefix filter, a retry policy and its own DLQ for events it can't deliver.

**Q: Why pre-aggregate before joining?** *(M4)*
An order with 2 items and 2 payments produces 4 rows in a naive join. That doubles both `SUM(price)` and `SUM(payment_value)`. Aggregating each side to one row per `order_id` first makes the join one-to-one.

**Q: What if the payment arrives before the order?** *(M3)*
The payment can't be assigned to a month yet, so it waits in partition `purchase_year=0/purchase_month=0` and shows as ORPHAN_PAYMENT. When the order arrives, we promote those rows to the right month and recompute both partitions. There is a test for this (`test_out_of_order_children_are_promoted`). We also ran payments before orders on the full dataset and got identical results.

**Q: How does the UNPAID → MATCHED update work? Do you recompute everything?** *(M4)*
No. We only recompute the months touched by the incoming rows. While rebuilding a month, we read the previous gold partition and carry `previous_reconciliation_status`, `status_batch_id` and `status_changed_at`. Status flips within the same batch (orders processed before payments) are collapsed, so the history reflects batch-to-batch changes.

**Q: An order with no items and no payments: is it MATCHED (0 = 0) or UNPAID?** *(M4)*
It is UNPAID_PENDING. We check `paid_total = 0` before the tolerance check, because "nothing was paid" is the actionable fact. This is a documented choice.

**Q: Why are there 1,044 AMOUNT_MISMATCH orders in Batch 1? Is that a bug?** *(M4)*
No, it is real Olist data. Instalment interest and vouchers make `paid ≠ price + freight`. The reconciliation is doing its job by finding them.

**Q: Why do 4 orders stay UNPAID after Batch 2?** *(M2)*
Olist contains 6 payments with `payment_value = 0`. Our rule (≤ 0) quarantines them, so those orders have no valid payment. Another order in the source data has no payment row at all.

## Data quality
**Q: What is the difference between a quarantined row and a DLQ message?** *(M2)*
A row-level problem is quarantined *in data*, with `error_reason`, `source_row_number` and `raw_record`, and the rest of the file is processed. A file-level problem means the whole file is unusable: an unreadable CSV, missing columns, an unknown table or a non-JSON message. That goes to the DLQ, the file is copied to `quarantine/rejected_files/`, and the message is acknowledged.

**Q: What about schema drift, like a new column?** *(M2)*
We select only the contract columns, so extra columns are ignored. Missing *optional* columns become NULL. Missing *required* columns reject the file to the DLQ. All of this is driven by `config.py`.

**Q: Can quarantined rows be fixed and replayed?** *(M2)*
Today they are stored with the raw record. The next step is a small "fix and re-drop to bronze" flow. Because ingestion is idempotent, re-dropping is safe.

## Platform, security, cost
**Q: Show least privilege.** *(M5)*
The Lambda role can do exactly these things, and nothing has `*`:
- `s3:GetObject` on `bronze/*`
- Get, Put and Delete on `silver/*`, `gold/*` and `quarantine/*`
- `ListBucket` limited to those prefixes
- consume the ingest queue
- `SendMessage` to the DLQ
- write to its own log group

The trust policy is pinned to our account. A separate analyst role is read-only and limited to the Athena workgroup.

**Q: Where are the credentials?** *(M5)*
There are none in the repo. Lambda uses its execution role, and we use the AWS CLI with SSO or a profile. `git grep` proves it.

**Q: How do you prove partition pruning?** *(M5)*
Athena's *Data scanned* figure for `06` (one month) against `07` (all months). Locally, DuckDB shows "Scanning Files: 1/26". Partition projection lets Athena build the S3 path from the WHERE clause, so it never lists the other months.

**Q: What does it cost?** *(M5)*
Lambda and SQS are within the free tier. S3 holds a few MB. EventBridge costs $1 per million events. Athena charges $5/TB with a 10 MB minimum per query. That is well under $1 for the whole demo. The workgroup also caps bytes per query, and the lifecycle moves bronze to Glacier IR after 30 days.

**Q: How do you monitor it?** *(M5)*
- Structured JSON logs, queried in Logs Insights.
- EMF metrics (`RowsIngested`, `RowsQuarantined`, `DuplicatesInFile`, `BatchDurationMs` per table).
- Alarms on DLQ depth > 0 and on Lambda errors.

**Q: What if we must use Azure or GCP?** *(all)*
The design is cloud-agnostic, and only `storage.py`, the handler and the IaC change:

| AWS | Azure | GCP |
|---|---|---|
| S3 | ADLS Gen2 / Blob | Cloud Storage |
| EventBridge + SQS FIFO + DLQ | Event Grid + Service Bus (sessions) + dead-letter | Eventarc + Pub/Sub (ordering key) + dead-letter topic |
| Lambda | Azure Functions | Cloud Functions / Cloud Run |
| Glue Catalog + Athena | Synapse serverless SQL / Fabric | BigQuery external tables (hive partitioning) |
| Terraform (aws) | Terraform (azurerm) | Terraform (google) |

## AI fluency
**Q: Which parts did AI write, and how do you know they're right?** *(each owner, about their own part)*
Answer honestly. One way to put it: *"We used an AI assistant to speed up scaffolding and boilerplate. I reviewed every line of `<my file>`, and I can explain `<a specific tricky part>`. We validated it with:*
- *unit tests for edge cases,*
- *a full run on the real 99k-order dataset,*
- *checks that every Parquet file has stable column types,*
- *cross-checking numbers by hand: 9,944 delayed orders ≈ 9,850 + 94 transitions.*

*One thing we caught and fixed: all-NULL columns were written as a `null` type, which Athena rejects, so we now normalise the schema on write."*

Other real issues found during validation:
- Same-batch status flips polluted the transition history, which led to the `status_batch_id` design.
- EventBridge cannot use a FIFO DLQ, so there is a separate standard DLQ for EventBridge.
- A HEAD request under a prefix-scoped `ListBucket` returns 403, not 404, so `exists()` was switched to a LIST call.
