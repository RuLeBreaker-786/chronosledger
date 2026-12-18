# ChronosLedger: Step-by-Step Implementation Guide

This guide has two parts:
- **Part A** explains what I built and why: the decisions to defend in front of the panel.
- **Part B** is exactly what you need to do, in order, from a fresh laptop to the live demo.

---

## Part A: How the problem statement was solved (the steps I took)

### Step 1: Read the PS as a checklist of things the judges will verify
The PS evaluates 5 things: decoupled ingestion, data quality, incremental reconciliation, storage optimisation and SQL serving. It also lists 5 live-demo proofs. Every design choice below maps to one of these.

### Step 2: Pick one cloud and the simplest services that satisfy each requirement (AWS)
| PS requirement | Service chosen | Why |
|---|---|---|
| Object storage landing zone | **S3** (`bronze/ silver/ gold/ quarantine/`) | Standard. Supports lifecycle policies and event notifications. |
| Object creation publishes an event to a queue | **S3 → EventBridge rule → SQS FIFO** | EventBridge filters on prefix `bronze/`. FIFO with a single message group means only one writer at a time, so two Lambdas can never overwrite the same partition. S3 cannot target FIFO directly, which is why EventBridge sits in the middle. |
| DLQ | **SQS FIFO DLQ** (redrive `maxReceiveCount=3`) plus a standard DLQ for EventBridge delivery failures | Poison input is sent to the DLQ immediately; transient errors are retried 3 times, then redriven. |
| Serverless compute | **Lambda** (Python 3.12 + the AWS-managed *AWS SDK for pandas* layer) | Data is about 100k orders, so Spark would be overkill. The scale-up path is in Part A, Step 9. |
| Columnar storage | **Parquet** (snappy), Hive partitions `purchase_year=/purchase_month=` | Readable by Athena, DuckDB and Spark. |
| Serverless SQL | **Glue Data Catalog + Athena** with **partition projection** | No crawler and no `MSCK REPAIR`. Filtering one month reads one S3 prefix. |
| IaC + IAM | **Terraform** with least-privilege roles | Lambda can only *read* `bronze/`, read/write `silver/ gold/ quarantine/`, *consume* the queue and *send* to the DLQ. No keys in the repo. |
| Cost + observability | Bronze lifecycle (Glacier IR at 30 days, expire at 365 days), Athena bytes-scanned cutoff, JSON logs + CloudWatch EMF metrics, DLQ and error alarms | |

### Step 3: Build the splitter (`scripts/make_batches.py`)
- **Batch 1** contains all orders, items and customers, plus payments for 90% of orders. The other 10% are held back **by order_id**, so those orders end up cleanly `UNPAID_PENDING`.
- **Batch 2** contains the held-back payments, 5% replays of every table, 1% orphan payments with random `order_id`s, and about 2% corrupted copies of real rows. The corruptions are null keys, negative price or freight, zero or negative payments, and broken timestamps.
- It also writes 2 poison files: one with a wrong schema, and one for an unknown table.

### Step 4: Row-level validation and quarantine (`validate.py`)
- The CSV is read as strings, then every rule is applied *vectorised*. Rows that break any rule go to `quarantine/source_table=<t>/<batch>__<file>.parquet` with:
  - `error_reason`, which can hold several reasons joined with `;`
  - `source_row_number`
  - `raw_record` (JSON)
  - `quarantined_at`
- **File-level** problems are a different class of error and raise `FileRejected`, which sends the file to the DLQ. These are an empty file, an unparseable CSV, missing required columns, or an unknown table.
- Quarantine file names are deterministic, so replaying a file *overwrites* its quarantine file rather than duplicating it.
- Fun fact you can mention: the real Olist data contains **6 payments with `payment_value = 0`**. They are quarantined in Batch 1, which is why 4 orders stay `UNPAID_PENDING` after Batch 2.

### Step 5: Idempotent silver upserts (`silver.py`)
- Rows are deduplicated by natural key inside the file (keep the last).
- Then, **only for the partitions this file touches**: read the existing partition, union the new rows, deduplicate on the key and rewrite **one deterministic file** per partition (`part-0.parquet`). An S3 PUT of a single object is atomic, which is what makes this idempotent without Iceberg or Delta.
- Child tables (items, payments, customers) are partitioned by **their order's** purchase month, so all 4 silver tables are co-located by month.
- **Out-of-order safety:** if payments arrive before their order, they wait in partition `purchase_year=0/purchase_month=0`. As soon as the order arrives, they are promoted to the real month. This is tested.

### Step 6: Incremental gold reconciliation (`gold.py`)
For each month touched by the current file (and only those):
1. Pre-aggregate `items → expected_total = SUM(price + freight_value)` and `payments → paid_total = SUM(payment_value)` **per order_id**, *before* joining. This avoids the Cartesian double-counting trap the PS warns about.
2. Left-join orders with the item aggregate, the payment aggregate and customers. Missing totals become 0.0.
3. Payments whose order does not exist become `ORPHAN_PAYMENT` rows. They live in partition `0/0`.
4. Assign the status. The order of the checks is: orphan → `paid_total = 0` gives `UNPAID_PENDING` → `|diff| ≤ 0.01` gives `MATCHED` → anything else is `AMOUNT_MISMATCH`.
5. Compute the SLA fields. `is_late_delivery` and `delivery_delay_days` (fractional days) are both NULL when the order is not delivered.
6. Record state history. The previous gold partition is read, and the output keeps `previous_reconciliation_status`, `status_batch_id` and `status_changed_at`. Changes *within* one batch are collapsed, so the panel sees exactly `UNPAID_PENDING → MATCHED` between Batch 1 and Batch 2.
7. Build `agg_state_monthly_kpis` from that fact partition:
   - orders
   - GMV
   - paid
   - `COUNT(DISTINCT customer_unique_id)`
   - mismatch rate %
   - late rate %, where the denominator is delivered orders

   Orphans are excluded because they have no state.

### Step 7: Make the Lambda robust (`dispatch.py`)
- Poison messages are deterministic failures, so they go straight to the DLQ and the message is acknowledged. A copy of the bad file is kept in `quarantine/rejected_files/`. **The pipeline never stalls.** Poison covers non-JSON bodies, unknown event shapes, unknown tables and wrong schemas.
- Any other exception is reported as a `batchItemFailure`. SQS retries it, and after 3 receives the redrive policy moves it to the DLQ.

### Step 8: Prove it locally before touching the cloud
These are the results on the **real Olist data (99,441 orders)**:

| Proof | Result |
|---|---|
| After Batch 1 | 9,948 `UNPAID_PENDING`, 88,449 `MATCHED`, 1,044 `AMOUNT_MISMATCH` |
| After Batch 2 | 9,850 orders went `UNPAID_PENDING → MATCHED` and 94 went `→ AMOUNT_MISMATCH`. There are 1,038 `ORPHAN_PAYMENT` rows, and 4 orders stay `UNPAID_PENDING`. |
| Replay Batch 2 | fact rows stay at 100,479, GMV at 15,848,243.14 and paid at 16,275,886.18: **unchanged** |
| Quarantine | 6 rows (Batch 1) + 650 rows (Batch 2), each with a reason |
| DLQ | 4/4 poison inputs routed (wrong schema, unknown table, non-JSON, unknown event), and gold is unchanged |
| Pruning | 1 month reads **1/26 files, about 1.0 MB**, against a full scan of 26 files and about 13.5 MB |
| Out-of-order files | Payments, items and customers sent *before* orders give identical results |

The 1,044 `AMOUNT_MISMATCH` rows in Batch 1 are **real** Olist mismatches. Instalment interest and vouchers make `paid ≠ price + freight`. That makes a good talking point: the reconciliation finds real issues in the data.

### Step 9: Trade-offs to say out loud (judges love this)
- **pandas in Lambda instead of Spark/Glue.** 100k orders fit in memory, start in seconds and cost almost nothing. The scale-up path keeps the same layout and logic but runs Glue (PySpark) jobs with Apache Iceberg tables and `MERGE INTO`.
- **One file per partition instead of a table format.** It gives atomic, idempotent overwrites with zero extra services. Iceberg would add time travel and concurrent writers.
- **FIFO serial writer.** It gives correctness without locks. Throughput is limited to one file at a time, which is fine for batch micro-files. To scale, use a message group per table or month.
- **Doubles for money**, rounded to 2 decimal places, with a ±0.01 tolerance. In production, use `DECIMAL(12,2)`.
- **Unknown partition `0/0`** for orphans and early arrivals. It is explicit and queryable.

---

## Part B: What YOU need to do, step by step

### Phase 0: Install the tools (once, about 15 minutes)
1. Python 3.11+ and `git`.
2. **AWS CLI v2:** https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html
3. **Terraform ≥ 1.5:** https://developer.hashicorp.com/terraform/install
4. An AWS account. Use the free tier and a region close to you; the default is `ap-south-1` (Mumbai).
5. Configure credentials **outside the repo**. Use either:
   - `aws configure sso` (best), or
   - `aws configure` with an IAM user's keys. They are stored in `~/.aws/credentials`, never in code.

   Check it with `aws sts get-caller-identity`.

### Phase 1: Get the code and data, and run everything locally (about 10 minutes)
```bash
cd chronosledger
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```
1. Download the dataset from Kaggle: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
2. Copy these 4 files into `data/raw/`:
   - `olist_orders_dataset.csv`
   - `olist_order_items_dataset.csv`
   - `olist_order_payments_dataset.csv`
   - `olist_customers_dataset.csv`
3. Run:
```bash
make batches        # creates data/batches/... and data/batches/manifest.json
make test           # 13 tests should pass
make local-demo     # runs all 5 demo proofs locally (about 3 minutes)
```
(No `make` on Windows? Run the commands inside the `Makefile` one by one.)

✅ **Checkpoint:** You should see the same numbers as in the table in Part A, Step 8.

### Phase 2: Deploy the infrastructure (about 5 minutes)
```bash
cd infra/terraform
terraform init
terraform plan          # read it: every resource is prefixed chronosledger-dev
terraform apply         # type 'yes'
terraform output        # note lake_bucket, queues, workgroup
cd ../..
```
If `apply` fails on the SSM lookup for the pandas layer:
1. Open https://aws-sdk-pandas.readthedocs.io/en/stable/layers.html.
2. Copy the ARN for your region and Python 3.12.
3. Run `terraform apply -var pandas_layer_arn_override=<ARN>`.

✅ **Checkpoint:** In the AWS console you should see:
- S3: 2 buckets
- SQS: 3 queues (`ingest.fifo`, `ingest-dlq.fifo`, `eventbridge-dlq`)
- Lambda: `chronosledger-dev-processor`
- Athena: workgroup `chronosledger-dev-wg`, plus the Saved queries

### Phase 3: Batch 1 (Demo proof 2, part 1)
```bash
python scripts/aws_demo.py upload --batch batch_001
python scripts/aws_demo.py wait                       # 1–3 minutes
python scripts/aws_demo.py query sql/athena/01_create_payment_method_view.sql   # once
python scripts/aws_demo.py query sql/athena/02_status_counts.sql
```
Expected: about **9,948 UNPAID_PENDING**. You can show the same thing in the Athena console:
1. Select workgroup `chronosledger-dev-wg`.
2. Select database `chronosledger_dev_lake`.
3. Open Saved queries.

### Phase 4: Batch 2 and the state transition (Demo proof 2, part 2)
```bash
python scripts/aws_demo.py upload --batch batch_002 && python scripts/aws_demo.py wait
python scripts/aws_demo.py query sql/athena/02_status_counts.sql
python scripts/aws_demo.py query sql/athena/03_state_transitions.sql   # UNPAID_PENDING -> MATCHED / AMOUNT_MISMATCH
```

### Phase 5: Idempotency (Demo proof 3)
```bash
python scripts/aws_demo.py query sql/athena/04_gold_totals_idempotency.sql   # note the numbers
python scripts/aws_demo.py upload --batch batch_002 && python scripts/aws_demo.py wait
python scripts/aws_demo.py query sql/athena/04_gold_totals_idempotency.sql   # identical
python scripts/aws_demo.py logs     # rows_inserted = 0, rows_already_present = N on the replay
```

### Phase 6: Quarantine and DLQ (Demo proof 4)
```bash
python scripts/aws_demo.py query sql/athena/05_quarantine_summary.sql
python scripts/aws_demo.py poison && python scripts/aws_demo.py wait
python scripts/aws_demo.py dlq          # shows error_reason for each poison message
python scripts/aws_demo.py query sql/athena/04_gold_totals_idempotency.sql   # gold untouched
```
Also show:
- the CloudWatch alarm `chronosledger-dev-dlq-not-empty` going into ALARM
- `s3://<lake>/quarantine/rejected_files/`

### Phase 7: Partition pruning (Demo proof 5)
```bash
python scripts/aws_demo.py pruning
```
Or run saved queries `06_…single_month` and `07_…all_months` in the console. The **"Data scanned"** figure under the results is the number to point at: one month scans a small fraction of the full table.

### Phase 8: IaC and security walkthrough (Demo proof 1)
Open these files and walk through them:
- `infra/terraform/iam.tf`: Lambda can only read `bronze/` and write the curated prefixes. It has no `*` actions.
- `s3.tf`: public access blocked, encryption, a TLS-only policy and the lifecycle rule on `bronze/`.
- `messaging.tf`: FIFO queue, redrive and DLQ.

Then run `git grep -i "aws_secret\|AKIA"` and show that it returns nothing.

For observability, open **CloudWatch → Metrics → ChronosLedger** to see `RowsIngested`, `RowsQuarantined` and `BatchDurationMs` per table. Then run this in **Logs Insights**:
```
fields @timestamp, source_key, rows_read, rows_quarantined, rows_inserted, duration_ms
| filter event = "file_processed" | sort @timestamp desc
```

### Phase 9: Tear down (avoid charges)
```bash
make destroy
```
The cost of the whole exercise is well under US$1 (Lambda/SQS free tier, a few MB in S3, and Athena at its 10 MB-per-query minimum).

### Troubleshooting
| Symptom | Fix |
|---|---|
| `wait` never drains | Check the Lambda logs (`aws_demo.py logs` or CloudWatch). Look for a timeout or out-of-memory error, and raise `lambda_memory_mb`/`lambda_timeout_s` in `variables.tf`. |
| Nothing happens after upload | Check that the S3 bucket's *EventBridge notifications* setting is ON (Properties tab) and that the EventBridge rule is enabled. |
| Athena `HIVE_BAD_DATA` / type errors | Re-run `make batches`, wipe `silver/ gold/` and re-upload. This only happens if the files were written by an older version of the code. |
| Athena returns 0 rows | Make sure the workgroup is `chronosledger-dev-wg` and the database is `chronosledger_dev_lake`. |

---

## How this maps to the HCLTech JD (for your interview story)
- **Cloud data pipelines on AWS:** S3, EventBridge, SQS, Lambda, Glue Catalog, Athena.
- **ETL concepts:**
  - incremental loads
  - CDC-style upserts
  - failure handling (DLQ, retries)
  - schema checks
- **Lakehouse:** bronze/silver/gold, a fact table plus an aggregate, partitions, Parquet compression, partition projection.
- **Data quality:** a rule-based quarantine with reasons, and idempotency tests.
- **Security:** least-privilege IAM, encryption, TLS-only access, no secrets.
- **DevOps:** Terraform, a test suite, a Makefile.
- **Observability:** structured logs, EMF metrics, alarms.
- **Responsible AI use** (an assessment indicator in the JD): you used an AI assistant to scaffold the code. Explain how it was **validated**:
  - unit and integration tests
  - a run on the full real dataset
  - schema checks on every Parquet file
  - cross-checking the numbers by hand (for example, delayed orders = 9,944 ≈ the UNPAID → MATCHED/MISMATCH transitions)

  Also be ready to explain every design choice in Part A yourself.
