# User Stories: ChronosLedger

Personas:
- **Finance Ops analyst:** needs to know which orders are paid, unpaid or mismatched.
- **Data engineer:** runs the platform.
- **Business lead:** reads the KPIs.
- **Auditor:** checks that no data is lost or double-counted.

Priority uses MoSCoW: **M** = Must, required by the problem statement or the demo checklist. **S** = Should.

Owners are explained in [TEAM_AND_DAY_PLAN.md](TEAM_AND_DAY_PLAN.md): M1 Ingestion, M2 Data quality, M3 Silver, M4 Gold, M5 Platform.

| ID | As a… | I want… | So that… | Pri | Owner | Demo proof |
|---|---|---|---|---|---|---|
| US-01 | data engineer | to split the Olist data into Batch 1 and Batch 2, with late payments, replays, orphan payments and corrupt rows | we can test the pipeline against real-world mess | M | M1 | Shown in the manifest |
| US-02 | data engineer | every file landing in `bronze/` to trigger processing automatically through a queue | ingestion is decoupled and needs no manual runs | M | M1 | Batch 1 and 2 upload |
| US-03 | data engineer | malformed files and poison messages to go to a DLQ without stopping the pipeline | one bad file never blocks good data | M | M1 | DLQ proof |
| US-04 | auditor | every invalid row kept in `quarantine/` with an `error_reason` | bad data is isolated, explainable and never silently dropped | M | M2 | Quarantine proof |
| US-05 | auditor | records deduplicated by natural key, and replays that never inflate counts or totals | revenue numbers are trustworthy | M | M3 | Idempotency proof |
| US-06 | data engineer | cleaned tables stored as Parquet, partitioned by purchase year and month | queries are cheap and fast | M | M3 | Folder layout in S3 |
| US-07 | Finance Ops analyst | one row per order with expected total, paid total and a status (MATCHED / UNPAID_PENDING / ORPHAN_PAYMENT / AMOUNT_MISMATCH) | I can chase unpaid orders and mismatches | M | M4 | Status counts |
| US-08 | Finance Ops analyst | orders that were UNPAID after Batch 1 to update automatically when their late payment arrives | I don't chase orders that are already paid | M | M4 | Batch 1 → Batch 2 transition |
| US-09 | business lead | `is_late_delivery` and `delivery_delay_days` on each order, left NULL when the order is not delivered | I can track delivery SLAs | M | M4 | Fact table columns |
| US-10 | business lead | monthly KPIs per state (orders, GMV, paid, unique customers, mismatch %, late %) and a payment-method breakdown | I can see trends without writing joins | M | M4 | KPI query |
| US-11 | analyst | to query gold with serverless SQL, so that filtering one month scans much less data | costs stay low | M | M5 | Pruning proof |
| US-12 | security reviewer | all infrastructure defined as code, least-privilege roles and no secrets in the repo | the platform is reproducible and safe | M | M5 | Terraform + IAM walkthrough |
| US-13 | platform owner | a lifecycle policy on `bronze/`, and logs and metrics for rows ingested, quarantined and run duration | we control cost and can operate it | M | M5 | CloudWatch |
| US-14 | data engineer | rows that arrive before their order (out-of-order files) to be matched once the order shows up | file arrival order doesn't matter | S | M3 | Unit test |
| US-15 | platform owner | alarms when the DLQ is not empty or the Lambda errors | someone is alerted | S | M5 | CloudWatch alarm |

## Acceptance criteria (Given / When / Then)

**US-02:** **Given** the stack is deployed, **when** a CSV is uploaded to `bronze/<table>/batch_id=<b>/`, **then**:
- an event reaches the SQS queue and the Lambda processes it within about 1 minute, and
- a `file_processed` log line appears.

**US-03:** **Given** a file with the wrong columns, an unknown table, or a non-JSON message, **when** it is processed, **then**:
- it is in the DLQ with an `error_reason` attribute,
- the ingest queue drains, and
- gold totals are unchanged.

**US-04:** **Given** Batch 2, **when** it is processed, **then** about 2% of its rows appear in `quarantine` with one of these reasons:
- `MISSING_KEY:*`
- `NEGATIVE_PRICE`
- `NEGATIVE_FREIGHT`
- `NON_POSITIVE_PAYMENT`
- `INVALID_TIMESTAMP:*`

**US-05:** **Given** Batch 2 was already processed, **when** it is uploaded again, **then**:
- `COUNT(*)`, `SUM(expected_total)` and `SUM(paid_total)` on the gold fact table are identical, and
- the logs show `rows_inserted = 0`.

**US-07:** Totals are computed by pre-aggregating items and payments per `order_id` **before** the join. The ±0.01 tolerance means MATCHED. Missing totals count as 0.0.

**US-08:** **Given** about 9,948 orders are UNPAID_PENDING after Batch 1, **when** Batch 2 is processed, **then** those orders have:
- `reconciliation_status` = MATCHED or AMOUNT_MISMATCH,
- `previous_reconciliation_status` = UNPAID_PENDING, and
- `status_batch_id` = batch_002.

**US-11:** The query with `WHERE purchase_year = 2017 AND purchase_month = 11` shows much lower *Data scanned* than the same query without the filter. Locally it reads 1 of 26 files.

**US-12:** The Lambda role has no wildcard actions. `git grep -i "AKIA\|aws_secret"` finds nothing.

## Verified results on the real Olist data (99,441 orders)
| Check | Result |
|---|---|
| After Batch 1 | 9,948 UNPAID_PENDING · 88,449 MATCHED · 1,044 AMOUNT_MISMATCH |
| After Batch 2 | 9,850 UNPAID→MATCHED · 94 UNPAID→AMOUNT_MISMATCH · 1,038 ORPHAN_PAYMENT · 4 still UNPAID |
| Batch 2 replayed | 100,479 rows · GMV 15,848,243.14 · paid 16,275,886.18, unchanged |
| Quarantine | 6 (Batch 1, real zero-value payments) + 650 (Batch 2) |
| DLQ | 4 of 4 poison inputs routed and pipeline kept running |
| Pruning | 1 of 26 files (≈1.0 MB vs ≈13.5 MB) |
