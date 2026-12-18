# ChronosLedger: Event-Driven Order Reconciliation & SLA Lakehouse

> An event-driven AWS lakehouse that reconciles e-commerce orders against **late, duplicated and corrupt** payment data. It works **idempotently and incrementally**, and serves **partition-pruned SQL** analytics.

*NIT Calicut × HCLTech Campus Hackathon, Cloud & Data Engineering track · Dataset: Olist Brazilian E-Commerce (Kaggle)*

---

## 1. The problem
Order, item and payment updates arrive from separate services in incremental batches:
- **Payments arrive late:** gateway callbacks come in after the order.
- **Retries create duplicates.**
- **Bugs emit corrupt rows:** null keys, negative amounts, bad timestamps.
- **Repeat buyers get a new `customer_id` for every order**, linked by `customer_unique_id`.

Naive joins report wrong revenue and chase customers who already paid.

**Our goal:** one trustworthy row per order, with a status of `MATCHED`, `UNPAID_PENDING`, `AMOUNT_MISMATCH` or `ORPHAN_PAYMENT`, plus delivery SLA fields and state-level KPIs. All of it is automated, replay-safe and cheap to query.

## 2. Architecture
```
 make_batches.py                 AWS (all resources in infra/terraform)
 ┌────────────┐   upload   ┌──────────────────────────── S3 lake bucket ─────────────────────────────┐
 │ Olist CSVs │──────────▶ │ bronze/<table>/batch_id=<b>/*.csv   (lifecycle: Glacier IR @30d, expire) │
 │ → batch_001│            └───────┬────────────────────────────────────────────────────────────────┘
 │ → batch_002│                    │ "Object Created" (S3 → EventBridge rule, prefix bronze/)
 └────────────┘                    ▼
                         SQS FIFO ingest queue ──(poison / maxReceiveCount=3)──▶ SQS FIFO DLQ ◀─ alarm
                         (single message group = one writer at a time)
                                   ▼
                         Lambda "processor" (Python 3.12 + AWS SDK for pandas layer)
                           1. validate rows ─────────────▶ quarantine/  (error_reason, raw_record)
                           2. dedup + upsert by key ─────▶ silver/<table>/purchase_year=/purchase_month=/  (Parquet)
                           3. recompute touched months ──▶ gold/fact_order_reconciliation, gold/agg_state_monthly_kpis
                           4. JSON logs + EMF metrics ───▶ CloudWatch
                                   ▼
                         Glue Data Catalog (partition projection) ──▶ Athena workgroup (bytes-scanned cap)
```

**Approach in five decisions** (full reasoning in [docs/DESIGN_PRESENTATION.md](docs/DESIGN_PRESENTATION.md)):
1. **Two kinds of errors.** Row errors go to quarantine with a reason. File and message errors go to the DLQ immediately. The pipeline never stalls.
2. **Idempotency by construction.** Rows are deduplicated by natural key, and each partition is one deterministic Parquet file, so a replay changes nothing.
3. **Co-located partitions.** Items, payments and customers live in their order's purchase month, so recomputing a month only reads that month.
4. **Pre-aggregate, then join.** Items and payments are summed per `order_id` before the join, so nothing is double-counted.
5. **One serial writer.** A FIFO queue with a single message group means no concurrent overwrites, without throttling hacks.

## 3. User stories
15 stories with acceptance criteria are in [docs/USER_STORIES.md](docs/USER_STORIES.md).

| Story | Status |
|---|---|
| US-01 Batch splitter (late payments, replays, orphans, corrupt rows) | ✅ |
| US-02 Event-driven ingestion S3 → EventBridge → SQS → Lambda | ✅ |
| US-03 DLQ for poison files and messages | ✅ |
| US-04 Row-level quarantine with `error_reason` | ✅ |
| US-05/06 Idempotent dedup into partitioned Parquet silver | ✅ |
| US-07/08 Reconciliation fact + UNPAID → MATCHED incremental update | ✅ |
| US-09/10 Delivery SLA fields, state monthly KPIs, payment-method view | ✅ |
| US-11 Athena serving + partition pruning | ✅ |
| US-12/13 Terraform, least-privilege IAM, lifecycle, logs and metrics | ✅ |
| US-14/15 Out-of-order arrival, alarms | ✅ |

## 4. Results on the real Olist data (99,441 orders)
| Demo proof | Result |
|---|---|
| Batch 1 | 9,948 `UNPAID_PENDING` · 88,449 `MATCHED` · 1,044 `AMOUNT_MISMATCH` (real Olist instalment/voucher differences) |
| Batch 1 → 2 transition | **9,850** UNPAID → MATCHED · **94** UNPAID → AMOUNT_MISMATCH · 1,038 ORPHAN_PAYMENT |
| Replay Batch 2 | 100,479 rows · GMV 15,848,243.14 · paid 16,275,886.18, **unchanged** |
| Quarantine | 650 invalid Batch 2 rows (+6 real zero-value payments in Batch 1), each with a reason |
| DLQ | 4 of 4 poison inputs (wrong schema, unknown table, non-JSON, unknown event) routed; pipeline kept running |
| Partition pruning | One month reads **1 of 26 files** (≈1.0 MB vs ≈13.5 MB) |
| Tests | `pytest`: 13 passing, including the real Lambda handler against mocked S3/SQS |

## 5. Run it
### Locally (no AWS account, about 3 minutes)
```bash
pip install -r requirements.txt
# put the 4 Kaggle CSVs in data/raw/
make batches && make test && make local-demo
```
`scripts/local_lake.py` runs the **same pipeline code** with these stand-ins:

| Cloud piece | Local stand-in |
|---|---|
| S3 | a folder |
| SQS FIFO | an in-process FIFO queue |
| DLQ | a DLQ file |
| Athena | DuckDB |

### On AWS
```bash
aws configure sso                                   # credentials stay in ~/.aws, never in the repo
make deploy                                         # terraform init + apply (default region ap-south-1)
python scripts/aws_demo.py upload --batch batch_001 && python scripts/aws_demo.py wait
python scripts/aws_demo.py query sql/athena/02_status_counts.sql
```
The full demo sequence is in [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md). The detailed setup guide is in [docs/IMPLEMENTATION_GUIDE.md](docs/IMPLEMENTATION_GUIDE.md). Run `make destroy` when you're done (cost is well under $1).

## 6. Tech stack
**AWS:** S3, EventBridge, SQS FIFO + DLQ, Lambda (Python 3.12), Glue Data Catalog, Athena, IAM, CloudWatch (Logs, EMF metrics, alarms)

**Data and code:** Python, pandas, PyArrow, Parquet (snappy), Terraform, DuckDB (local), pytest + moto

## 7. Team and ownership
| Member | Area | Owns |
|---|---|---|
| _Name 1_ (M1) | Ingestion & events | `make_batches.py`, `dispatch.py`, `lambda_fn/`, `messaging.tf`, `test_dispatch.py` |
| _Name 2_ (M2) | Data quality | `validate.py`, `config.py`, `test_validate.py` |
| _Name 3_ (M3) | Silver & idempotency | `silver.py`, `storage.py`, `test_silver.py` |
| _Name 4_ (M4) | Gold reconciliation & KPIs | `gold.py`, `sql/`, `test_gold.py` |
| _Name 5_ (M5) | Platform: IaC, security, cost, observability | `infra/terraform/*`, `obs.py`, `aws_demo.py`, `test_lambda_aws.py` |

The split, the hour-by-hour plan and the git workflow are in [docs/TEAM_AND_DAY_PLAN.md](docs/TEAM_AND_DAY_PLAN.md).

## 8. How we used AI
We used an AI assistant as an accelerator for scaffolding and boilerplate. Every owner reviewed, tested and can explain their files. We validated the output with:
- unit tests for edge cases,
- a full run on the real 99k-order dataset,
- a column-type check on every Parquet file, and
- cross-checking numbers by hand: 9,944 delayed orders vs 9,850 + 94 transitions.

Issues we caught and fixed during that validation:
- All-NULL columns written as a type Athena rejects.
- Same-batch status flips polluting the history.
- EventBridge not supporting FIFO DLQs.
- A prefix-scoped S3 permission turning a 404 into a 403.

_(Edit this section so it truthfully describes how your squad worked on the day.)_

## 9. Repository layout
```
src/chronos/        config.py (table contracts) · validate.py · silver.py · gold.py · pipeline.py · dispatch.py · storage.py · obs.py
lambda_fn/          handler.py (AWS entry point)
scripts/            make_batches.py · local_lake.py · aws_demo.py
infra/terraform/    s3.tf · messaging.tf · lambda.tf · iam.tf · catalog.tf · variables.tf · outputs.tf
sql/athena/         01–09 demo queries (also deployed as Athena saved queries)
tests/              one test file per owner + conftest.py
docs/               user stories · team & day plan · design presentation · demo script · pitch · panel Q&A · guide
```

## 10. Known limitations and next steps
- Money is stored as double with a ±0.01 tolerance. Production would use `DECIMAL(12,2)`.
- Lambda with pandas suits files up to a few hundred MB. Beyond that, the next step is Glue (PySpark) with Iceberg `MERGE INTO`.
- Quarantined rows are kept but not yet re-processable. The next step is a fix-and-replay flow, which is safe because ingestion is idempotent.
