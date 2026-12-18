# 20-minute demo script

**Before the slot:** reset to a clean state so the panel sees the real transitions.
```bash
aws s3 rm s3://$(terraform -chdir=infra/terraform output -raw lake_bucket) --recursive   # wipe lake
aws sqs purge-queue --queue-url $(terraform -chdir=infra/terraform output -raw dlq_url)                # empty the DLQ
python scripts/aws_demo.py upload --batch batch_001 && python scripts/aws_demo.py wait   # do Batch 1 BEFORE the slot (~2 min)
```
Have these open in tabs:
- **Athena** (workgroup `chronosledger-dev-wg`, Saved queries)
- **S3** bucket
- **SQS** queues
- **CloudWatch** Logs Insights
- **VS Code** with the repo
- the `docs/evidence/` screenshots as a backup

| Time | Who | Show | Say (key line) |
|---|---|---|---|
| 0:00–1:30 | M1 | **Pitch** (PITCH.md) + architecture diagram in the README | "Late payments, duplicates and corrupt rows: we built a lakehouse that reconciles every order automatically, and survives replays and bad files." |
| 1:30–4:00 | M1 | S3 `bronze/` folder layout → EventBridge rule → SQS FIFO → Lambda trigger. Run `aws_demo.py logs` to show Batch 1's 4 `file_processed` lines. Code walkthrough: `dispatch.py`. | "A file landing *is* the trigger; nobody runs a job by hand." |
| 4:00–6:30 | M4 | Athena `02_status_counts` → about **9,948 UNPAID_PENDING**. Run `aws_demo.py upload --batch batch_002 && aws_demo.py wait` and, while it runs, walk through `gold.py` (pre-aggregate then join; status rules). Then run `02` again and `03_state_transitions`. | "9,850 orders moved from UNPAID to MATCHED and 94 to AMOUNT_MISMATCH, with no manual step." |
| 6:30–9:00 | M3 | `04_gold_totals_idempotency`, note the numbers, then **re-upload Batch 2** and wait. Run `04` again: identical. Run `aws_demo.py logs` to show `rows_inserted: 0`. Code walkthrough: `silver.py` `_merge_into`. | "Replays are a no-op by design: key-based dedup plus a deterministic file per partition." |
| 9:00–11:30 | M2 | `05_quarantine_summary` (reasons per table). Open one row's `raw_record`. Code walkthrough: `validate.py` rules and `config.py`. Mention the 6 *real* zero-value payments in Olist. | "Bad rows are isolated with a reason, never dropped and never crash the job." |
| 11:30–13:30 | M1 | Run `aws_demo.py poison && aws_demo.py wait && aws_demo.py dlq`: wrong schema, unknown table and non-JSON messages are all in the DLQ with reasons. Show the ingest queue at 0, the DLQ alarm firing, and gold totals unchanged. | "Poison is classified and moved aside in milliseconds; the pipeline never stalls." |
| 13:30–15:30 | M5 | Run `aws_demo.py pruning` or Athena `06` vs `07`: compare *Data scanned*. Show the `catalog.tf` partition projection. | "One month scans a fraction of the table; the cost scales with the question, not with the data size." |
| 15:30–17:30 | M5 | `iam.tf` (Lambda: read bronze only, no `*`), `s3.tf` (TLS-only, encryption, lifecycle), `git grep -i "AKIA\|secret"` returns nothing, CloudWatch **ChronosLedger** metrics (RowsIngested, RowsQuarantined, BatchDurationMs). | "Everything is reproducible with `terraform apply`, and nothing secret is in the repo." |
| 17:30–18:30 | M4 | `08_state_monthly_kpis` + `09_payment_method_breakdown` | "This is what the business actually reads." |
| 18:30–20:00 | All | Run `pytest -q` (13 green), then trade-offs and next steps (Glue/Iceberg at scale, DECIMAL money, a fix-and-replay flow for quarantine). Invite questions. | |

## If something breaks live
- Say what you expected, then show the screenshot from `docs/evidence/`. Diagnose for 30 seconds with `aws_demo.py logs`. The panel scores how you handle it.
- If AWS fails entirely, switch to `make local-demo`: the same code shows the same 5 proofs.
