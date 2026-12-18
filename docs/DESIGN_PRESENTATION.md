# Design presentation (10–15 min, 11:00–12:00 slot)

The panel scores each member at this checkpoint, so **every member presents at least one slide**. Aim for 12 minutes of talking and leave time for feedback. Speak in the voice of *why*: the problem, the options you considered, the choice you made and the cost of that choice.

| # | Slide | Speaker | Time | Key points |
|---|---|---|---|---|
| 1 | **Problem framing** | M1 | 1:30 | Payments arrive late, network retries create duplicates, upstream bugs create corrupt rows, and repeat buyers get a new `customer_id` for every order. The business question: *which orders are paid, unpaid or wrong, and are we delivering on time?* Success means 5 demo proofs. |
| 2 | **Architecture** | M1 | 2:00 | Walk through the diagram: S3 `bronze/` → EventBridge → SQS FIFO (with a DLQ) → Lambda → `quarantine/` / `silver/` / `gold/` (Parquet) → Glue Catalog → Athena. Everything is defined in Terraform. |
| 3 | **Data quality contract** | M2 | 1:30 | The table of rules (missing key, price < 0, freight < 0, payment ≤ 0, unparseable date). **Row errors** go to quarantine with a reason. **File errors** go to the DLQ. Nothing is ever silently dropped. |
| 4 | **Idempotency and late data** | M3 | 2:00 | Each table has a natural key. Writes are upserts at the partition level, one deterministic file per month, so a replay is a no-op. Child tables live in their order's month. Early arrivals wait in partition 0/0. |
| 5 | **Reconciliation logic** | M4 | 2:00 | Pre-aggregate, *then* join (and show the double-counting trap with an example: 2 items × 2 payments = 4 rows). Then the status order: orphan → paid = 0 → \|diff\| ≤ 0.01 → mismatch. State history columns. SLA rules. KPI definitions. |
| 6 | **Serving, security, cost** | M5 | 1:30 | Partition projection means no crawler. The Athena workgroup has a bytes-scanned cap. IAM roles have least privilege. S3 has TLS-only access, encryption and a Glacier lifecycle at 30 days. Logs use EMF metrics. Expected cost is under $1. |
| 7 | **Trade-offs** | M5 + all | 1:30 | The table below. |
| 8 | **Plan for today + AI usage** | M3 | 0:30 | User stories, owners, commit checkpoints, and how we use AI: as an accelerator, with every output reviewed, tested and explained by its owner. |

## Trade-off table (slide 7)
| Decision | Chosen | Alternative | Why we chose it | What we gave up |
|---|---|---|---|---|
| Compute | Lambda + pandas | Glue/EMR Spark | 100k orders fit in memory. Starts in seconds, costs about $0. | It doesn't scale past roughly a few GB per file. Next step: Glue + Spark. |
| Table format | Plain Parquet, one file per partition | Iceberg / Delta | Atomic single-object overwrite gives idempotency with no extra service. | No time travel and no concurrent writers. |
| Queue | SQS **FIFO**, one message group | Standard SQS + Lambda concurrency limit of 1 | Strictly one writer, so no lost updates, and no throttling retries piling into the DLQ. | Files are processed one at a time, which is fine for batch micro-files. |
| Event routing | S3 → **EventBridge** → SQS | S3 notification → SQS | S3 notifications can't target FIFO queues. EventBridge also gives the prefix filter and a delivery DLQ. | One more hop, adding about a second. |
| Catalog | Partition projection | Glue crawler | No crawler runs or `MSCK REPAIR`, and new months are visible instantly. | Partition values must be declared up front (year list). |
| Recompute scope | Only the months a file touches | Full rebuild | Incremental: Batch 2's payments touch only the months they belong to. | More logic to get right, which is covered by tests. |
| Money type | double, rounded to 2 places, ±0.01 tolerance | DECIMAL | Simple, and the PS gives the tolerance. | In production we would use DECIMAL(12,2). |
| Poison handling | Straight to the DLQ (no retry) | Retry everything | Retrying a broken file can never succeed, and retries would block the FIFO group. | We must classify errors correctly. Unknown errors still retry 3 times. |

## Questions to ask the panel at the end (shows curiosity)
- Is near-real-time arrival expected in production, or are batches every N minutes?
- Should AMOUNT_MISMATCH tolerance be absolute (0.01) or relative for large orders?
- Do you want quarantined rows re-processable (a fix-and-replay flow)?
