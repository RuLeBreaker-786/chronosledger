# Pitch (about 60–75 seconds)

> Every marketplace has the same blind spot. A customer places an order. The payment gateway confirms it **minutes or hours later**. Network retries send the **same record twice**, and now and then a bug sends **garbage**. If you just join the tables, you report wrong revenue, chase customers who already paid, and miss the ones who didn't.
>
> **ChronosLedger** is an event-driven lakehouse on AWS that turns that mess into one trustworthy answer per order: **MATCHED, UNPAID, MISMATCH or ORPHAN PAYMENT**, plus whether it was delivered late.
>
> When a file lands in S3, a queue triggers a serverless function. It **quarantines** bad rows with a reason and **deduplicates** by business key. It then **recomputes only the months that changed**. When a late payment arrives, the order flips from UNPAID to MATCHED automatically. Replay the same file and nothing changes. Send a broken file and it goes to a dead-letter queue while everything else keeps flowing.
>
> Analysts query it with serverless SQL. Asking about one month scans one month, so cost follows the question. It is all Terraform, least privilege and no secrets, and it costs **under a dollar** to run on 100,000 real orders.
>
> We tested it on the full Olist dataset. Nearly 10,000 late-paid orders reconciled themselves, and a replay changed nothing.

**One-liner for the submission form:** an event-driven AWS lakehouse that reconciles orders against late, duplicated and corrupt payment data, idempotently and incrementally, and serves partition-pruned SQL analytics.
