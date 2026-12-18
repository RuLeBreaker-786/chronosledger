-- DEMO: orders whose status changed between batches (UNPAID_PENDING -> MATCHED / AMOUNT_MISMATCH)
SELECT previous_reconciliation_status AS from_status,
       reconciliation_status          AS to_status,
       status_batch_id                AS changed_in_batch,
       COUNT(*)                       AS orders
FROM fact_order_reconciliation
WHERE previous_reconciliation_status IS NOT NULL
GROUP BY 1, 2, 3
ORDER BY 1, 2
