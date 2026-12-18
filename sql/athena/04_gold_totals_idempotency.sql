-- DEMO: run before and after re-uploading Batch 2. Every number must stay identical.
SELECT COUNT(*)                        AS fact_rows,
       COUNT(DISTINCT order_id)        AS distinct_order_ids,
       ROUND(SUM(expected_total), 2)   AS total_expected_gmv,
       ROUND(SUM(paid_total), 2)       AS total_paid
FROM fact_order_reconciliation
