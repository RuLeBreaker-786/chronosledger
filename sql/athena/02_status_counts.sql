-- DEMO: run after Batch 1 (expect ~10% UNPAID_PENDING) and again after Batch 2
SELECT reconciliation_status, COUNT(*) AS orders
FROM fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY reconciliation_status
