-- DEMO: partition pruning. Compare "Data scanned" with 07_pruning_all_months.
SELECT customer_state, COUNT(*) AS orders, ROUND(SUM(expected_total), 2) AS gmv
FROM fact_order_reconciliation
WHERE purchase_year = 2017 AND purchase_month = 11
GROUP BY customer_state
ORDER BY gmv DESC
