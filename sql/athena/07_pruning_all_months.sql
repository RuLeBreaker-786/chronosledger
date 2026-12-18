-- DEMO: same query without the partition filter (full scan)
SELECT customer_state, COUNT(*) AS orders, ROUND(SUM(expected_total), 2) AS gmv
FROM fact_order_reconciliation
GROUP BY customer_state
ORDER BY gmv DESC
