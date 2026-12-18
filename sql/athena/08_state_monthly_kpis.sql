-- Business KPIs per state and month (gold aggregate)
SELECT purchase_year, purchase_month, customer_state, total_orders,
       total_expected_total AS gmv, total_paid_total, unique_customers,
       mismatch_rate_pct, late_delivery_rate_pct
FROM agg_state_monthly_kpis
WHERE purchase_year = 2018 AND purchase_month = 3
ORDER BY total_orders DESC
