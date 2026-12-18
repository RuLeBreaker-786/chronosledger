-- Run once after the first batch. Payment-method breakdown from silver payments.
CREATE OR REPLACE VIEW payment_method_breakdown AS
SELECT
    payment_type,
    COUNT(*)                     AS transaction_count,
    ROUND(SUM(payment_value), 2) AS total_payment_value,
    ROUND(AVG(payment_value), 2) AS avg_payment_value
FROM silver_order_payments
GROUP BY payment_type
