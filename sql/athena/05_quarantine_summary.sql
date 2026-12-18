-- DEMO: invalid rows isolated with an error_reason (never dropped, never crash the job)
SELECT source_table, batch_id, error_reason, COUNT(*) AS rows_quarantined
FROM quarantine
GROUP BY 1, 2, 3
ORDER BY 1, 2, 4 DESC
