-- Standard SQL for Silver and Gold reconciliation.
SELECT transaction_id, COUNT(*) FROM silver GROUP BY transaction_id HAVING COUNT(*)>1;
SELECT COUNT(*) AS invalid_count FROM silver
WHERE transaction_id IS NULL OR account_id IS NULL OR amount IS NULL OR amount < 0;
SELECT COUNT(*) AS row_count, SUM(amount) AS total FROM silver;
SELECT SUM(record_count) AS row_count, SUM(total_amount) AS total FROM gold_daily;
-- Last two queries must match. Quarantine is separate from Silver.
-- Read audit in the notebook, and inspect the rejected records only with approved access.
