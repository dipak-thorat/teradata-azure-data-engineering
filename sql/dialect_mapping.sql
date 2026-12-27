-- Standard SQL. Use a staging table containing the full and incremental extracts.
-- Find the most recent source timestamp for every transaction.
SELECT transaction_id, MAX(last_modified) AS last_modified
FROM financial_transactions
GROUP BY transaction_id
ORDER BY transaction_id;

-- Select up to ten distinct keys by latest source activity.
-- The transaction ID breaks ties consistently across runs.
WITH last_activity AS (
    SELECT transaction_id, MAX(last_modified) AS latest_change
    FROM financial_transactions
    GROUP BY transaction_id
), ranked AS (
    SELECT transaction_id, latest_change,
           ROW_NUMBER() OVER (ORDER BY latest_change DESC, transaction_id) AS position_no
    FROM last_activity
)
SELECT transaction_id, latest_change
FROM ranked
WHERE position_no <= 10
ORDER BY position_no;
