-- Teradata example. Select the latest source timestamp for each transaction.
SELECT transaction_id, MAX(last_modified) AS last_modified
FROM demo_source.financial_transactions
GROUP BY 1;

-- Equivalent T-SQL against a staging copy. Use an explicit grouping column.
SELECT transaction_id, MAX(last_modified) AS last_modified
FROM dbo.financial_transactions
GROUP BY transaction_id;

-- Compare to Teradata TOP 10 ... ORDER BY last_modified DESC, transaction_id.
-- Spark SQL uses a trailing LIMIT clause.
SELECT transaction_id, last_modified
FROM financial_transactions
ORDER BY last_modified DESC, transaction_id
LIMIT 10;
