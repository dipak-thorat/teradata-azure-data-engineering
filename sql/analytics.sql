-- Spark SQL: run in Databricks SQL Warehouse after registering the Gold tables.
SELECT business_date, transaction_type, record_count, total_amount
FROM gold_daily
ORDER BY business_date, transaction_type;
SELECT transaction_type, SUM(total_amount) AS category_total, SUM(record_count) AS records
FROM gold_daily GROUP BY transaction_type ORDER BY category_total DESC;
-- Offline: sqlite3 output/warehouse.sqlite
-- SELECT * FROM gold; amounts are stored in cents locally.
