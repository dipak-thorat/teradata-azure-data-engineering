# Databricks notebook smoke test

1. Create a sandbox Unity Catalog schema, ADLS external location and configured compute as described in the root README.
2. Upload data/full.csv and data/incremental.csv to separate approved ADLS folders. Banking already uses these as Bronze. Do not use real customer data.
3. Import etl.py as a notebook and attach to compute. Set mode=csv, input_path=abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/bronze/full/full.csv, lake_root=abfss://CONTAINER@ACCOUNT.dfs.core.windows.net, catalog/schema according to your sandbox, run_id=manual_full.
4. Run all cells. Expect 6 raw, 5 valid, 1 rejected, 1 duplicate, 4 Silver rows and 415.75 total. Change input_path and run_id=manual_incremental, run again. Expect 6 Silver rows and 530.75 total.
5. Execute SQL quality checks in your schema. This manually exercises Spark transformations; it does not exercise SQL Server SHIR, Teradata JDBC, Azure SQL checkpoints or Synapse publication. Use the root README for the complete cloud path. Use a fresh test schema for a separate full cloud test.
