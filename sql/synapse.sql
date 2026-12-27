-- Run in your OWN Azure Synapse Dedicated SQL Pool. First replace YOUR_ACCOUNT and YOUR_CONTAINER.
-- Create these only once in a new portfolio database. Workspace MI needs Storage Blob Data Reader.
CREATE TABLE dbo.stage_fact (transaction_id varchar(40),account_id varchar(40),transaction_type varchar(40),
    business_date date,amount decimal(18,2),last_modified datetime2(6)) WITH (DISTRIBUTION=ROUND_ROBIN, HEAP);
CREATE TABLE dbo.stage_control (transaction_id varchar(40),account_id varchar(40),transaction_type varchar(40),
    business_date date,amount decimal(18,2),last_modified datetime2(6)) WITH (DISTRIBUTION=ROUND_ROBIN, HEAP);
CREATE TABLE dbo.stage_dim (account_id varchar(40)) WITH (DISTRIBUTION=ROUND_ROBIN, HEAP);
CREATE TABLE dbo.fact_transactions (transaction_id varchar(40),account_id varchar(40),transaction_type varchar(40),
    business_date date,amount decimal(18,2),last_modified datetime2(6)) WITH (DISTRIBUTION=HASH(account_id), HEAP);
CREATE TABLE dbo.dim_account (account_id varchar(40)) WITH (DISTRIBUTION=REPLICATE, HEAP);
GO
CREATE VIEW dbo.v_daily_finance AS
SELECT business_date,transaction_type,COUNT_BIG(*) AS record_count,SUM(amount) AS total_amount
FROM dbo.fact_transactions GROUP BY business_date,transaction_type;
GO
CREATE PROCEDURE dbo.publish_finance @run_id varchar(80), @expected_fact varchar(40), @expected_dim varchar(40)
AS
BEGIN
  -- Only a GUID-like ADF run id is accepted before concatenating dynamic SQL.
  IF @run_id LIKE '%[^0-9a-fA-F-]%' OR LEN(@run_id)<>36
  BEGIN RAISERROR('Invalid pipeline run id',16,1); RETURN; END;
  TRUNCATE TABLE dbo.stage_fact;
  TRUNCATE TABLE dbo.stage_dim;
  TRUNCATE TABLE dbo.stage_control;
  DECLARE @cmd nvarchar(4000);
  SET @cmd=N'COPY INTO dbo.stage_fact FROM ''https://YOUR_ACCOUNT.dfs.core.windows.net/YOUR_CONTAINER/warehouse_export/'+@run_id+'/fact/*.parquet'' WITH (FILE_TYPE=''PARQUET'', CREDENTIAL=(IDENTITY=''Managed Identity''), MAXERRORS=0)';
  EXEC sp_executesql @cmd;
  SET @cmd=N'COPY INTO dbo.stage_control FROM ''https://YOUR_ACCOUNT.dfs.core.windows.net/YOUR_CONTAINER/warehouse_export/'+@run_id+'/control/*.parquet'' WITH (FILE_TYPE=''PARQUET'', CREDENTIAL=(IDENTITY=''Managed Identity''), MAXERRORS=0)';
  EXEC sp_executesql @cmd;
  SET @cmd=N'COPY INTO dbo.stage_dim FROM ''https://YOUR_ACCOUNT.dfs.core.windows.net/YOUR_CONTAINER/warehouse_export/'+@run_id+'/dim/*.parquet'' WITH (FILE_TYPE=''PARQUET'', CREDENTIAL=(IDENTITY=''Managed Identity''), MAXERRORS=0)';
  EXEC sp_executesql @cmd;
  IF (SELECT COUNT_BIG(*) FROM dbo.stage_fact)<>CAST(@expected_fact AS bigint)
     OR (SELECT COUNT_BIG(*) FROM dbo.stage_dim)<>CAST(@expected_dim AS bigint)
  BEGIN RAISERROR('Warehouse count mismatch',16,1); RETURN; END;
  -- Check both directions and reject duplicate or missing keys before touching live tables.
  IF NOT EXISTS (SELECT 1 FROM dbo.stage_control)
     OR EXISTS (SELECT transaction_id FROM dbo.stage_control GROUP BY transaction_id HAVING COUNT_BIG(*)<>1)
     OR EXISTS (SELECT transaction_id FROM dbo.stage_fact GROUP BY transaction_id HAVING COUNT_BIG(*)<>1)
     OR EXISTS (SELECT account_id FROM dbo.stage_dim GROUP BY account_id HAVING COUNT_BIG(*)<>1)
     OR EXISTS (SELECT * FROM dbo.stage_control EXCEPT SELECT * FROM dbo.stage_fact)
     OR EXISTS (SELECT * FROM dbo.stage_fact EXCEPT SELECT * FROM dbo.stage_control)
     OR EXISTS (SELECT account_id FROM dbo.stage_fact EXCEPT SELECT account_id FROM dbo.stage_dim)
     OR EXISTS (SELECT account_id FROM dbo.stage_dim EXCEPT SELECT account_id FROM dbo.stage_fact)
  BEGIN RAISERROR('Ledger mismatch',16,1); RETURN; END;
  -- Full snapshot replacement is intentional for this tiny demo, with atomic publication.
  BEGIN TRY
    BEGIN TRANSACTION;
    DELETE FROM dbo.fact_transactions;
    INSERT dbo.fact_transactions SELECT * FROM dbo.stage_fact;
    DELETE FROM dbo.dim_account;
    INSERT dbo.dim_account SELECT * FROM dbo.stage_dim;
    COMMIT TRANSACTION;
  END TRY
  BEGIN CATCH
    IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
    RAISERROR('Warehouse publication failed',16,1);
  END CATCH;
END;
GO
-- BI gets SELECT on dbo.v_daily_finance and approved fact/dimension tables only.
