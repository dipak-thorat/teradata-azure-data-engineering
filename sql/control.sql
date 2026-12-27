-- Run in YOUR Azure SQL control database, not the client's SQL Server/Teradata.
IF OBJECT_ID('dbo.watermark','U') IS NULL
    CREATE TABLE dbo.watermark(project_name varchar(100) PRIMARY KEY, last_success datetime2(6) NOT NULL);
IF NOT EXISTS(SELECT 1 FROM dbo.watermark WHERE project_name='teradata-azure-data-engineering')
    INSERT dbo.watermark VALUES('teradata-azure-data-engineering','1900-01-01T00:00:00');
GO
CREATE OR ALTER PROCEDURE dbo.commit_watermark
    @project_name varchar(100), @old_value varchar(40), @new_value varchar(40)
AS
BEGIN
    SET NOCOUNT ON;
    IF TRY_CONVERT(datetime2(6),@new_value) IS NULL OR TRY_CONVERT(datetime2(6),@old_value) IS NULL
        THROW 50000,'Bad watermark',1;
    UPDATE dbo.watermark SET last_success=CONVERT(datetime2(6),@new_value)
     WHERE project_name=@project_name AND last_success=CONVERT(datetime2(6),@old_value)
       AND CONVERT(datetime2(6),@new_value)>=last_success;
    IF @@ROWCOUNT<>1 THROW 50001,'Checkpoint conflict: investigate concurrent run',1;
END;
GO
