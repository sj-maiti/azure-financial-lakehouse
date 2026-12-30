-- Run in a fresh demo Azure SQL database. Synthetic data only.
CREATE TABLE dbo.customer_events (
    ingestion_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    customer_id VARCHAR(30) NOT NULL, sequence BIGINT NOT NULL,
    segment VARCHAR(30) NOT NULL, effective_at DATETIME2(0) NOT NULL
);
CREATE TABLE dbo.transaction_events (
    ingestion_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    transaction_id VARCHAR(30) NOT NULL, sequence BIGINT NOT NULL,
    customer_id VARCHAR(30) NOT NULL, branch_id VARCHAR(30) NOT NULL,
    amount DECIMAL(18,2) NOT NULL, currency VARCHAR(3) NOT NULL,
    event_at DATETIME2(0) NOT NULL
);
CREATE TABLE dbo.ingestion_watermark (feed VARCHAR(30) PRIMARY KEY, last_id BIGINT NOT NULL);
INSERT dbo.ingestion_watermark VALUES ('customers',0),('transactions',0);
GO
CREATE PROCEDURE dbo.advance_watermark @feed VARCHAR(30), @old_id BIGINT, @new_id BIGINT AS
BEGIN
    SET NOCOUNT ON;
    IF @new_id <= @old_id THROW 50001, 'Invalid watermark', 1;
    UPDATE dbo.ingestion_watermark SET last_id=@new_id WHERE feed=@feed AND last_id=@old_id;
    IF @@ROWCOUNT <> 1 THROW 50002, 'Watermark changed; investigate before retry', 1;
END;
GO
-- Seed first batch. Run ADF ingest_finance, then Lakeflow, then apply second batch below.
INSERT dbo.customer_events(customer_id,sequence,segment,effective_at) VALUES
('C001',1,'RETAIL','2026-12-01'),('C002',1,'RETAIL','2026-12-01'),('C001',3,'PREMIUM','2026-12-03');
INSERT dbo.transaction_events(transaction_id,sequence,customer_id,branch_id,amount,currency,event_at) VALUES
('T001',1,'C001','B01',100,'INR','2026-12-01T10:00:00'),('T002',1,'C002','B01',200,'INR','2026-12-01T10:00:00'),('T003',1,'C001','B02',50,'INR','2026-12-01T10:00:00');
