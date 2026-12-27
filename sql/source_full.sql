-- Create demo_source database/schema first in your Teradata sandbox.
-- SOURCE OWNER ONLY: set up synthetic data in a sandbox, never run on a read-only client system.
CREATE MULTISET TABLE demo_source.financial_transactions (transaction_id VARCHAR(40), account_id VARCHAR(40), transaction_type VARCHAR(40), business_date VARCHAR(10), amount VARCHAR(40), last_modified TIMESTAMP(6));
-- full: run full first, then incremental separately.
INSERT INTO demo_source.financial_transactions VALUES ('F001', 'ACC01', 'Deposit', '2025-01-01', '100.00', TIMESTAMP '2025-01-01 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F002', 'ACC02', 'Withdrawal', '2025-01-01', '40.50', TIMESTAMP '2025-01-01 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F003', 'ACC01', 'Transfer', '2025-01-02', '75.25', TIMESTAMP '2025-01-02 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F004', 'ACC03', 'Deposit', '2025-01-02', '200.00', TIMESTAMP '2025-01-02 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F002', 'ACC02', 'Withdrawal', '2025-01-01', '40.50', TIMESTAMP '2025-01-01 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F005', 'ACC02', 'Transfer', '2025-01-02', 'oops', TIMESTAMP '2025-01-02 11:00:00');
