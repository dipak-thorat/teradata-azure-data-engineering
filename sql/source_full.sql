-- Create demo_source database/schema first in your Teradata sandbox.
-- SOURCE OWNER ONLY: set up synthetic data in a sandbox, never run on a read-only client system.
CREATE MULTISET TABLE demo_source.financial_transactions (transaction_id VARCHAR(40), account_id VARCHAR(40), transaction_type VARCHAR(40), business_date VARCHAR(10), amount VARCHAR(40), last_modified TIMESTAMP(6));
-- full: run full first, then incremental separately.
INSERT INTO demo_source.financial_transactions VALUES ('F001', 'ACC01', 'Deposit', '2025-01-01', '4100.00', TIMESTAMP '2025-01-01 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F002', 'ACC02', 'Withdrawal', '2025-01-01', '1660.50', TIMESTAMP '2025-01-01 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F003', 'ACC01', 'Transfer', '2025-01-02', '3085.25', TIMESTAMP '2025-01-02 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F004', 'ACC03', 'Deposit', '2025-01-02', '8200.00', TIMESTAMP '2025-01-02 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F002', 'ACC02', 'Withdrawal', '2025-01-01', '1660.50', TIMESTAMP '2025-01-01 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F005', 'ACC02', 'Transfer', '2025-01-02', 'oops', TIMESTAMP '2025-01-02 11:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F010', 'ACC01', 'Deposit', '2025-01-02', '130.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F011', 'ACC02', 'Transfer', '2025-01-02', '143.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F012', 'ACC03', 'Withdrawal', '2025-01-02', '156.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F013', 'ACC04', 'Deposit', '2025-01-02', '169.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F014', 'ACC05', 'Transfer', '2025-01-02', '182.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F015', 'ACC06', 'Withdrawal', '2025-01-02', '195.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F016', 'ACC07', 'Deposit', '2025-01-02', '208.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F017', 'ACC08', 'Transfer', '2025-01-02', '221.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F018', 'ACC00', 'Withdrawal', '2025-01-02', '234.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F019', 'ACC01', 'Deposit', '2025-01-02', '247.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F020', 'ACC02', 'Transfer', '2025-01-02', '260.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F021', 'ACC03', 'Withdrawal', '2025-01-02', '273.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F022', 'ACC04', 'Deposit', '2025-01-02', '286.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F023', 'ACC05', 'Transfer', '2025-01-02', '299.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F024', 'ACC06', 'Withdrawal', '2025-01-02', '312.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F025', 'ACC07', 'Deposit', '2025-01-02', '325.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F026', 'ACC08', 'Transfer', '2025-01-02', '338.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F027', 'ACC00', 'Withdrawal', '2025-01-02', '351.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F028', 'ACC01', 'Deposit', '2025-01-02', '364.50', TIMESTAMP '2025-01-02 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F029', 'ACC02', 'Transfer', '2025-01-02', '377.50', TIMESTAMP '2025-01-02 14:00:00');
