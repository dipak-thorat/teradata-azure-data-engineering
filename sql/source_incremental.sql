-- incremental: run full first, then incremental separately.
INSERT INTO demo_source.financial_transactions VALUES ('F001', 'ACC01', 'Deposit', '2025-01-01', '125.00', TIMESTAMP '2025-01-03 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F006', 'ACC02', 'Withdrawal', '2025-01-03', '30.00', TIMESTAMP '2025-01-03 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F007', 'ACC03', 'Transfer', '2025-01-03', '60.00', TIMESTAMP '2025-01-03 10:30:00');
INSERT INTO demo_source.financial_transactions VALUES ('F006', 'ACC02', 'Withdrawal', '2025-01-03', '30.00', TIMESTAMP '2025-01-03 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F008', 'ACC03', 'Transfer', '2025-01-03', '-20.00', TIMESTAMP '2025-01-03 11:00:00');
