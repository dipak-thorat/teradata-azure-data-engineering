-- incremental: run full first, then incremental separately.
INSERT INTO demo_source.financial_transactions VALUES ('F001', 'ACC01', 'Deposit', '2025-01-01', '5125.00', TIMESTAMP '2025-01-03 09:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F006', 'ACC02', 'Withdrawal', '2025-01-03', '1230.00', TIMESTAMP '2025-01-03 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F007', 'ACC03', 'Transfer', '2025-01-03', '2460.00', TIMESTAMP '2025-01-03 10:30:00');
INSERT INTO demo_source.financial_transactions VALUES ('F006', 'ACC02', 'Withdrawal', '2025-01-03', '1230.00', TIMESTAMP '2025-01-03 10:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F008', 'ACC03', 'Transfer', '2025-01-03', '-20.00', TIMESTAMP '2025-01-03 11:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F025', 'ACC07', 'Deposit', '2025-01-03', '375.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F026', 'ACC08', 'Transfer', '2025-01-03', '390.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F027', 'ACC00', 'Withdrawal', '2025-01-03', '405.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F028', 'ACC01', 'Deposit', '2025-01-03', '420.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F029', 'ACC02', 'Transfer', '2025-01-03', '435.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F030', 'ACC03', 'Withdrawal', '2025-01-03', '450.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F031', 'ACC04', 'Deposit', '2025-01-03', '465.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F032', 'ACC05', 'Transfer', '2025-01-03', '480.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F033', 'ACC06', 'Withdrawal', '2025-01-03', '495.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F034', 'ACC07', 'Deposit', '2025-01-03', '510.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F035', 'ACC08', 'Transfer', '2025-01-03', '525.75', TIMESTAMP '2025-01-03 14:00:00');
INSERT INTO demo_source.financial_transactions VALUES ('F036', 'ACC00', 'Withdrawal', '2025-01-03', '540.75', TIMESTAMP '2025-01-03 14:00:00');
