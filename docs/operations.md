# Operating guide

## Source contract

| Source | Target | Validation |
|---|---|---|
| transaction_id | Silver business key | Required, trimmed |
| account_id | Entity identifier | Required, trimmed |
| transaction_type | Reporting dimension | Deposit, Withdrawal, Transfer |
| business_date | DATE | ISO calendar date |
| amount | DECIMAL(18,2) or local integer cents | Nonnegative, at most two decimal places |
| last_modified | UTC change time | Local CSV precision is seconds. Never truncate a higher-precision feed without a source sequence. |

New or missing columns fail the batch. Get producer approval and update the schema, test data and mappings together. An existing SQLite warehouse reconstructs version history from Bronze on first open. A pre-existing Delta table can seed only its current versions. Backfill older history from trusted raw files before relying on historical checks.

## Monitoring and recovery

Choose dev, test or prod with `python src/pipeline.py --environment test`. These are local policy profiles. Each has a separate output directory. Inspect events.jsonl for elapsed time, retry count, reject fraction, checkpoint and SLA flags. Reject rates above the configured ceiling roll back the local batch. Retry locked databases with bounded exponential backoff. For a conflict, identify the ambiguous version in restricted Bronze, request a corrected file and replay. Never edit a successfully processed file.

ADF passes the rejection ceiling and SLA through PL_Main. In a sandbox use separate dev, test and prod parameter templates, storage, credentials and catalogs. Supply real settings outside Git. Configure ADF Monitor for failures and SLA breaches. Keep one active writer. ADF advances the checkpoint only after success. Bronze and quarantine may persist after failure. Delta writes across tables are separate transactions. Retry the same input before another batch starts.

### Finance cutover

1. Snapshot source data at an agreed UTC upper bound. Hold writes or capture deltas until cutover. Verify row counts, nulls, precision, duplicates and key coverage per account.
2. Compare the sorted canonical source and Silver records by SHA-256 and field values. The local fixture checks both batches before commit. The JDBC job needs an independent source snapshot for equivalent end-to-end assurance. Never interpret withdrawals as negative stored amounts in this sample.
3. Start with one JDBC partition. Test two, four and eight only with source approval. Record elapsed time, source CPU, partition skew and spill. Default to one on the initial load.
4. Validate Synapse staging counts and compare balances by date and account before redirecting readers. Save the old view definition, checkpoint, Delta version and source cutover time.
5. For rollback, stop triggers, redirect readers to the retained snapshot, restore consistent data and checkpoints together, replay the overlap, and compare controls again.

## Reproduce the performance checks

Use `python src/benchmark.py --rows 100000 --repeats 1` or up to 1000000 rows with enough memory. Local numbers exclude source generation and export. For Spark use Python 3.11, Java 17 and `python -m pip install -r integration/requirements.txt`. Run `python -m unittest discover -s integration -v` then `python integration/benchmark.py --rows 100000`. The first run needs Maven access for Delta. Review the formatted plans and timing spread with adaptive execution off and on. The first timing warms the engine. Compare coalesced partitions and final aggregates before claiming a speedup.

## Azure evidence to collect

Attach a sanitized pipeline run ID and activity durations, notebook result, Gold reconciliation, failed-batch checkpoint and retry evidence, Spark UI stage metrics and target checks. Omit credentials and raw customer data. No cloud execution is claimed here.
