# Teradata to Azure | Can a balanced ledger still be wrong?

[Overview](README.md) · [ADF pipeline](adf/PL_Main.json) · [Teradata reader](notebooks/etl.py) · [Warehouse procedure](sql/synapse.sql)

**Decision.** A finance analyst needs to trust both the total and the transaction assigned to each account. Two offsetting errors can leave a report perfectly balanced. This walkthrough traces a synthetic correction and distinguishes the warehouse checks from the independent local comparison.

## 1. From source to report

Follow the numbered steps down each panel. Side branches show controls, exceptions and recovery. The architecture describes the intended deployment. Sample results use synthetic records.

### 1. Bound the Teradata extract

[![Bound the Teradata extract, steps 1 to 5](workflow-1.svg)](workflow-1.svg)

[Open full size](workflow-1.svg) · [Read the code](notebooks/etl.py)

### 2. Build the financial snapshot

[![Build the financial snapshot, steps 6 to 10](workflow-2.svg)](workflow-2.svg)

[Open full size](workflow-2.svg) · [Read the code](notebooks/lake.py)

### 3. Publish the Synapse warehouse

[![Publish the Synapse warehouse, steps 11 to 15](workflow-3.svg)](workflow-3.svg)

[Open full size](workflow-3.svg) · [Read the code](sql/synapse.sql)

<details>
<summary>Read all 15 steps as text</summary>

1. **ADF reads the checkpoint** — Read the previous Azure SQL watermark and start ExtractAndTransform. *State* — Pass the prior timestamp and run ID to the Databricks notebook.
2. **Open a JDBC connection** — Load the Teradata driver and retrieve credentials through the secret scope. *Setup* — Use read-only access and TLS. Avoid putting credentials in notebook arguments.
3. **Set the extraction bounds** — Start 48 hours before the checkpoint. Advance the upper bound only for a newer maximum. *Late records* — If the maximum does not advance, reread the overlap with a single partition.
4. **Choose JDBC parallelism** — Use 1 to 8 partitions. Apply the timestamp filter inside the SQL query. *Trade-off* — More readers can increase source load. Check partition skew and source capacity.
5. **Archive Bronze Parquet** — Validate the extracted columns and retain the input under the run ID. *Stop* — If the schema changes, inspect the source projection before allowing a retry.
6. **Validate ledger records** — Check transaction and account IDs, transaction type, dates and amount. *Quarantine* — Separate malformed rows. A bad watermark timestamp or excess rejects stops the job.
7. **Unambiguous versions?** — Compare transaction ID and modification time against stored row hashes. *No • stop* — Resolve conflicting payloads before choosing a winner. Exact repeats are safe.
8. **Merge Silver by ID** — Retain distinct versions and apply the latest valid change per transaction. *Correction* — F001 increases from 4,100.00 to 5,125.00 while keeping one current deposit.
9. **Build and reconcile Gold** — Compare daily totals to Silver. Build a fact snapshot and account dimension. *Sample result* — 33 current transactions total 30,582.25. The independent local check also compares individual keys.
10. **Export both snapshots** — Write fact and dimension Parquet under the same warehouse_export run ID. *Handoff* — Return run metrics and expected counts to ADF. Keep both folders together for publication.
11. **Start PublishWarehouse** — Pass the run ID and expected counts to dbo.publish_finance. *Guard* — Validate the run identifier before assembling paths. Serialize writers sharing staging tables.
12. **Load both staging tables** — Truncate staging and COPY the fact and account Parquet snapshots. *Stop* — A failed copy leaves the current published tables in place. Check both export folders.
13. **Both counts match?** — Compare each staging count with its expected snapshot count. *No • stop* — Retain the last published pair. Equal counts alone cannot catch offsetting money errors.
14. **Replace both tables** — Delete and insert the fact and dimension inside one transaction. *Rollback* — On failure roll back both replacements. Retry the complete pair before resuming reports.
15. **CommitWatermark** — After warehouse success, ADF advances the Azure SQL checkpoint. *Recovery* — If the checkpoint fails, verify the last published pair and replay the overlap without appending duplicates.

</details>

1. **Choose the window.** Read the stored watermark from [the control database](sql/control.sql). The notebook obtains the Teradata maximum and reads from 48 hours before the prior watermark through that upper bound. An unchanged maximum still permits late arrivals. A record older than the overlap needs a separate backfill.
2. **Protect the source.** The JDBC driver uses credentials from a secret scope. Limit parallel reads to the supported range of one to eight partitions. More readers can increase load on Teradata.
3. **Choose one current transaction.** [Delta processing](notebooks/lake.py) checks historical versions for competing values at the same key and modification time. A newer valid version replaces the old one. An exact replay adds no extra value.
4. **Publish the pair.** Export complete fact and account snapshots to separate Parquet folders under the same run ID. The dedicated pool procedure `dbo.publish_finance` loads both staging tables and checks their counts before replacing the published pair. ADF advances the watermark after publication.

## 2. Trace F001

[Full input](data/full.csv) · [Incremental input](data/incremental.csv) · [Expected Silver](examples/silver.csv)

| Input | Raw rows | Valid rows before deduplication | Current keys after load | Total amount |
|---|---:|---:|---:|---:|
| Full | 26 | 25 | 24 | 22,125.75 |
| Incremental | 17 | 16 | 33 | 30,582.25 |

F001 on account ACC01 changes from 4,100.00 to 5,125.00. Its contribution increases by 1,025.00 while the key count stays constant. The whole batch adds nine net keys and 8,456.50 across all changes. These totals measure transaction amounts, including withdrawals as positive magnitudes.

## 3. Find an error that a total misses

This SQLite diagnostic reads the local Silver schema. Amounts use integer cents to keep comparisons exact.

```sql
SELECT id, entity, amount_cents
FROM silver
WHERE id IN ('F001', 'F002')
ORDER BY id;
```

| Key | Expected cents | Hypothetical warehouse error |
|---|---:|---:|
| F001 | 512500 | 512501 |
| F002 | 166050 | 166049 |
| Sum | 678550 | 678550 |

[reconcile.py](src/reconcile.py) parses the source independently. With `db` connected to the populated local database, this example identifies both keys if the errors above are introduced.

```python
from reconcile import differences

issues = differences(db)
for key, (expected, actual) in sorted(issues.items()):
    print(key, expected, actual)
```

The comparison includes account, transaction type, business date and amount. A missing key appears with one side empty. A clean comparison returns `{}`. The Synapse staging count check alone would miss the balanced error. A production extension would compare the staged records against an independent source extract before publication.

## 4. Recovery and monitoring plan

| Symptom | Investigation and recovery |
|---|---|
| Stage count differs | Check both export paths and run IDs. Keep the published pair and regenerate the incomplete export. |
| Failure during replacement | Confirm rollback, serialize publishers sharing staging tables and retry the complete pair. |
| Warehouse committed but checkpoint failed | Verify the published run, then replay the overlap. Replacing the snapshot avoids double counting. |

Inspect JDBC partition sizes, Spark shuffle by transaction ID and Synapse data movement during publication. Track checkpoint age, rejected rows, both stage counts and unmatched keys separately. [Local tests](tests/test_etl.py) describe expected behavior. These are design checks for a future cloud run.

**Trade-off.** Full replacement keeps recovery simple. As the ledger grows, measure export volume and transaction duration before considering partition-level publication.
