# Teradata to Azure | Can a balanced ledger still be wrong?

[Overview](README.md) · [ADF pipeline](adf/PL_Main.json) · [Teradata reader](notebooks/etl.py) · [Warehouse procedure](sql/synapse.sql)

**Decision.** A finance analyst needs to trust both the total and the transaction assigned to each account. Two offsetting errors can leave a report perfectly balanced. This walkthrough traces a synthetic correction and distinguishes the warehouse checks from the independent local comparison.

## 1. From source to report

[![Teradata to Azure Synapse flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [notebooks/etl.py](notebooks/etl.py) · [notebooks/lake.py](notebooks/lake.py) · [sql/synapse.sql](sql/synapse.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

Run `python tests/test_workflow_output.py` from the repository root to check the SQL results below against fresh synthetic data.

### Storage and consumers

The notebook builds Silver from the cached JDBC extract. It writes a separate Bronze archive. Synapse checks staging counts. The independent Python reconciliation below compares individual entries and can detect offsetting errors.

Keep lake_root at the container root unless you also adjust both Synapse COPY paths. The notebook uses the cached JDBC extract for validation. It writes a separate Bronze archive for replay. Synapse consumes the Parquet exports rather than the Delta table directories. UC means Unity Catalog. T stands for {catalog}.{schema}. The configured ADLS Gen2 root {lake_root} can be an address such as abfss://data@demo.dfs.core.windows.net. Delta tables store Parquet data with a transaction log. Their physical paths depend on the catalog configuration.

| Handoff | Writer | Location and format | Reader and purpose |
|---|---|---|---|
| Source | Teradata | demo_source.financial_transactions · relational rows | Azure Databricks reads a bounded window over JDBC and caches the DataFrame. |
| Bronze | Databricks | {lake_root}/bronze/{run_id}/ · ADLS Parquet | Operators can inspect the run snapshot. Silver processing uses the cached extract. |
| Rejects | Databricks validation | {lake_root}/quarantine/{run_id} · Delta | Reviewers can inspect original fields and rejection reasons. Quality gates can block publication. |
| Versions | Databricks insert-only merge | T.event_versions · Delta with key, timestamp and row hash | The next run compares hashes before merging. Conflicting values at the same version stop the load. |
| Silver | PySpark and Delta MERGE | T.silver · Delta by transaction_id | Databricks reads the full current ledger for reconciliation, the fact snapshot and distinct accounts. |
| Daily Gold | Databricks aggregation | T.gold_daily · Delta overwrite by business_date and transaction_type | The notebook reconciles counts and amounts. Check individual entries separately because offsetting errors can cancel out. |
| Warehouse Gold | Databricks | T.gold_fact and T.gold_dim_account · Delta snapshots | Lakehouse users can query both tables. The same two DataFrames also feed the export. |
| Export | Databricks | {lake_root}/warehouse_export/{run_id}/fact/, dim/ and control/ · Parquet | Synapse dbo.publish_finance uses COPY INTO to load dbo.stage_fact, dbo.stage_dim and dbo.stage_control. |
| Serving | Synapse SQL transaction | dbo.fact_transactions and dbo.dim_account · dedicated SQL pool tables | After count, uniqueness and bidirectional record checks, both tables are replaced together. dbo.v_daily_finance aggregates facts for a proposed Power BI report with 33 entries worth 30,582.25. |
| Audit | Databricks notebook | {lake_root}/audit/{run_id} · JSON | Operations can inspect the run metrics. ADF receives a separate notebook result. |
| Checkpoint | ADF after warehouse success | Azure SQL dbo.watermark · successful upper bound | The next extraction uses this checkpoint. Failed publication leaves the prior bound available for retry. |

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
10. **Export the snapshots and control** — Write fact, dimension and control Parquet under the same warehouse_export run ID. *Handoff* — Return run metrics and expected counts to ADF. Keep all three folders together for publication.
11. **Start PublishWarehouse** — Pass the run ID and expected counts to dbo.publish_finance. *Guard* — Validate the run identifier before assembling paths. Serialize writers sharing staging tables.
12. **Load three staging tables** — Truncate staging and COPY the fact, account and control Parquet snapshots. *Stop* — A failed copy leaves the current published tables in place. Check all three export folders.
13. **Do counts, keys and records match?** — Compare each staging count with its expected snapshot count. *No • stop* — Retain the last published pair. Equal counts alone cannot catch offsetting money errors.
14. **Replace both tables** — Delete and insert the fact and dimension inside one transaction. *Rollback* — On failure roll back both replacements. Retry the complete pair before resuming reports.
15. **CommitWatermark** — After warehouse success, ADF advances the Azure SQL checkpoint. *Recovery* — If the checkpoint fails, verify the last published pair and replay the overlap without appending duplicates.

</details>

1. **Choose the window.** Read the stored watermark from [the control database](sql/control.sql). The notebook obtains the Teradata maximum and reads from 48 hours before the prior watermark through that upper bound. An unchanged maximum still permits late arrivals. A record older than the overlap needs a separate backfill.
2. **Protect the source.** The JDBC driver uses credentials from a secret scope. Limit parallel reads to the supported range of one to eight partitions. More readers can increase load on Teradata.
3. **Choose one current transaction.** [Delta processing](notebooks/lake.py) checks historical versions for competing values at the same key and modification time. A newer valid version replaces the old one. An exact replay adds no extra value.
4. **Publish the pair.** Export complete fact and account snapshots to separate Parquet folders under the same run ID. The dedicated pool procedure `dbo.publish_finance` loads three staging tables and compares keys, counts and records before replacing the published pair. ADF advances the watermark after publication.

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

**Observed SQLite output**

```text
id | entity | amount_cents
F001 | ACC01 | 512500
F002 | ACC02 | 166050
```

| Key | Expected cents | Hypothetical warehouse error |
|---|---:|---:|
| F001 | 512500 | 512501 |
| F002 | 166050 | 166049 |
| Sum | 678550 | 678550 |

[reconcile.py](src/reconcile.py) parses the source independently. With `db` connected to the populated local database, this example identifies both keys if the errors above are introduced.

```python
import sqlite3
import sys
sys.path.insert(0, 'src')
from reconcile import differences

with sqlite3.connect('file:output/warehouse.sqlite?mode=ro', uri=True) as db:
    print(differences(db))
```

**Observed after the local load**

```text
{}
```

The comparison includes account, transaction type, business date and amount. A missing key appears with one side empty. A clean comparison returns `{}`. The Synapse staging count check alone would miss the balanced error. The warehouse procedure also compares the staged rows with a control rebuilt from event_versions. This catches export drift but shares upstream validation. The local ledger provides the independent source comparison.

## 4. Recovery and monitoring plan

| Symptom | Investigation and recovery |
|---|---|
| Stage count differs | Check all three export paths and run IDs. Keep the published pair and regenerate the incomplete export. |
| Failure during replacement | Confirm rollback, serialize publishers sharing staging tables and retry the complete pair. |
| Warehouse committed but checkpoint failed | Verify the published run, then replay the overlap. Replacing the snapshot avoids double counting. |

Inspect JDBC partition sizes, Spark shuffle by transaction ID and Synapse data movement during publication. Track checkpoint age, rejected rows, both stage counts and unmatched keys separately. [Local tests](tests/test_etl.py) describe expected behavior. These are design checks for a future cloud run.

**Trade-off.** Full replacement keeps recovery simple. As the ledger grows, measure export volume and transaction duration before considering partition-level publication.

<!-- controls -->
## Release controls

### Can two incorrect transactions pass a balanced cutover?

The local test stages 33 transactions, then shifts one cent from F002 to F001. It detects the mismatch and demonstrates rollback after an interrupted replacement. The last complete report retains 3,058,225 cents. Source IDs map to VARCHAR(40), business dates to DATE, amounts to DECIMAL(18,2) and UTC change times to DATETIME2(6). The mapping test rejects rounding and excess timestamp precision.

[Cutover simulation](src/cutover.py) · [Warehouse procedure](sql/synapse.sql) · [Skew experiment](integration/benchmark.py)

```bash
python tests/test_controls.py
```

**Observed local output** · Python 3.12, synthetic data. Timing varies.

```text
test_cutover (__main__.Controls.test_cutover) ... ok
test_mapping (__main__.Controls.test_mapping) ... ok

----------------------------------------------------------------------
Ran 2 tests in 0.008s

OK
```

Before cutover, freeze one extraction bound, retain the old published pair and stop concurrent publishing. The notebook rebuilds a separate Parquet control from the latest event_versions rows. Load three staging tables. Check key uniqueness, dimension coverage and both directions of EXCEPT before replacing the live pair in one transaction. Only then advance the ADF watermark. For an existing pool provision stage_control and migrate the procedure separately. The setup SQL is for a fresh pool.

If publication fails before commit, roll back both tables. If the checkpoint fails after commit, replay the same immutable snapshot. For a post-release data defect, republish a retained good export with its matching control and reconcile before resuming. Account hashing favors account joins but a hot account can dominate one distribution. The Spark test splits a heavy key across 13 buckets, combines partial sums and compares every account with the baseline. Measure actual Synapse skew separately.
