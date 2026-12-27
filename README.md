# Teradata to Azure Synapse migration

[![Pipeline checks](https://github.com/thoratdataengineer-gif/teradata-azure-data-engineering/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/thoratdataengineer-gif/teradata-azure-data-engineering/actions/workflows/ci.yml) · [Dipak Thorat](https://www.linkedin.com/in/dipak-thorat-12aug91/)

**[Project flow and worked example](PROJECT_FLOW.md)** · Trace a Teradata correction into Synapse and spot a one-cent mismatch.

**Can the warehouse balance while individual transactions are wrong?**

Azure Data Factory coordinates a Databricks JDBC extract from Teradata. The design stages Parquet in ADLS Gen2, merges transactions into Delta Lake and publishes reporting tables to a Synapse dedicated SQL pool.

<!-- controls -->
**31 local tests passed** · [Failure and recovery example](PROJECT_FLOW.md#release-controls) · [Test code](tests/test_controls.py)

Can two incorrect transactions pass a balanced cutover? The local test stages 33 transactions, then shifts one cent from F002 to F001. It detects the mismatch and demonstrates rollback after an interrupted replacement. The last complete report retains 3,058,225 cents. Source IDs map to VARCHAR(40), business dates to DATE, amounts to DECIMAL(18,2) and UTC change times to DATETIME2(6). The mapping test rejects rounding and excess timestamp precision.

<!-- end controls -->

## Detailed workflow

[![Teradata to Azure Synapse flowchart with decisions and recovery paths](workflow.svg)](workflow.svg)

[Open the full-size flowchart](workflow.svg) · [notebooks/etl.py](notebooks/etl.py) · [notebooks/lake.py](notebooks/lake.py) · [sql/synapse.sql](sql/synapse.sql)

Diamonds show decisions, cylinders show storage and dashed arrows show retry paths. This design uses synthetic examples. Managed cloud services require separate validation.

[Storage and consumers](PROJECT_FLOW.md#storage-and-consumers)

## Performance and operations

[100,000-row SQL comparison](evidence/README.md) · [Query plans and raw trials](evidence/benchmark.json) · [Terraform monitoring](infra/README.md)

The CI benchmark compares the results of both query plans on each trial. Open the Spark job summary for task counts and shuffle metrics. The monitoring configuration is validated separately from a live deployment.

## What the demo shows

**Test a balanced error.** Add one cent to `F001` and subtract one from `F002`. The total stays at 30,582.25. The [reconciliation test](tests/test_etl.py) catches both changes by comparing each key, account, type, date and amount against [controls calculated from the source CSVs](src/reconcile.py). The control calculation independently validates the raw rows, selects the latest valid version per key and sums integer cents. It stops on contradictory versions with the same timestamp. The [example ledger](data/control_ledger.csv) is a reproducible export, never an input to the comparison.

**Plan the extraction.** The [notebook](notebooks/etl.py) defaults to a single JDBC connection. For a bounded incremental window, try `jdbc_partitions=2` with source-owner approval. Check timestamp skew, source load and elapsed time before increasing parallelism. A first load starting in 1900 can concentrate rows in one partition. Keep the filter in the SQL query because Spark bounds control partition stride.

[Standard SQL examples](sql/dialect_mapping.sql) find the latest source timestamp per transaction and rank the ten most recently updated keys. These queries include raw records before validation.

## Checkpoint and late data policy

Start a new local warehouse with `--batch full` or the default two-batch run. A successful full-load audit entry unlocks incremental files. Each new file is scanned in full, including records older than the checkpoint. The newest version per key wins and the watermark never moves backward. If you previously loaded the files out of order, use a fresh output directory to rebuild from both inputs.

The Azure source query rereads the previous 48 hours, including the lower boundary, even if the maximum timestamp stays unchanged. The merge absorbs repeated rows. The cloud audit can count a previously seen input again. Backfill older arrivals or use change data capture for unbounded delays.

## What happens when transactions conflict?

An exact repeat is safe. Two valid records with the same key and change time but different amounts or attributes stop the batch with `DQ_CONFLICT`. SQLite rolls back the version ledger, audit, Silver rows and checkpoint together. Correct the source and replay the failed batch. The [regression suite](tests/test_batch_safety.py) covers historical conflicts, rollback and retry.

[Operations and source mapping](docs/operations.md) · [Spark transformations](notebooks/lake.py) · [Delta integration tests](integration/test_delta.py)

## Amount validation

Both implementations accept nonnegative decimal amounts with an optional leading plus sign, up to 16 integer digits excluding leading zeros and at most two fractional digits. Values such as `1e3`, `-0` and `1.000` go to quarantine.

## Input quality

In the local runner, a malformed timestamp counts toward the rejection limit. Only valid rows move a time-based checkpoint. File tracking preserves late arrivals. A structural CSV error stops the entire load. The [regression tests](tests/test_batch_safety.py) exercise these boundaries.

## Run locally

Use Python 3.10+ from the repository root. The scripts use the standard library and synthetic data.

### Check the Gold report

Run this command from the repository root. It loads the synthetic files into a fresh SQLite database, prints Gold and tests the [walkthrough queries](PROJECT_FLOW.md). It does not change saved data.

```bash
python -u tests/test_workflow_output.py
```

**Observed output**

```text
business_date | category | record_count | total_cents
2025-01-01 | Deposit | 1 | 512500
2025-01-01 | Withdrawal | 1 | 166050
2025-01-02 | Deposit | 6 | 924250
2025-01-02 | Transfer | 6 | 419275
2025-01-02 | Withdrawal | 5 | 117250
2025-01-03 | Deposit | 4 | 177300
2025-01-03 | Transfer | 5 | 429300
2025-01-03 | Withdrawal | 5 | 312300
.
----------------------------------------------------------------------
Ran 1 test in 0.004s

OK
```

<details>
<summary>Read the SQL and its result</summary>

```sql
SELECT * FROM gold ORDER BY business_date, category;
```

```text
business_date | category | record_count | total_cents
2025-01-01 | Deposit | 1 | 512500
2025-01-01 | Withdrawal | 1 | 166050
2025-01-02 | Deposit | 6 | 924250
2025-01-02 | Transfer | 6 | 419275
2025-01-02 | Withdrawal | 5 | 117250
2025-01-03 | Deposit | 4 | 177300
2025-01-03 | Transfer | 5 | 429300
2025-01-03 | Withdrawal | 5 | 312300
```

</details>

### Reproduce the local run

These results use a clean checkout and Python 3.12. Amounts in cents use two decimal places. Runtime varies. The JSON excerpts omit duration and timestamp. The cloud workflow above describes the deployment design.

Local command

```bash
python src/local_etl.py --batch full
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.038461538461538464,
  "raw": 26,
  "valid": 25,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 24,
  "silver_total_cents": 2212575,
  "watermark": "2025-01-02T14:00:00",
  "sla_breached": false
}
```

Local command

```bash
python src/local_etl.py --batch incremental
```

**Observed output**

```text
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.058823529411764705,
  "raw": 17,
  "valid": 16,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 33,
  "silver_total_cents": 3058225,
  "watermark": "2025-01-03T14:00:00",
  "sla_breached": false
}
```

Local command

```bash
python src/reconcile.py
```

**Observed output**

```text
Canonical source SHA-256 8a3b74740a5c1c2da531cf9f1330408eb11eab3b7f9f14142183ec11eaac45f1
Matched 33 transactions, 3058225 cents
```

Run the local suite, including the workflow output check

```bash
python -m unittest discover -s tests -v
```

**Observed output summary**

```text
Ran 31 tests in 0.681s

OK
```

Local command

```bash
python src/pipeline.py --environment test
```

**Observed output**

```text
{
  "batch": "full.csv",
  "status": "SUCCESS",
  "reject_rate": 0.038461538461538464,
  "raw": 26,
  "valid": 25,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 24,
  "silver_total_cents": 2212575,
  "watermark": "2025-01-02T14:00:00",
  "sla_breached": false,
  "attempt": 1
}
{
  "batch": "incremental.csv",
  "status": "SUCCESS",
  "reject_rate": 0.058823529411764705,
  "raw": 17,
  "valid": 16,
  "rejected": 1,
  "duplicates": 1,
  "silver_count": 33,
  "silver_total_cents": 3058225,
  "watermark": "2025-01-03T14:00:00",
  "sla_breached": false,
  "attempt": 1
}
```

Local command

```bash
python src/check_sql.py
```

**Observed output**

```text
SQL checks passed for 8 daily groups and 3 categories
Validated latest timestamps for 35 raw keys and top ten ordering
```

The main script writes to `output/`. Use a fresh directory with `--output` for a clean run. Both batches must use the same directory. The scenario script runs in memory.

| Metric | Full load | Incremental load |
|---|---:|---:|
| Input rows | 26 | 17 |
| Valid before deduplication | 25 | 16 |
| Quarantined | 1 | 1 |
| Duplicates within batch | 1 | 1 |
| Cumulative Silver rows | 24 | 33 |
| Cumulative amount | 22125.75 | 30582.25 |

[Audit log](examples/audit.csv) · [Rejected rows](examples/rejects.csv) · [Silver records](examples/silver.csv) · [Gold totals](examples/gold.csv) · [Test results](examples/test-results.txt)

Amounts in the exported CSV files use integer cents. The table above shows decimal units.

## SQL validation

Run `python src/check_sql.py` to execute the [reports](sql/analytics.sql) and [quality checks](sql/quality_checks.sql) in SQLite. The check uses temporary tables and integer cents to compare daily totals and category breakdowns with the local warehouse. It needs no cloud account.

## Local performance

**Median 0.3012 s | 33,196 rows/s**

Run `python src/benchmark.py` to time five fresh in-memory SQLite loads of 10,000 unique keys with varying dates, entities and amounts. Timing includes CSV reading, validation, merge and reconciliation. It excludes data generation, schema creation and CSV export. [Raw timings and versions](examples/benchmark.txt) vary by machine. See the [100,000-row run](examples/scale.txt) for a larger sample. Azure throughput remains unmeasured.

## Azure reference architecture

| Component | Purpose |
|---|---|
| Azure Data Factory | Orchestration, dependencies and retries |
| Teradata JDBC / Key Vault | Secure source access |
| ADLS Gen2 | Raw data, quarantine and audit |
| Azure Databricks, PySpark, Spark SQL, Delta Lake | Data validation, MERGE and Gold aggregation |
| Azure SQL Database | Persistent watermark |
| Synapse Dedicated SQL Pool | Business-ready data for reporting |
| Git, GitHub, Jenkins and ARM | CI/CD |

[Databricks notebook](notebooks/etl.py) · [ADF pipeline](adf/PL_Main.json) · [Quality checks](sql/quality_checks.sql) · [Azure setup and recovery guide](docs/azure.md)

The cloud configuration has not been validated against live services. The CI workflow runs the local suite and a separate Spark and Delta job. Check the latest run for execution status.
