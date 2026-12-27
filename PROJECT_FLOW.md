# Teradata to Azure | Can a balanced ledger still be wrong?

[Overview](README.md) · [ADF pipeline](adf/PL_Main.json) · [Teradata reader](notebooks/etl.py) · [Warehouse procedure](sql/synapse.sql)

**Decision.** A finance analyst needs to trust both the total and the transaction assigned to each account. Two offsetting errors can leave a report perfectly balanced. This walkthrough traces a synthetic correction and distinguishes the warehouse checks from the independent local comparison.

## 1. From source to report

```mermaid
flowchart TD
    A["Azure SQL checkpoint"] --> B["ADF starts Databricks"]
    T["Teradata via JDBC"] --> C["Read bounded interval"]
    B --> C
    C --> D["Bronze Parquet archive"]
    D --> E{"Valid and unambiguous?"}
    E -->|Malformed| Q["Quarantine row"]
    E -->|Conflict| X["Stop and retain checkpoint"]
    E -->|Yes| F["Delta Silver by transaction"]
    F --> G["Fact and account snapshots"]
    G --> H{"Synapse staging counts match?"}
    H -->|No| X
    H -->|Yes| I["Replace both tables in one transaction"]
    I -->|Committed| A
```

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
