# Account activity by period

A monthly drill-down reads one account from 100,000 synthetic rows. Both plans returned the same 101 underlying records in 12 groups.

| Access path | Median query time | One-time index build |
|---|---:|---:|
| Full scan | 3.1726 ms | None |
| Covering index | 0.0184 ms | 42.33 ms |

Run `python benchmark_report.py` at the repository root. [Raw timings and query plans](benchmark.json) include all nine measured pairs after warm-up. The benchmark alternates execution order and compares every returned count and sum.

This is an in-memory SQLite 3.55.0 experiment on Linux, Python 3.12.16. The filter matches about 0.1% of rows. Frequent point lookups can justify the extra storage and write cost. A full portfolio rollup may still favor a scan. Timings do not measure distributed execution or cloud throughput.

## Spark execution

Open the [workflow runs](https://github.com/thoratdataengineer-gif/teradata-azure-data-engineering/actions/workflows/ci.yml) and select a run for the exact commit. Download `spark-evidence` within 14 days. Open `report.html` for a local dashboard of stage attempts, failed tasks, executor time and shuffle bytes. The artifact includes the physical plan, benchmark and stage metrics, plus a Spark UI screenshot when Chrome capture succeeds. Use the latest commit's summary for job outcomes.

## Managed cloud evidence

The local Spark UI is distinct from a managed cloud run. For a sandbox run, record the code SHA, runtime, input size, reconciliation counts, duration, failed stages and rerun outcome. Retain a sanitized screenshot of the job and Spark stages. Remove account IDs, workspace URLs, storage paths, tokens and personal records before sharing. Cloud resources are not provisioned by CI.
