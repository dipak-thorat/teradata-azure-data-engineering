"""Execute the repository's SQL against a disposable copy of the local demo."""
import csv
import sqlite3
from pathlib import Path
from local_etl import CAT, ENTITY, ID, ROOT, connect, run


def queries(db, filename):
    # The checked files contain SELECT statements and single-line comments.
    lines = (ROOT / "sql" / filename).read_text(encoding="utf-8").splitlines()
    sql = "\n".join(line for line in lines if not line.lstrip().startswith("--"))
    return [db.execute(stmt).fetchall() for stmt in sql.split(";") if stmt.strip()]


def check(actual, expected, label):
    if actual != expected:
        raise RuntimeError(f"{label}: expected {expected!r}, got {actual!r}")


def validate():
    with connect(":memory:") as warehouse, sqlite3.connect(":memory:") as db:
        for name in ("full", "incremental"):
            result = run(warehouse, ROOT / "data" / f"{name}.csv")
        # Use the reporting schema with integer cents for exact comparisons.
        db.execute(f"CREATE TABLE silver ({ID} TEXT, {ENTITY} TEXT, amount INTEGER)")
        db.execute(f"CREATE TABLE gold_daily (business_date TEXT, {CAT} TEXT, "
                   "record_count INTEGER, total_amount INTEGER)")
        db.executemany("INSERT INTO silver VALUES (?,?,?)",
                       warehouse.execute("SELECT id, entity, amount_cents FROM silver"))
        db.executemany("INSERT INTO gold_daily VALUES (?,?,?,?)",
                       warehouse.execute("SELECT * FROM gold"))
        duplicates, invalid, silver, gold = queries(db, "quality_checks.sql")
        check(duplicates, [], "duplicate keys")
        check(invalid, [(0,)], "invalid rows")
        check(silver, [(result["silver_count"], result["silver_total_cents"])], "Silver totals")
        check(gold, silver, "Gold totals")
        daily, totals = queries(db, "analytics.sql")
        check(daily, warehouse.execute(
            "SELECT * FROM gold ORDER BY business_date, category").fetchall(), "daily report")
        check(totals, warehouse.execute(
            "SELECT category, SUM(amount_cents), COUNT(*) FROM silver "
            "GROUP BY category ORDER BY 2 DESC, category").fetchall(), "category report")
        print(f"SQL checks passed for {len(daily)} daily groups and {len(totals)} categories")
        db.execute("CREATE TABLE financial_transactions (transaction_id TEXT, last_modified TEXT)")
        latest = {}
        for name in ("full", "incremental"):
            with (ROOT / "data" / f"{name}.csv").open(newline="") as source:
                for row in csv.DictReader(source):
                    key, stamp = row["transaction_id"], row["last_modified"]
                    db.execute("INSERT INTO financial_transactions VALUES (?,?)", (key, stamp))
                    latest[key] = max(latest.get(key, ""), stamp)
        all_keys, recent = queries(db, "dialect_mapping.sql")
        check(all_keys, sorted(latest.items()), "latest source timestamps")
        ordered = sorted(sorted(latest.items()), key=lambda item: item[1], reverse=True)
        check(recent, ordered[:10], "ten most recent transactions")
        print(f"Validated latest timestamps for {len(all_keys)} raw keys and top ten ordering")


if __name__ == "__main__":
    validate()
