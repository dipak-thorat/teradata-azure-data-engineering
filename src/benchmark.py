"""Time fresh in-memory loads of configurable synthetic records."""
import argparse
import csv
import platform
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from pathlib import Path
from local_etl import connect, ROOT, run


def benchmark(size, repeats):
    with TemporaryDirectory() as folder:
        path = Path(folder) / "full.csv"
        with (ROOT / "data/full.csv").open() as source:
            reader = csv.reader(source)
            header, row = next(reader), next(reader)
        with path.open("w", newline="") as target:
            writer = csv.writer(target)
            writer.writerow(header)
            writer.writerows(([f"{row[0]}-{n}", f"ENTITY{n%1000}", row[2], f"2025-01-{1+n%28:02}", f"{n%2000}.{n%100:02}", row[5]] for n in range(size)))
        times = []
        for _ in range(repeats):
            db = connect(":memory:")
            start = perf_counter()
            result = run(db, path)
            times.append(perf_counter() - start)
            db.close()
            if result["silver_count"] != size:
                raise RuntimeError(result)
        print("Python", platform.python_version(), "SQLite", sqlite3.sqlite_version, platform.system())
        print("Seconds per load:", *(round(t, 4) for t in times))
        print(f"Median {median(times):.4f} s | {size/median(times):,.0f} rows/s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.rows <= 1000000 or not 1 <= args.repeats <= 20:
        parser.error("Choose 1..1000000 rows and 1..20 repeats")
    print("Rows per run", args.rows)
    benchmark(args.rows, args.repeats)
