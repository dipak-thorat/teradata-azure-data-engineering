"""Time fresh in-memory loads of 10,000 unique synthetic records."""
import csv
import platform
import sqlite3
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from pathlib import Path
from local_etl import connect, ROOT, run


def benchmark():
    with TemporaryDirectory() as folder:
        path = Path(folder) / "benchmark.csv"
        with (ROOT / "data/full.csv").open() as source:
            reader = csv.reader(source)
            header, row = next(reader), next(reader)
        with path.open("w", newline="") as target:
            writer = csv.writer(target)
            writer.writerow(header)
            writer.writerows([[f"{row[0]}-{n}", *row[1:]] for n in range(10000)])
        times = []
        for _ in range(5):
            db = connect(":memory:")
            start = perf_counter()
            result = run(db, path)
            times.append(perf_counter() - start)
            db.close()
            if result["silver_count"] != 10000:
                raise RuntimeError(result)
        print("Python", platform.python_version(), "SQLite", sqlite3.sqlite_version, platform.system())
        print("Seconds per load:", *(round(t, 4) for t in times))
        print(f"Median {median(times):.4f} s | {10000/median(times):,.0f} rows/s")


if __name__ == "__main__":
    benchmark()
