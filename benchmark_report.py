"""Time the same selective report on a scan and a covering index."""
import json
import platform
import sqlite3
from statistics import median
from time import perf_counter_ns

SCHEMA = 'account_id INTEGER, period INTEGER, movement_cents INTEGER'
KEY = 'account_id'
MEASURE = 'movement_cents'
ROWS = 100_000


def measure(size=ROWS, rounds=9):
    db = sqlite3.connect(":memory:")
    try:
        db.execute(f"CREATE TABLE detail ({SCHEMA})")
        db.executemany("INSERT INTO detail VALUES (?,?,?)",
                       ((i % 997, (i // 997) % 12, (i * 17) % 100000) for i in range(size)))
        query = f"SELECT period, count(*), sum({MEASURE}) FROM detail {{}} WHERE {KEY}=? GROUP BY period ORDER BY period"
        start = perf_counter_ns()
        db.execute(f"CREATE INDEX lookup ON detail ({KEY}, period, {MEASURE})")
        build_ms = (perf_counter_ns() - start) / 1e6
        sql = [query.format("NOT INDEXED"), query.format("INDEXED BY lookup")]
        plans = [[r[-1] for r in db.execute("EXPLAIN QUERY PLAN " + q, (42,))] for q in sql]
        times = [[], []]
        for trial in range(rounds + 1):
            result = [None, None]
            for variant in ((0, 1) if trial % 2 else (1, 0)):
                start = perf_counter_ns()
                result[variant] = db.execute(sql[variant], (42,)).fetchall()
                if trial:
                    times[variant].append((perf_counter_ns() - start) / 1e6)
            if result[0] != result[1] or not result[0]:
                raise RuntimeError("Report mismatch or empty sample")
        return dict(engine="SQLite " + sqlite3.sqlite_version, python=platform.python_version(),
                    platform=platform.system(), rows=size, pairs=rounds, query=sql, plans=plans,
                    build_ms=round(build_ms, 4), scan_ms=round(median(times[0]), 4),
                    indexed_ms=round(median(times[1]), 4), matched=sum(r[1] for r in result[0]),
                    groups=len(result[0]), timings_ms=times)
    finally:
        db.close()


if __name__ == "__main__":
    print(json.dumps(measure(), indent=2))
