"""Run a configured sequence of local batches and emit JSON monitoring events."""
import argparse
import json
import sqlite3
import time
from contextlib import closing
from local_etl import ROOT, connect, run, export, VersionConflict


def execute(policy, dest):
    dest.mkdir(parents=True, exist_ok=True)
    with closing(connect(dest / "warehouse.sqlite")) as db:
        for name in policy["files"]:
            path = ROOT / "data" / name
            if path.resolve().parent != (ROOT / "data").resolve() or path.suffix != ".csv":
                raise ValueError("Invalid input file")
            for attempt in range(1, policy["attempts"] + 1):
                start = time.perf_counter()
                result = {"batch": name, "status": "INTERRUPTED"}
                try:
                    result = run(db, path, max_reject_rate=policy["max_reject_rate"],
                                 sla_seconds=policy["sla_seconds"])
                except Exception as exc:
                    retry = (isinstance(exc, sqlite3.OperationalError)
                             and "locked" in str(exc) and attempt < policy["attempts"])
                    code = ("DQ_CONFLICT" if isinstance(exc, VersionConflict) else
                            "DQ_REJECT_RATE" if str(exc).startswith("DQ_REJECT_RATE") else
                            type(exc).__name__)
                    result = dict(batch=name, status="RETRY" if retry else "FAILED", error=code,
                                  duration_ms=round((time.perf_counter()-start)*1000, 2))
                    if not retry:
                        raise
                finally:
                    event = json.dumps(dict(result, attempt=attempt, timestamp=int(time.time())))
                    print(event)
                    with (dest / "events.jsonl").open("a") as log:
                        log.write(event + "\n")
                if result["status"] != "RETRY":
                    break
                time.sleep(2 ** (attempt - 1))
        export(db, dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--environment", choices=["dev", "test", "prod"], default="dev")
    args = parser.parse_args()
    policy = json.loads((ROOT / "config.json").read_text())["profiles"][args.environment]
    execute(policy, ROOT / "output" / args.environment)
