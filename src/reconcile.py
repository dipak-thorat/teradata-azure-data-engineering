"""Compute controls from the source extracts independently of the ETL."""
import csv
import hashlib
import json
import re
from datetime import date, datetime
from pathlib import Path

DATA = Path(__file__).resolve().parents[1] / "data"


def source_ledger(folder=DATA, files=("full.csv", "incremental.csv")):
    latest = {}
    seen = {}
    for filename in files:
        with (folder / filename).open(newline="", encoding="utf-8") as source:
            for row in csv.DictReader(source):
                key = row["transaction_id"].strip()
                account = row["account_id"].strip()
                kind = row["transaction_type"].strip()
                if not key or not account or kind not in ("Deposit", "Withdrawal", "Transfer"):
                    continue
                try:
                    day = date.fromisoformat(row["business_date"].strip()).isoformat()
                except ValueError:
                    continue
                match = re.fullmatch(r"[+]?([0-9]+)(?:[.]([0-9]{1,2}))?", row["amount"].strip())
                if not match:
                    continue
                whole, fraction = match.groups()
                whole = whole.lstrip("0") or "0"
                if len(whole) > 16:
                    continue
                cents = int(whole) * 100 + int((fraction or "").ljust(2, "0"))
                try:
                    stamp = datetime.strptime(row["last_modified"].strip(), "%Y-%m-%dT%H:%M:%S")
                except ValueError:
                    continue
                entry = (account, kind, day, cents)
                if seen.setdefault((key, stamp), entry) != entry:
                    raise ValueError(f"Ambiguous source version for {key}")
                if key not in latest or stamp > latest[key][0]:
                    latest[key] = stamp, entry
    return {key: entry for key, (_, entry) in latest.items()}


def checksum(ledger):
    payload = json.dumps(sorted(ledger.items()), separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def differences(db, folder=DATA, files=("full.csv", "incremental.csv")):
    expected = source_ledger(folder, files)
    actual = {key: tuple(values) for key, *values in db.execute(
        "SELECT id, entity, category, business_date, amount_cents FROM silver")}
    if checksum(expected) == checksum(actual) and expected == actual:
        return {}
    return {key: (expected.get(key), actual.get(key))
            for key in sorted(expected.keys() | actual.keys())
            if expected.get(key) != actual.get(key)}


if __name__ == "__main__":
    from local_etl import connect, run

    with connect(":memory:") as db:
        for name in ("full", "incremental"):
            run(db, DATA / f"{name}.csv")
        issues = differences(db)
        if issues:
            raise SystemExit(issues)
        source = source_ledger()
        print("Canonical source SHA-256", checksum(source))
        print(f"Matched {len(source)} transactions, {sum(r[-1] for r in source.values())} cents")
