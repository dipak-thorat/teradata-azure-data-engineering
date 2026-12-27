"""Offline reference implementation: Python + SQLite, no paid Azure account.
Azure Spark implementation lives in notebooks/etl.py.
"""
import re
import argparse, csv, hashlib, json, sqlite3
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config.json").read_text())
ID, ENTITY, CAT = (CONFIG[k] for k in ("id", "entity", "category"))
FIELDS = [ID, ENTITY, CAT, "business_date", "amount", "last_modified"]
FLOOR = "1900-01-01T00:00:00"

def parse_ts(s):
    t = datetime.strptime(s.strip(), "%Y-%m-%dT%H:%M:%S")
    return t.isoformat(timespec="seconds")

def clean(row):
    key, entity, category = (row[x].strip() for x in (ID, ENTITY, CAT))
    if not key or not entity or category not in CONFIG["groups"]:
        raise ValueError("missing key/entity or unknown category")
    day = date.fromisoformat(row["business_date"].strip()).isoformat()
    modified = parse_ts(row["last_modified"])
    raw = row["amount"].strip()
    # Match the decimal(18,2) contract in the Databricks notebook.
    if not re.fullmatch(r"[+]?[0-9]+(?:[.][0-9]{1,2})?", raw):
        raise ValueError("invalid amount format")
    value = Decimal(raw)
    if not value.is_finite() or value < 0 or value >= Decimal("10000000000000000") or value != value.quantize(Decimal(".01")):
        raise ValueError("invalid amount (non-negative decimal with max 2 places)")
    cents = int(value * 100)
    if cents > 9_000_000_000_000_000_000:
        raise ValueError("amount outside demo range")
    digest = hashlib.sha256(json.dumps([key,entity,category,day,cents,modified], separators=(",", ":")).encode()).hexdigest()
    return key, entity, category, day, cents, modified, digest

def connect(path):
    con = sqlite3.connect(path)
    con.executescript("""
    CREATE TABLE IF NOT EXISTS bronze(batch TEXT, row_no INTEGER, raw TEXT, PRIMARY KEY(batch,row_no));
    CREATE TABLE IF NOT EXISTS rejects(batch TEXT, row_no INTEGER, raw TEXT, reason TEXT, PRIMARY KEY(batch,row_no));
    CREATE TABLE IF NOT EXISTS silver(id TEXT PRIMARY KEY, entity TEXT NOT NULL,
        category TEXT NOT NULL, business_date TEXT NOT NULL, amount_cents INTEGER NOT NULL,
        last_modified TEXT NOT NULL, row_hash TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS audit(batch TEXT PRIMARY KEY, digest TEXT, upper_watermark TEXT,
        raw_count INTEGER, valid_count INTEGER, rejected_count INTEGER, duplicate_count INTEGER);
    CREATE TABLE IF NOT EXISTS control(id INTEGER PRIMARY KEY CHECK(id=1), watermark TEXT NOT NULL);
    INSERT OR IGNORE INTO control VALUES(1,'1900-01-01T00:00:00');
    CREATE VIEW IF NOT EXISTS gold AS
        SELECT business_date, category, COUNT(*) AS record_count, SUM(amount_cents) AS total_cents
        FROM silver GROUP BY business_date,category;
    """)
    return con

def run(con, file, fail=False):
    payload = file.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    batch = file.name
    if batch != "full.csv" and not con.execute(
        "SELECT 1 FROM audit WHERE batch='full.csv'"
    ).fetchone():
        raise ValueError("Run --batch full successfully before incremental loads")
    previous = con.execute("SELECT digest FROM audit WHERE batch=?", (batch,)).fetchone()
    if previous:
        if previous[0] != digest:
            raise ValueError("Previously processed file changed; use a new immutable batch name")
        return {"batch":batch, "status":"SKIPPED"}
    with file.open(newline="",encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != FIELDS:
            raise ValueError("Schema mismatch: " + str(reader.fieldnames))
        rows = list(reader)
        for line, row in enumerate(rows, 2):
            if None in row or None in row.values():
                raise ValueError(f"Schema mismatch at record {line}")
    old = con.execute("SELECT watermark FROM control WHERE id=1").fetchone()[0]
    # Each immutable file is already a delta. Read late arrivals even when
    # the upper timestamp is unchanged. The upsert rejects stale versions.
    upper = max([old] + [parse_ts(row["last_modified"]) for row in rows])
    winners, rejected, valid = {}, [], 0
    for n,row in enumerate(rows, 1):
        try:
            item = clean(row)
        except (ValueError, InvalidOperation, OverflowError, TypeError, AttributeError) as exc:
            rejected.append((batch,n,json.dumps(row),str(exc)))
            continue
        valid += 1
        if item[0] not in winners or item[5:] > winners[item[0]][5:]:
            winners[item[0]] = item
    with con:
        con.executemany("INSERT INTO bronze VALUES(?,?,?)", [(batch,n,json.dumps(r)) for n,r in enumerate(rows,1)])
        con.executemany("INSERT INTO rejects VALUES(?,?,?,?)", rejected)
        con.executemany("""
        INSERT INTO silver VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET entity=excluded.entity, category=excluded.category,
            business_date=excluded.business_date, amount_cents=excluded.amount_cents,
            last_modified=excluded.last_modified,row_hash=excluded.row_hash
        WHERE (excluded.last_modified,excluded.row_hash) > (silver.last_modified,silver.row_hash)
        """, winners.values())
        assert len(rows) == valid + len(rejected)
        silver_count,silver_sum = con.execute("SELECT COUNT(*),COALESCE(SUM(amount_cents),0) FROM silver").fetchone()
        gold_count,gold_sum = con.execute("SELECT COALESCE(SUM(record_count),0),COALESCE(SUM(total_cents),0) FROM gold").fetchone()
        if (silver_count,silver_sum) != (gold_count,gold_sum):
            raise RuntimeError("Gold reconciliation failed")
        if fail:
            raise RuntimeError("Simulated failure before checkpoint")
        con.execute("INSERT INTO audit VALUES(?,?,?,?,?,?,?)",(batch,digest,upper,len(rows),valid,len(rejected),valid-len(winners)))
        if CONFIG["mode"]=="watermark":
            con.execute("UPDATE control SET watermark=? WHERE id=1",(upper,))
    return {"batch":batch,"status":"SUCCESS","raw":len(rows),"valid":valid,"rejected":len(rejected),"duplicates":valid-len(winners),"silver_count":silver_count,"silver_total_cents":silver_sum,"watermark":upper}

def export(con,dest):
    dest.mkdir(parents=True,exist_ok=True)
    for name,query in {
        "silver": f"SELECT id AS {ID},entity AS {ENTITY},category AS {CAT},business_date,amount_cents,last_modified FROM silver ORDER BY id",
        "gold": f"SELECT business_date,category AS {CAT},record_count,total_cents FROM gold ORDER BY business_date,category",
        "audit":"SELECT * FROM audit ORDER BY rowid",
        "rejects":"SELECT * FROM rejects ORDER BY batch,row_no"
    }.items():
        cursor=con.execute(query)
        with (dest/(name+".csv")).open("w",newline="",encoding="utf-8") as f:
            w=csv.writer(f);w.writerow([d[0] for d in cursor.description]);w.writerows(cursor)

if __name__ == "__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--output",type=Path,default=ROOT/"output")
    parser.add_argument("--batch",choices=["full","incremental","all"],default="all")
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=True)
    with connect(args.output/"warehouse.sqlite") as con:
        for name in (["full","incremental"] if args.batch=="all" else [args.batch]):
            try:
                print(json.dumps(run(con, ROOT / "data" / (name + ".csv"))))
            except ValueError as exc:
                parser.error(str(exc))
        export(con,args.output)
