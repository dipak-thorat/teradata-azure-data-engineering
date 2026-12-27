"""Validate a staged ledger before replacing the local reporting snapshot."""
from datetime import datetime
from decimal import Decimal
from reconcile import source_ledger


def mapped(amount, stamp):
    value = Decimal(amount)
    if not value.is_finite() or value < 0 or value >= 10**16 or value.as_tuple().exponent < -2:
        raise ValueError("DECIMAL(18,2)")
    dt = datetime.fromisoformat(stamp)
    if dt.tzinfo or len(stamp.split(".")[-1]) > 6 and "." in stamp:
        raise ValueError("expected naive UTC at microsecond precision")
    return int(value * 100), dt.isoformat(timespec="microseconds")


def publish(db, fail=False):
    expected = source_ledger()
    db.execute("CREATE TABLE IF NOT EXISTS live AS SELECT * FROM staged WHERE 0")
    with db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute("SELECT id,entity,category,business_date,amount_cents FROM staged").fetchall()
        actual = {r[0]: tuple(r[1:]) for r in rows}
        if not expected or len(rows) != len(actual) or actual != expected:
            raise ValueError("staged ledger mismatch")
        db.execute("DELETE FROM live")
        if fail:
            raise RuntimeError("interrupted cutover")
        db.execute("INSERT INTO live SELECT * FROM staged")
    return len(rows)
