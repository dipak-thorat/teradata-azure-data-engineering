"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run

from cutover import mapped, publish


class Controls(unittest.TestCase):
    def test_cutover(self):
        db = connect(":memory:")
        self.addCleanup(db.close)
        for name in ["full", "incremental"]:
            run(db, ROOT / f"data/{name}.csv")
        db.execute("CREATE TABLE staged AS SELECT * FROM silver")
        self.assertEqual(publish(db), 33)
        db.execute("UPDATE staged SET amount_cents=amount_cents+1 WHERE id='F001'")
        db.execute("UPDATE staged SET amount_cents=amount_cents-1 WHERE id='F002'")
        db.commit()
        with self.assertRaisesRegex(ValueError, "mismatch"):
            publish(db)
        db.execute("DELETE FROM staged")
        db.execute("INSERT INTO staged SELECT * FROM silver")
        db.commit()
        with self.assertRaises(RuntimeError):
            publish(db, fail=True)
        self.assertEqual(db.execute("SELECT COUNT(*),SUM(amount_cents) FROM live").fetchone(), (33,3058225))

    def test_mapping(self):
        ts = "2026-01-01T00:00:00.123456"
        self.assertEqual(mapped("9999999999999999.99", ts), (999999999999999999, ts))
        for amt, stamp in [("1.001",ts),("10000000000000000",ts),("1",ts+"7"),("1",ts+"Z")]:
            with self.assertRaises(ValueError):
                mapped(amt, stamp)

if __name__ == "__main__":
    unittest.main(verbosity=2)
