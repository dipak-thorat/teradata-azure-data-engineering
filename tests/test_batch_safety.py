import csv
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run, VersionConflict, FIELDS, CONFIG


class BatchSafety(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = connect(":memory:")
        self.addCleanup(self.db.close)
        run(self.db, ROOT / "data/full.csv")
        with (ROOT / "data/full.csv").open() as f:
            self.row = list(csv.reader(f))[1]

    def batch(self, *rows, name="delta.csv"):
        path = Path(self.tmp.name) / name
        with path.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerows([FIELDS, *rows])
        return path

    def snapshot(self):
        return list(self.db.iterdump())

    def test_same_batch_even_when_superseded(self):
        row = ["X", *self.row[1:]]
        other = [*row[:4], "0.01", row[-1]]
        later = [*row[:-1], "2026-01-02T00:00:00"]
        for rows in [(row, later, other), (other, row, later)]:
            before = self.snapshot()
            with self.assertRaises(VersionConflict):
                run(self.db, self.batch(*rows))
            self.assertEqual(self.snapshot(), before)

    def test_persisted_version_conflict_and_recovery(self):
        before = self.snapshot()
        with self.assertRaises(VersionConflict):
            run(self.db, self.batch([*self.row[:4], "0.01", self.row[-1]]))
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(run(self.db, self.batch(self.row))["status"], "SUCCESS")

    def test_conflict_with_historical_version(self):
        run(self.db, self.batch([*self.row[:-1], "2026-01-02T00:00:00"]))
        before = self.snapshot()
        with self.assertRaises(VersionConflict):
            run(self.db, self.batch([self.row[0], "OTHER", *self.row[2:]], name="late.csv"))
        self.assertEqual(self.snapshot(), before)

    def test_normalized_duplicate(self):
        equivalent = [*self.row[:4], "+" + self.row[4], self.row[-1]]
        result = run(self.db, self.batch(self.row, equivalent))
        self.assertEqual(result["duplicates"], 1)

    def test_threshold_is_transactional(self):
        before = self.snapshot()
        invalid = [*self.row[:4], "", self.row[-1]]
        with self.assertRaisesRegex(ValueError, "DQ_REJECT_RATE"):
            run(self.db, self.batch(self.row, invalid), max_reject_rate=0.49)
        self.assertEqual(before, self.snapshot())
        result = run(self.db, self.batch(self.row, invalid), max_reject_rate=0.5)
        self.assertEqual(result["reject_rate"], 0.5)

    def test_f001_regression(self):
        before = self.snapshot()
        with (ROOT / "data/incremental.csv").open() as f:
            rows = list(csv.reader(f))[1:]
        rows.append(["F001", "ACC01", "Deposit", "2025-01-01", "1.00", "2025-01-03T09:00:00"])
        with self.assertRaises(VersionConflict):
            run(self.db, self.batch(*rows, name="incremental.csv"))
        self.assertEqual(before, self.snapshot())
        result = run(self.db, ROOT / "data/incremental.csv")
        self.assertEqual(result["silver_total_cents"], 3058225)

    def test_reconciliation_precedes_checkpoint(self):
        with self.db:
            self.db.execute("UPDATE silver SET amount_cents=1 WHERE id='F002'")
        before = self.snapshot()
        with self.assertRaisesRegex(RuntimeError, "DQ_LEDGER"):
            run(self.db, ROOT / "data/incremental.csv")
        self.assertEqual(before, self.snapshot())

    def test_environment_and_deployment_contract(self):
        import json
        profiles = CONFIG["profiles"]
        self.assertEqual(set(profiles), {"dev", "test", "prod"})
        template = json.loads((ROOT / "deployment/arm-template.json").read_text())
        for profile in profiles:
            params = json.loads((ROOT / f"deployment/{profile}.example.json").read_text())
            self.assertFalse(set(params["parameters"]) - set(template["parameters"]))
        for path in (ROOT / "adf").glob("PL_*.json"):
            expected = json.loads(path.read_text())
            pipeline = next(r for r in template["resources"] if f"/{path.stem}'" in r["name"])
            self.assertEqual(expected["properties"], pipeline["properties"])

    def test_bad_timestamp_is_quarantined(self):
        invalid = [*self.row[:-1], "bad-time"]
        good = ["NEW", *self.row[1:]]
        result = run(self.db, self.batch(good, invalid), max_reject_rate=0.5)
        self.assertEqual((result["valid"], result["rejected"]), (1, 1))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM rejects WHERE batch='delta.csv'").fetchone()[0], 1)

    def test_rejected_future_row_cannot_advance_watermark(self):
        invalid = [*self.row[:-2], "-1", "2099-12-31T23:59:59"]
        valid = ["NEW", *self.row[1:-1], "2026-02-01T00:00:00"]
        result = run(self.db, self.batch(valid, invalid))
        self.assertEqual(result["watermark"], valid[-1])

    def test_reference_ignores_invalid_time(self):
        from reconcile import source_ledger
        path = self.batch(self.row, ["X", *self.row[1:-1], "bad-time"])
        self.assertEqual(list(source_ledger(path.parent, [path.name])), [self.row[0]])
