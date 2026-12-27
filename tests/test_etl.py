import sys, unittest, tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"src"))
from local_etl import connect, run, CONFIG, FLOOR

class PipelineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.con=connect(Path(self.tmp.name)/"test.sqlite")
    def tearDown(self):
        self.con.close();self.tmp.cleanup()
    def batch(self,name,**kwargs):
        return run(self.con,ROOT/"data"/(name+".csv"),**kwargs)
    def test_full_and_incremental(self):
        a=self.batch("full")
        self.assertEqual((a["raw"],a["valid"],a["rejected"],a["duplicates"],a["silver_count"],a["silver_total_cents"]),(26, 25, 1, 1, 24, 2212575))
        b=self.batch("incremental")
        self.assertEqual((b["raw"],b["valid"],b["rejected"],b["duplicates"],b["silver_count"],b["silver_total_cents"]),(17, 16, 1, 1, 33, 3058225))
        self.assertEqual(self.con.execute("SELECT SUM(total_cents) FROM gold").fetchone()[0],3058225)
    def test_replay(self):
        self.batch("full"); self.batch("incremental")
        self.assertEqual(self.batch("incremental")["status"],"SKIPPED")
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],33)
    def test_failure_rollback_and_retry(self):
        self.batch("full")
        before=self.con.execute("SELECT * FROM control").fetchall()
        with self.assertRaises(RuntimeError):
            self.batch("incremental",fail=True)
        self.assertEqual(self.con.execute("SELECT * FROM control").fetchall(),before)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],24)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM audit").fetchone()[0],1)
        self.assertEqual(self.batch("incremental")["silver_count"],33)
    def test_schema_mismatch(self):
        bad=Path(self.tmp.name)/"bad.csv";bad.write_text("wrong,columns\n1,2\n")
        with self.assertRaises(ValueError):run(self.con,bad)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM bronze").fetchone()[0],0)
    def test_changed_file(self):
        self.batch("full")
        path=Path(self.tmp.name)/"full.csv"
        path.write_bytes((ROOT/"data/full.csv").read_bytes()+b"\n")
        with self.assertRaises(ValueError):run(self.con,path)

    def test_offsetting_errors(self):
        from reconcile import differences
        self.batch("full")
        self.batch("incremental")
        self.assertEqual(differences(self.con), {})
        self.con.execute("UPDATE silver SET amount_cents=amount_cents+1 WHERE id='F001'")
        self.con.execute("UPDATE silver SET amount_cents=amount_cents-1 WHERE id='F002'")
        self.assertEqual(self.con.execute("SELECT SUM(amount_cents) FROM silver").fetchone()[0], 3058225)
        self.assertEqual(set(differences(self.con)), {"F001", "F002"})

    def test_missing_and_unexpected_keys(self):
        from reconcile import differences
        self.batch("full")
        self.batch("incremental")
        self.con.execute("UPDATE silver SET id='UNKNOWN' WHERE id='F001'")
        self.assertEqual(set(differences(self.con)), {"F001", "UNKNOWN"})


    def test_amount_contract(self):
        from local_etl import clean, FIELDS
        row = dict(zip(FIELDS, ["ID", "A", CONFIG["groups"][0], "2025-01-01",
                                "1", "2025-01-01T12:00:00"]))
        for amount in ("1e3", "1.000", "1_000", "-0", ".50", "1.", "10000000000000000", "NaN"):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                clean(dict(row, amount=amount))
        for amount, cents in (("+12.5", 1250), ("0", 0), ("9999999999999999.99", 10**18-1)):
            self.assertEqual(clean(dict(row, amount=amount))[4], cents)

    def test_scientific_notation_quarantined(self):
        self.batch("full")
        path = Path(self.tmp.name) / "amount.csv"
        header, row, *_ = (ROOT / "data/incremental.csv").read_text().splitlines()
        fields = row.split(",")
        fields[4] = "1e3"
        path.write_text(header + "\n" + ",".join(fields) + "\n")
        result = run(self.con, path)
        self.assertEqual((result["valid"], result["rejected"]), (0, 1))

    def test_incremental_requires_committed_full(self):
        with self.assertRaisesRegex(ValueError, "batch full"):
            self.batch("incremental")
        with self.assertRaises(RuntimeError):
            self.batch("full", fail=True)
        with self.assertRaisesRegex(ValueError, "batch full"):
            self.batch("incremental")
        self.assertEqual(self.con.execute("SELECT watermark FROM control").fetchone()[0], FLOOR)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM audit").fetchone()[0], 0)
        self.batch("full")
        self.assertEqual(self.batch("incremental")["status"], "SUCCESS")

    def test_late_and_boundary_keys_preserve_checkpoint(self):
        first = self.batch("full")
        path = Path(self.tmp.name) / "late.csv"
        header, row, *_ = (ROOT / "data/full.csv").read_text().splitlines()
        key, entity, group, day, _, _ = row.split(",")
        path.write_text(f"{header}\n"
                        f"LATE,{entity},{group},{day},2.00,2025-01-01T01:00:00\n"
                        f"EDGE,{entity},{group},{day},1.00,{first['watermark']}\n"
                        f"{key},{entity},{group},{day},999.00,2024-12-30T00:00:00\n")
        result = run(self.con, path)
        self.assertEqual(result["watermark"], first["watermark"])
        self.assertEqual(result["silver_count"], first["silver_count"] + 2)
        self.assertEqual(result["silver_total_cents"], first["silver_total_cents"] + 300)
        self.assertEqual(run(self.con, path)["status"], "SKIPPED")

    def test_raw_source_is_authoritative(self):
        from reconcile import differences, source_ledger
        self.batch("full")
        self.batch("incremental")
        folder = Path(self.tmp.name)
        for name in ("full.csv", "incremental.csv"):
            data = (ROOT / "data" / name).read_text()
            (folder / name).write_text(data.replace("5125.00", "5125.01"))
        self.assertEqual(set(differences(self.con, folder)), {"F001"})
        self.assertEqual(sum(v[-1] for v in source_ledger(folder).values()), 3058226)

    def test_conflicting_source_versions_fail(self):
        from reconcile import source_ledger
        folder = Path(self.tmp.name)
        for name in ("full.csv", "incremental.csv"):
            (folder / name).write_bytes((ROOT / "data" / name).read_bytes())
        with (folder / "incremental.csv").open("a") as out:
            out.write("F001,ACC01,Deposit,2025-01-01,1.00,2025-01-03T09:00:00\n")
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            source_ledger(folder)

if __name__ == "__main__":
    unittest.main()
