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

if __name__=="__main__":unittest.main()
