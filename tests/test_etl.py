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
        self.assertEqual((a["raw"],a["valid"],a["rejected"],a["duplicates"],a["silver_count"],a["silver_total_cents"]),(6,5,1,1,4,41575))
        b=self.batch("incremental")
        self.assertEqual((b["raw"],b["valid"],b["rejected"],b["duplicates"],b["silver_count"],b["silver_total_cents"]),(5,4,1,1,6,53075))
        self.assertEqual(self.con.execute("SELECT SUM(total_cents) FROM gold").fetchone()[0],53075)
    def test_replay(self):
        self.batch("full"); self.batch("incremental")
        self.assertEqual(self.batch("incremental")["status"],"SKIPPED")
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],6)
    def test_failure_rollback_and_retry(self):
        self.batch("full")
        before=self.con.execute("SELECT * FROM control").fetchall()
        with self.assertRaises(RuntimeError):
            self.batch("incremental",fail=True)
        self.assertEqual(self.con.execute("SELECT * FROM control").fetchall(),before)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM silver").fetchone()[0],4)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM audit").fetchone()[0],1)
        self.assertEqual(self.batch("incremental")["silver_count"],6)
    def test_schema_mismatch(self):
        bad=Path(self.tmp.name)/"bad.csv";bad.write_text("wrong,columns\n1,2\n")
        with self.assertRaises(ValueError):run(self.con,bad)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM bronze").fetchone()[0],0)
    def test_changed_file(self):
        self.batch("full")
        path=Path(self.tmp.name)/"full.csv"
        path.write_bytes((ROOT/"data/full.csv").read_bytes()+b"\n")
        with self.assertRaises(ValueError):run(self.con,path)
if __name__=="__main__":unittest.main()
