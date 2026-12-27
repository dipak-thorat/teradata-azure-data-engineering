"""Integration test for the same PySpark and Delta functions used by the notebook."""
import os
import sys
import tempfile
import unittest
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT / "notebooks")]
from lake import validate, merge_events, latest
from local_etl import FIELDS, ID, CONFIG, run, connect


def session(folder):
    builder = (SparkSession.builder.master("local[2]").appName("portfolio-check")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", Path(folder).resolve().as_uri())
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "true" if os.getenv("CAPTURE_SPARK") == "1" else "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


class DeltaPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.spark = session(cls.tmp.name)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        cls.tmp.cleanup()

    def valid(self, frame):
        return validate(frame, FIELDS, CONFIG["groups"])

    def test_delta_merge_and_replay(self):
        with connect(":memory:") as db:
            for name in ("full", "incremental"):
                path = ROOT / f"data/{name}.csv"
                control = run(db, path)
                valid, rejects = self.valid(self.spark.read.csv(str(path), header=True))
                self.assertEqual(rejects.count(), control["rejected"])
                winners = merge_events(self.spark, valid, ID, "silver", "versions")
                winners.unpersist()
                actual = self.spark.table("silver").agg(F.count("*"), F.sum("amount")).first()
                self.assertEqual((actual[0], int(100 * actual[1])),
                                 (control["silver_count"], control["silver_total_cents"]))
            merge_events(self.spark, valid, ID, "silver", "versions").unpersist()
            current = self.spark.table("silver")
            self.assertEqual(current.count(), control["silver_count"])
            conflict = valid.withColumn("amount", (F.col("amount")+1).cast("decimal(18,2)"))
            altered, _ = self.valid(conflict.select(*FIELDS))
            with self.assertRaisesRegex(ValueError, "DQ_CONFLICT"):
                merge_events(self.spark, altered, ID, "silver", "versions")
            self.assertEqual(int(100*self.spark.table("silver").agg(F.sum("amount")).first()[0]),
                             control["silver_total_cents"])

    def test_input_contract_and_conflict(self):
        good = ["event", "entity", CONFIG["groups"][0], "2025-03-01", "5.00", "2025-03-01T01:02:03"]
        raw = self.spark.createDataFrame([good, good, [*good[:4], "7.00", good[-1]],
                                          [None, *good[1:]], [*good[:4], "1e2", good[-1]]], FIELDS)
        valid, bad = self.valid(raw)
        self.assertEqual(bad.count(), 2)
        with self.assertRaisesRegex(ValueError, "DQ_CONFLICT"):
            latest(valid, ID)
        with self.assertRaisesRegex(ValueError, "DQ_SCHEMA"):
            self.valid(raw.drop("amount"))
