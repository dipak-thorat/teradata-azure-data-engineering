"""Collect plans and timings with or without an adaptive shuffle."""
import argparse
import tempfile
from time import perf_counter
from test_delta import session
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--rows", type=int, default=100000)
args = parser.parse_args()
with tempfile.TemporaryDirectory() as folder:
    spark = session(folder)
    try:
        source = spark.range(args.rows).selectExpr(
            "case when id % 10 < 7 then 0 else id % 1000 end as account",
            "id % 50000 as cents").cache()
        source.count()
        spark.conf.set("spark.sql.shuffle.partitions", "16")
        reference = None
        for adaptive in ("false", "true"):
            spark.conf.set("spark.sql.adaptive.enabled", adaptive)
            grouped = source.groupBy("account").agg(F.sum("cents").alias("total"))
            for trial in range(4):
                start = perf_counter()
                result = sorted(grouped.collect())
                if reference is None:
                    reference = result
                if reference != result:
                    raise RuntimeError("Aggregation drift")
                print("AQE", adaptive, "trial", trial, "seconds", round(perf_counter()-start, 4))
            grouped.explain("formatted")
        # Salt the hot account, then combine partial sums. Compare every account.
        salted = (source.withColumn("salt", F.pmod("cents", F.lit(13)))
                  .groupBy("account", "salt").agg(F.sum("cents").alias("partial"))
                  .groupBy("account").agg(F.sum("partial").alias("total")))
        if sorted(salted.collect()) != reference:
            raise RuntimeError("skew mitigation changed totals")
        salted.explain("formatted")
        from spark_capture import capture
        capture(spark, grouped)
    finally:
        spark.stop()
