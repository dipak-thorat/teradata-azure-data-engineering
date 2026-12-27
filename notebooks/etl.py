# Databricks notebook source
# Import this file as a Python notebook. Run on a UC-enabled Databricks Runtime.
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
from datetime import datetime, timedelta
import json, re

ID, ENTITY, CAT = 'transaction_id', 'account_id', 'transaction_type'
GROUPS = ['Deposit', 'Withdrawal', 'Transfer']
FIELDS = [ID, ENTITY, CAT, "business_date", "amount", "last_modified"]
PROJECT = 1

# COMMAND ----------
# ADF passes these widgets; CSV mode also allows a manual smoke test.
for key,default in {
    "jdbc_partitions":"1", "mode":"csv", "input_path":"", "lake_root":"", "catalog":"", "schema":"",
    "run_id":"manual_full", "old_watermark":"1900-01-01T00:00:00", "expected_rows":"-1",
    "td_url":"", "secret_scope":"", "td_user_key":"teradata-user",
    "td_password_key":"teradata-password"
}.items():
    dbutils.widgets.text(key,default)
def arg(key): return dbutils.widgets.get(key)
def ident(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",value):
        raise ValueError("Invalid catalog/schema identifier")
    return value
mode, run_id = arg("mode"),arg("run_id")
if not re.fullmatch(r"[A-Za-z0-9_-]+",run_id): raise ValueError("Invalid run id")
lake=arg("lake_root").rstrip("/")
if not lake: raise ValueError("Set the ADLS Gen2 abfss URI as lake_root")
ns=f"{ident(arg('catalog'))}.{ident(arg('schema'))}"
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.ansi.enabled","true")
spark.conf.set("spark.sql.parquet.outputTimestampType","TIMESTAMP_MICROS")
def table(name): return f"{ns}.{name}"
# The admin creates the schema and grants CREATE TABLE / MODIFY before running.
upper=arg("old_watermark")
def ts(value):
    # Timestamp text is validated before being inserted into source SQL.
    return datetime.fromisoformat(value.replace("Z","+00:00")).strftime("%Y-%m-%d %H:%M:%S.%f")
if mode=="teradata" and PROJECT==1:
    # Re-read an inclusive overlap even when MAX(last_modified) is unchanged.
    checkpoint = datetime.fromisoformat(arg("old_watermark").replace("Z", "+00:00"))
    lower = (checkpoint - timedelta(hours=48)).isoformat()
    url=arg("td_url")
    if not url.startswith("jdbc:teradata://"): raise ValueError("Set Teradata JDBC URL with TLS")
    # Add the approved Teradata JDBC jar to compute. Scope is backed by Key Vault.
    def jdbc(query, partitions=1):
        reader = (spark.read.format("jdbc").option("url",url)
            .option("driver","com.teradata.jdbc.TeraDriver")
            .option("user",dbutils.secrets.get(arg("secret_scope"),arg("td_user_key")))
            .option("password",dbutils.secrets.get(arg("secret_scope"),arg("td_password_key")))
            .option("fetchsize","10000"))
        if partitions == 1:
            return reader.option("query", query).load()
        # Split only within the filtered source window. Bounds determine stride.
        return (reader.option("dbtable", f"({query}) AS tx_window")
                .option("partitionColumn", "last_modified")
                .option("lowerBound", ts(lower))
                .option("upperBound", ts(upper))
                .option("numPartitions", str(partitions)).load())
    maximum=jdbc("SELECT MAX(last_modified) AS upper_ts FROM demo_source.financial_transactions").first()[0]
    if maximum is not None and ts(str(maximum)) > ts(upper):
        upper=maximum.isoformat()
    partitions = int(arg("jdbc_partitions"))
    if not 1 <= partitions <= 8:
        raise ValueError("Choose 1 to 8 JDBC partitions")
    if ts(upper) <= ts(arg("old_watermark")):
        partitions = 1
    raw=jdbc(f"SELECT {','.join(FIELDS)} FROM demo_source.financial_transactions "
             f"WHERE last_modified >= TIMESTAMP '{ts(lower)}' "
             f"AND last_modified <= TIMESTAMP '{ts(upper)}'", partitions)
elif mode=="parquet":
    raw=spark.read.parquet(arg("input_path"))
elif mode=="csv":
    raw=spark.read.option("header",True).option("mode","FAILFAST").csv(arg("input_path"))
else:
    raise ValueError("Unsupported source mode")
raw=raw.toDF(*[name.lower() for name in raw.columns])
if set(raw.columns)!=set(FIELDS): raise ValueError(f"Unexpected schema: {raw.columns}")
# Archive the original input in Bronze; banking already lands its original files in Bronze.
raw=raw.cache()
raw.count()
if PROJECT!=2:
    # retail's ADF already writes immutable Parquet; don't copy it again.
    if not (PROJECT==0 and mode=="parquet"):
        raw.write.mode("overwrite").parquet(f"{lake}/bronze/{run_id}")
# Convert input to canonical raw strings, then safely validate/cast.
original=raw
raw=raw.select(*[F.col(k).cast("string").alias(k) for k in FIELDS]).cache()
raw_count=raw.count()
expected=int(arg("expected_rows"))
if expected>=0 and raw_count!=expected: raise RuntimeError("ADF copied count != Bronze count")
clean=(raw.select(*[F.trim(F.col(k)).alias(k) for k in FIELDS])
    .withColumn("parsed_day",F.expr("try_cast(business_date as date)"))
    .withColumn("parsed_ts",F.expr("try_cast(last_modified as timestamp)"))
    .withColumn("parsed_amount",F.expr("try_cast(amount as decimal(18,2))")))
good=(F.col(ID).isNotNull() & (F.length(ID)>0) & F.col(ENTITY).isNotNull() &
      (F.length(ENTITY)>0) & F.col(CAT).isin(GROUPS) &
      F.col("parsed_day").isNotNull() & F.col("parsed_ts").isNotNull() &
      F.col("amount").rlike(r"^[+]?[0-9]+(\.[0-9]{1,2})?\z") &
      F.col("parsed_amount").isNotNull() & (F.col("parsed_amount")>=0))
good=F.coalesce(good,F.lit(False))
rejects=clean.filter(~good).select(*FIELDS).withColumn("reason",F.lit("invalid key/category/date/timestamp/amount"))
reject_count=rejects.count()
rejects.write.format("delta").mode("overwrite").save(f"{lake}/quarantine/{run_id}")
# Source watermark must not silently skip records with missing timestamp.
if PROJECT in (0,1) and mode!="csv" and clean.filter(F.col("parsed_ts").isNull()).limit(1).count():
    raise RuntimeError("Missing source watermark; contact source owner")
valid=(clean.filter(good).select(ID,ENTITY,CAT,F.col("parsed_day").alias("business_date"),
          F.col("parsed_amount").alias("amount"),F.col("parsed_ts").alias("last_modified"))
    .withColumn("row_hash",F.sha2(F.to_json(F.struct(*[F.col(x) for x in FIELDS])),256)))
valid_count=valid.count()
window=Window.partitionBy(ID).orderBy(F.desc("last_modified"),F.desc("row_hash"))
unique=valid.withColumn("rn",F.row_number().over(window)).filter("rn=1").drop("rn").cache()
unique_count=unique.count()
if raw_count!=valid_count+reject_count: raise RuntimeError("Raw count reconciliation failed")
# COMMAND ----------
# Delta MERGE inserts new business keys and updates changed ones; old records cannot overwrite newer data.
if not spark.catalog.tableExists(table("silver")):
    unique.limit(0).write.format("delta").saveAsTable(table("silver"))
target=DeltaTable.forName(spark,table("silver"))
(target.alias("t").merge(unique.alias("s"),f"t.{ID}=s.{ID}")
    .whenMatchedUpdateAll(condition="s.last_modified > t.last_modified OR (s.last_modified = t.last_modified AND s.row_hash > t.row_hash)")
    .whenNotMatchedInsertAll().execute())
silver=spark.table(table("silver"))
if silver.groupBy(ID).count().filter("count > 1").limit(1).count(): raise RuntimeError("Silver duplicate key")
# Gold is rebuilt from complete Silver, not only current batch (prevents double-counting).
gold=silver.groupBy("business_date",CAT).agg(F.count("*").alias("record_count"),F.sum("amount").alias("total_amount"))
gold.write.format("delta").mode("overwrite").saveAsTable(table("gold_daily"))
ss=silver.agg(F.count("*"),F.coalesce(F.sum("amount"),F.lit(0))).first()
gs=gold.agg(F.coalesce(F.sum("record_count"),F.lit(0)),F.coalesce(F.sum("total_amount"),F.lit(0))).first()
if tuple(ss)!=tuple(gs): raise RuntimeError("Silver/Gold count or amount mismatch")
result={"run_id":run_id,"upper":upper,"raw":raw_count,"valid":valid_count,"rejected":reject_count,
        "duplicates":valid_count-unique_count,"silver_count":ss[0],"silver_total":str(ss[1])}
# Finance: fact/dimension snapshots are exported for Synapse to stage and publish.
if PROJECT==1:
    fact=silver.select(*FIELDS)
    dim=silver.select(ENTITY).distinct()
    fact.write.format("delta").mode("overwrite").saveAsTable(table("gold_fact"))
    dim.write.format("delta").mode("overwrite").saveAsTable(table("gold_dim_account"))
    fact.write.mode("overwrite").parquet(f"{lake}/warehouse_export/{run_id}/fact")
    dim.write.mode("overwrite").parquet(f"{lake}/warehouse_export/{run_id}/dim")
    result["dim_count"]=dim.count()
# Keep audit on own storage; never log credentials or actual rejected rows.
spark.createDataFrame([(run_id,json.dumps(result))],["run_id","metrics"]).write.mode("overwrite").json(f"{lake}/audit/{run_id}")
raw.unpersist();original.unpersist();unique.unpersist()
dbutils.notebook.exit(json.dumps(result))
