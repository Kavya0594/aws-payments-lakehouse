# AWS Glue 4.0+ Spark job. Arguments: --JOB_NAME --SOURCE_PATH --CHARGEBACKS_PATH
# --TARGET_PATH --RUN_ID --ALLOWED_LATENESS_DAYS
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "CHARGEBACKS_PATH", "TARGET_PATH", "RUN_ID", "ALLOWED_LATENESS_DAYS"])
sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

source_path = args["SOURCE_PATH"].rstrip("/")
target_path = args["TARGET_PATH"].rstrip("/")
run_id = args["RUN_ID"]
allowed_lateness_days = int(args["ALLOWED_LATENESS_DAYS"])

raw = spark.read.json(source_path)
(raw.withColumn("_run_id", F.lit(run_id))
    .withColumn("_ingested_at", F.current_timestamp())
    .write.mode("append").format("parquet").save(f"{target_path}/bronze/run_id={run_id}"))

# Idempotent event key handling, followed by transaction-version state selection.
event_window = Window.partitionBy("event_id").orderBy(F.col("ingested_at").desc())
unique_events = (raw.withColumn("_event_rank", F.row_number().over(event_window))
                 .filter(F.col("_event_rank") == 1).drop("_event_rank")
                 .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
                 .withColumn("event_version", F.col("event_version").cast("int"))
                 .withColumn("event_ts", F.to_timestamp("event_ts"))
                 .withColumn("event_date", F.to_date("event_ts")))

reason = F.concat_ws("|",
    F.when(F.col("event_id").isNull(), "missing_event_id"),
    F.when(F.col("transaction_id").isNull(), "missing_transaction_id"),
    F.when(F.col("amount").isNull(), "invalid_amount"),
    F.when(F.col("amount") <= 0, "non_positive_amount"),
    F.when(~F.upper("event_type").isin("AUTH", "CAPTURE", "REVERSAL"), "unsupported_event_type"),
    F.when(~F.upper("status").isin("APPROVED", "DECLINED", "REVERSED"), "unsupported_status"),
    F.when(F.length("currency") != 3, "invalid_currency"),
    F.when(F.length("country") != 2, "invalid_country"))
classified = unique_events.withColumn("quarantine_reasons", reason)
valid = classified.filter(F.col("quarantine_reasons") == "")
invalid = classified.filter(F.col("quarantine_reasons") != "")
invalid.write.mode("overwrite").json(f"{target_path}/silver/quarantine/run_id={run_id}")

transaction_window = Window.partitionBy("transaction_id").orderBy(F.col("event_version").desc(), F.col("event_ts").desc(), F.col("ingested_at").desc())
current = (valid.withColumn("_txn_rank", F.row_number().over(transaction_window))
           .filter(F.col("_txn_rank") == 1).drop("_txn_rank"))
watermark = current.select(F.date_sub(F.max("event_date"), allowed_lateness_days).alias("watermark_date")).first()["watermark_date"]
current = current.withColumn("late_arrival", F.col("event_date") < F.lit(watermark))
current.filter("late_arrival").write.mode("overwrite").json(f"{target_path}/silver/late_arrivals/run_id={run_id}")

chargebacks = spark.read.option("header", True).csv(args["CHARGEBACKS_PATH"])
chargeback_counts = chargebacks.groupBy("transaction_id").agg(F.countDistinct("case_id").alias("chargeback_count"))
facts = current.join(chargeback_counts, "transaction_id", "left").fillna({"chargeback_count": 0})
facts.write.mode("overwrite").parquet(f"{target_path}/silver/transactions_current/run_id={run_id}")

gold = facts.groupBy("event_date", "merchant_id", "country", "currency").agg(
    F.countDistinct("transaction_id").alias("transaction_count"),
    F.sum("amount").alias("gross_amount"),
    F.sum(F.when(F.upper("status") == "APPROVED", 1).otherwise(0)).alias("approved_count"),
    F.sum(F.when(F.upper("status") == "DECLINED", 1).otherwise(0)).alias("declined_count"),
    F.sum("chargeback_count").alias("chargeback_count"),
    F.sum(F.when(F.col("late_arrival"), 1).otherwise(0)).alias("late_arrival_count"))
gold = gold.withColumn("chargeback_rate", F.round(F.col("chargeback_count") / F.col("transaction_count"), 4))
gold.write.mode("overwrite").partitionBy("event_date").parquet(f"{target_path}/gold/daily_merchant_metrics/run_id={run_id}")

metrics = {
    "run_id": run_id,
    "source_events": raw.count(),
    "unique_events": unique_events.count(),
    "valid_events": valid.count(),
    "quarantined_events": invalid.count(),
    "current_transactions": current.count(),
    "reconciliation_passed": unique_events.count() == valid.count() + invalid.count(),
}
spark.createDataFrame([metrics]).write.mode("overwrite").json(f"{target_path}/audit/run_metrics/run_id={run_id}")
if not metrics["reconciliation_passed"]:
    raise RuntimeError(f"Payments reconciliation failed: {metrics}")
job.commit()
print(f"PAYMENTS_LAKEHOUSE_RUN={metrics}")
