"""A shared Spark transformation for batch and each streaming micro-batch."""
import glob
import os
from collections import Counter
from pyspark.sql import SparkSession, functions as F, types as T, Window
from .quality import inspect_payload

QUALITY_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()), T.StructField("device_id", T.StringType()),
    T.StructField("event_time_raw", T.StringType()), T.StructField("event_time_utc", T.StringType()),
    T.StructField("temperature", T.DoubleType()), T.StructField("signature", T.StringType()),
    T.StructField("validation_reason", T.StringType()),
])

def make_spark(name, kafka=False):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    # Limit memory/threads for a 16 GB development laptop.
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS", f"--driver-memory {os.getenv('SPARK_DRIVER_MEMORY','768m')} pyspark-shell")
    builder = (SparkSession.builder.appName(name).master(os.getenv("SPARK_MASTER","local[2]"))
               .config("spark.sql.session.timeZone","UTC").config("spark.ui.enabled","false")
               .config("spark.sql.shuffle.partitions","4").config("spark.default.parallelism","2")
               .config("spark.driver.bindAddress","127.0.0.1").config("spark.driver.host","127.0.0.1"))
    if kafka:
        jars = sorted(glob.glob(os.path.join(os.getenv("KAFKA_JARS_DIR","/opt/kafka-jars"), "*.jar")))
        if not jars:
            raise RuntimeError("Kafka connector jars tidak tersedia. Build Dockerfile terlebih dahulu.")
        builder = builder.config("spark.jars", ",".join(jars))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def transform(spark, raw, metadata, source):
    """Spark performs the join, conflict detection, rank-based dedup and classification."""
    raw_df = spark.createDataFrame(raw, "raw_id long, payload string")
    meta = spark.createDataFrame(metadata, "device_id string, room_id string")
    allow_naive = source in ("baseline","historical")
    decode = F.udf(lambda payload: inspect_payload(payload, allow_naive), QUALITY_SCHEMA)
    parsed = raw_df.withColumn("parsed", decode("payload")).select("raw_id","parsed.*")
    conflicts = (parsed.where(F.col("event_id").isNotNull()).groupBy("event_id")
                 .agg(F.countDistinct("signature").alias("signature_count")))
    ranked = (parsed.join(F.broadcast(meta),"device_id","left")
              .join(conflicts,"event_id","left")
              .withColumn("rank", F.row_number().over(Window.partitionBy("event_id").orderBy("raw_id"))))
    status = (F.when(F.col("signature_count")>1,F.lit("conflict"))
              .when(F.col("validation_reason").isNotNull(),F.lit("invalid"))
              .when(F.col("room_id").isNull(),F.lit("invalid"))
              .when(F.col("rank")>1,F.lit("duplicate")).otherwise(F.lit("valid")))
    reason = (F.when(F.col("signature_count")>1,F.lit("Konflik event_id; semua versi dikarantina"))
              .when(F.col("validation_reason").isNotNull(),F.col("validation_reason"))
              .when(F.col("room_id").isNull(),F.lit("Perangkat tidak terdaftar / metadata tidak tersedia"))
              .when(F.col("rank")>1,F.lit("Salinan identik")).otherwise(F.lit("Lolos pemeriksaan")))
    return (ranked.withColumn("status", status).withColumn("reason", reason)
            .withColumn("event_time",F.to_timestamp("event_time_utc"))
            .select("raw_id","event_id","device_id","room_id","event_time","event_time_raw",
                    "temperature","status","reason"))

def _aggregates():
    return [F.count("*").alias("count"), F.bround(F.avg("temperature"),2).alias("average"),
            F.min("temperature").alias("minimum"),F.max("temperature").alias("maximum")]

def calculate(spark, raw, metadata, source):
    """Compute room summaries and actual Spark event-time windows."""
    frame = transform(spark, raw, metadata, source).persist()
    try:
        results = frame.orderBy("raw_id").collect()
        valid = frame.where(F.col("status")=="valid")
        summary = valid.groupBy("room_id").agg(*_aggregates()).collect()
        width = "1 minute" if source in ("stream","synthetic") else "1 hour"
        windows = (valid.where(F.col("event_time").isNotNull())
                   .groupBy("room_id",F.window("event_time",width))
                   .agg(*_aggregates())
                   .select("room_id",F.col("window.start").alias("window_start"),
                           F.col("window.end").alias("window_end"),"count","average","minimum","maximum")
                   .collect())
        counts = Counter(r.status for r in results)
        return results, summary, windows, {k: counts[k] for k in ("valid","invalid","duplicate","conflict")}
    finally:
        frame.unpersist()

def process_snapshot(spark, source):
    from . import db
    raw, metadata = db.read_snapshot(source)
    results, summary, windows, counts = calculate(spark, raw, metadata, source)
    if sum(counts.values()) != len(raw):
        raise RuntimeError("Jumlah klasifikasi tidak sesuai raw data")
    db.persist_results(source, results, summary, windows)
    return counts
