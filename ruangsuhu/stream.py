"""Actual Kafka Structured Streaming query with durable checkpoint and idempotent sink."""
import logging
import os
import time
from . import db
from .kafka_io import bootstrap, ensure_topic, topic
from .spark_jobs import make_spark, process_snapshot

log = logging.getLogger(__name__)

def consume_batch(frame, batch_id):
    records = [(f"{row.topic}:{row.partition}:{row.offset}",row.payload if row.payload is not None else "null")
               for row in frame.select("topic","partition","offset","payload").collect()]
    if not records:
        return
    run_id = db.begin_run("stream","stream")
    start = time.monotonic()
    try:
        inserted = db.store_raw("stream",records)
        # For the bounded local demo, recompute the source snapshot so a late
        # conflicting event also retracts the earlier valid event and its counts.
        counts = process_snapshot(frame.sparkSession,"stream")
        elapsed = (time.monotonic()-start)*1000
        db.finish_run(run_id,elapsed,inserted,counts)
        log.info("micro_batch=%s new=%s snapshot=%s elapsed_ms=%.1f",batch_id,inserted,counts,elapsed)
    except Exception as exc:
        db.report_failure("stream",f"Micro-batch {batch_id}: {type(exc).__name__}",run_id)
        raise  # Spark must not commit this checkpoint offset on failure.

def main():
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    db.seed_metadata()
    ensure_topic()
    spark = make_spark("RuangSuhu-stream",kafka=True)
    try:
        events = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers",bootstrap()).option("subscribe",topic())
                  .option("startingOffsets","earliest").option("failOnDataLoss","true")
                  .option("maxOffsetsPerTrigger",300)
                  .load().selectExpr("topic","partition","offset","CAST(value AS STRING) AS payload"))
        query = (events.writeStream.queryName("ruangsuhu_sensor")
                 .foreachBatch(consume_batch).outputMode("append")
                 .option("checkpointLocation",os.getenv("CHECKPOINT_DIR","/checkpoints/ruangsuhu"))
                 .trigger(processingTime=f"{os.getenv('STREAM_TRIGGER_SECONDS','15')} seconds").start())
        query.awaitTermination()
    except Exception as exc:
        db.report_failure("stream",f"Streaming berhenti: {type(exc).__name__}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
