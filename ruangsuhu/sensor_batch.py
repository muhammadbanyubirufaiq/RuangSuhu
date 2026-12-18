"""Reconcile closed UTC windows against a consistent stream snapshot."""
from collections import defaultdict
from hashlib import sha256
from . import db
from .spark_jobs import make_spark

READ = """
WITH readings AS (
 SELECT room_id, date_bin(interval '10 minutes',event_time,
        timestamptz '2000-01-01 00:00:00+00') AS start_at, raw_id, temperature
 FROM processed_readings WHERE source='stream'
)
SELECT room_id,start_at,raw_id,temperature FROM readings
WHERE start_at + interval '10 minutes' <= transaction_timestamp()
ORDER BY room_id,start_at,raw_id
"""

def changes(rows, previous):
    # Raw IDs are stable across stream refreshes. Include values for corrections.
    groups = defaultdict(list)
    for room, start, rid, value in rows:
        groups[room, start].append((rid, value))
    pending = []
    for (room, start), values in groups.items():
        digest = sha256(repr(values).encode()).hexdigest()
        if previous.get((room, start)) != digest:
            pending.extend((room, int(start.timestamp()), digest, v) for _, v in values)
    return pending, previous.keys() - groups.keys()

def aggregate(spark, pending):
    from pyspark.sql import functions as F
    data = spark.createDataFrame(pending, "room string, epoch long, digest string, temp double")
    return data.groupBy("room", "epoch", "digest").agg(
        F.count("*"), F.avg("temp"), F.min("temp"), F.max("temp")).collect()

def reconcile(spark=None):
    with db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('sensor_batch_10m'))")
        cur.execute("SELECT room_id,window_start,fingerprint FROM sensor_batch_10m")
        previous = {(r, t): d for r, t, d in cur.fetchall()}
        cur.execute(READ)
        pending, removed = changes(cur, previous)
        results = []
        if pending:
            session = spark if spark is not None else make_spark("RuangSuhu-sensor-10m")
            try:
                results = aggregate(session, pending)
            finally:
                if spark is None:
                    session.stop()
        for room, start in removed:
            cur.execute("DELETE FROM sensor_batch_10m WHERE room_id=%s AND window_start=%s",
                        (room, start))
        for room, epoch, digest, count, avg, low, high in results:
            cur.execute("""
                INSERT INTO sensor_batch_10m
                (room_id,window_start,window_end,samples,average,minimum,maximum,fingerprint)
                VALUES (%s,to_timestamp(%s),to_timestamp(%s),%s,%s,%s,%s,%s)
                ON CONFLICT(room_id,window_start) DO UPDATE SET
                samples=excluded.samples,average=excluded.average,minimum=excluded.minimum,
                maximum=excluded.maximum,fingerprint=excluded.fingerprint,updated_at=clock_timestamp()
            """, (room, epoch, epoch+600, count, avg, low, high, digest))
    return len(pending), len(results), len(removed)
