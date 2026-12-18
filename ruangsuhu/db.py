"""PostgreSQL persistence. Raw deliveries stay immutable; results refresh atomically."""
import logging
import os
from datetime import datetime, timezone

log = logging.getLogger(__name__)

def connect(reader=False):
    import psycopg
    return psycopg.connect(host=os.environ.get("DB_HOST", "postgres"),
                           dbname=os.environ.get("DB_NAME", "ruangsuhu"), port=int(os.environ.get("DB_PORT","5432")),
                           user="rs_reader" if reader else os.environ.get("DB_USER", "rs_writer"),
                           password=os.environ["DB_READER_PASSWORD" if reader else "DB_PASSWORD"],
                           connect_timeout=5, options="-c timezone=UTC")

def seed_metadata():
    from .source import metadata_rows
    rooms, devices = metadata_rows()
    with connect() as conn, conn.cursor() as cur:
        cur.executemany("INSERT INTO rooms VALUES (%s,%s) ON CONFLICT DO NOTHING", rooms)
        cur.executemany("INSERT INTO devices VALUES (%s,%s) ON CONFLICT DO NOTHING", devices)

def store_raw(source, records):
    if not records:
        return 0
    with connect() as conn, conn.cursor() as cur:
        cur.executemany("INSERT INTO raw_events(source,ingest_key,payload) VALUES (%s,%s,%s) ON CONFLICT(source,ingest_key) DO NOTHING",
                        [(source, key, payload) for key, payload in records])
        inserted = cur.rowcount
        # Source is immutable. If a CSV changes without a versioned source, fail loudly;
        # do not silently mix readings or reuse an old Kafka offset with new payload.
        keys = [k for k, _ in records]
        cur.execute("SELECT ingest_key,payload FROM raw_events WHERE source=%s AND ingest_key=ANY(%s)", (source, keys))
        actual = dict(cur.fetchall())
        if any(actual.get(key) != val for key, val in records):
            raise ValueError("Ingestion key berubah isinya; gunakan snapshot/volume baru secara terkontrol")
        return inserted

def read_snapshot(source):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT raw_id,payload FROM raw_events WHERE source=%s ORDER BY raw_id", (source,))
        raw = cur.fetchall()
        cur.execute("SELECT device_id,room_id FROM devices")
        metadata = cur.fetchall()
    return raw, metadata

def _utc(dt):
    if dt is None:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

def persist_results(source, results, summaries, windows):
    with connect() as conn, conn.cursor() as cur:
        # Serialize only competing writers for the same logical source.
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (source,))
        for table in ("event_results","room_summary","room_windows"):
            # Static allowlist, never a user-provided SQL identifier.
            cur.execute(f"DELETE FROM {table} WHERE source=%s", (source,))
        cur.executemany("""INSERT INTO event_results
            (raw_id,source,event_id,device_id,room_id,event_time,event_time_raw,temperature,status,reason)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            [(r.raw_id,source,r.event_id,r.device_id,r.room_id,_utc(r.event_time),
              r.event_time_raw,r.temperature,r.status,r.reason) for r in results])
        cur.execute("UPDATE raw_events SET first_processed_at=now() WHERE source=%s AND first_processed_at IS NULL", (source,))
        cur.executemany("INSERT INTO room_summary VALUES(%s,%s,%s,%s,%s,%s)",
                        [(source,r.room_id,r["count"],r.average,r.minimum,r.maximum) for r in summaries])
        cur.executemany("INSERT INTO room_windows VALUES(%s,%s,%s,%s,%s,%s,%s,%s)",
                        [(source,r.room_id,_utc(r.window_start),_utc(r.window_end),
                          r["count"],r.average,r.minimum,r.maximum) for r in windows])

def begin_run(component, source):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO pipeline_runs(component,source,status) VALUES (%s,%s,'running') RETURNING run_id", (component,source))
        return cur.fetchone()[0]

def finish_run(run_id, elapsed_ms, received, counts, message=None):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""UPDATE pipeline_runs SET status='success',finished_at=now(),elapsed_ms=%s,
            received=%s,processed=%s,valid=%s,invalid=%s,duplicate=%s,conflict=%s,message=%s WHERE run_id=%s""",
                    (elapsed_ms, received,sum(counts.values()),counts["valid"],counts["invalid"],
                     counts["duplicate"],counts["conflict"],message,run_id))

def report_failure(component, message, run_id=None):
    # In-app notification plus container log; no sensitive payload or credential is logged.
    msg = message[:400]
    log.error("%s: %s", component, msg)
    try:
        with connect() as conn, conn.cursor() as cur:
            if run_id is not None:
                cur.execute("UPDATE pipeline_runs SET status='failed',finished_at=now(),message=%s WHERE run_id=%s",
                            (msg,run_id))
            cur.execute("INSERT INTO notifications(component,severity,message) VALUES(%s,'error',%s)",
                        (component,msg))
    except Exception:
        log.error("Database notifikasi tidak tersedia; detail kegagalan tetap ada pada log container.")
