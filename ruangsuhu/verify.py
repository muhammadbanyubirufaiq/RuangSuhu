"""Live smoke/checklist runner. Reports observations; non-zero on failed assertions."""
import argparse
import json
import os
import time
from urllib.request import urlopen
from urllib.error import HTTPError
from . import db
from .acquisition import fetch_pages

def wait_ready(seconds):
    deadline=time.monotonic()+seconds
    last="No data"
    while time.monotonic()<deadline:
        try:
            with db.connect() as conn,conn.cursor() as cur:
                cur.execute("SELECT source,total,valid,invalid,duplicate,conflict FROM quality_summary ORDER BY source")
                rows = {r[0]:list(r[1:]) for r in cur.fetchall()}
                if all(x in rows for x in ("baseline","synthetic","historical","stream")):
                    return rows
                last=str(rows)
        except Exception as exc: last=type(exc).__name__
        time.sleep(5)
    raise RuntimeError(f"Pipeline belum siap: {last}")

def main():
    p=argparse.ArgumentParser();p.add_argument("--wait",type=int,default=180)
    args=p.parse_args()
    rows=wait_ready(args.wait)
    print(json.dumps(rows,indent=2))
    assert rows["baseline"]==[1000,955,45,0,0],rows["baseline"]
    assert rows["synthetic"]==[7,4,2,1,0],rows["synthetic"]
    assert rows["historical"]==[10000,3195,6805,0,0]
    assert rows["stream"][1]>0
    assert all(v[0]==sum(v[1:]) for v in rows.values())
    assert len(fetch_pages("baseline", "empty"))==1000
    base=os.getenv("SOURCE_API","http://api:5000")
    try:
        urlopen(base+"/api/readings",timeout=5)
        raise AssertionError("API accepts missing credentials")
    except HTTPError as exc:
        assert exc.code==401
    with db.connect(reader=True) as conn,conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM processed_readings")
        assert cur.fetchone()[0]>0
        try:
            cur.execute("DELETE FROM room_summary WHERE false")
            raise AssertionError("Reader has write access")
        except Exception as exc:
            if getattr(exc,"sqlstate",None)!="42501": raise
            conn.rollback()
    with db.connect() as conn,conn.cursor() as cur:
        cur.execute("SELECT average,count FROM room_summary WHERE source='baseline' AND room_id='A-34'")
        average,count=cur.fetchone();assert abs(average-21.81)<1e-8 and count==16
        cur.execute("SELECT count(*) FROM room_windows WHERE source='stream'")
        assert cur.fetchone()[0]>0
        cur.execute("SELECT component,source,elapsed_ms,received,processed FROM pipeline_runs WHERE status='success' ORDER BY run_id DESC LIMIT 12")
        print("Actual performance samples:",cur.fetchall())
    with urlopen(os.getenv("GRAFANA_URL","http://grafana:3000")+"/api/health",timeout=5) as r:
        print("Grafana health:",json.load(r))
    with urlopen(os.getenv("PREFECT_API_URL","http://prefect:4200/api")+"/health",timeout=5) as r:
        print("Prefect health:",r.status)
    from .workflow import sensor_flow
    print("Batch sensor:", sensor_flow())
    with db.connect(reader=True) as conn:
        n, bad = conn.execute("""
            SELECT count(*),count(*) FILTER (WHERE samples<=0 OR
              window_end>now() OR average<minimum-1e-8 OR average>maximum+1e-8)
            FROM sensor_batch_10m""").fetchone()
        assert not bad
        if not n:
            ready = conn.execute("""
                SELECT EXISTS(SELECT 1 FROM processed_readings WHERE source='stream'
                AND event_time < date_bin(interval '10 minutes',now(),timestamptz '2000-01-01 00:00+00'))""").fetchone()[0]
            assert not ready, "Interval selesai belum direkap. Jalankan verifikasi lagi."
            print("PENDING: belum ada interval sensor selesai. Ulangi setelah batas 10 menit.")
        else:
            print("PASS: rekap sensor 10 menit,", n, "baris.")
    print("PASS: baseline, impor, stream, quality, pagination, API auth, read-only DB, metrics and service health.")
if __name__=="__main__":main()
