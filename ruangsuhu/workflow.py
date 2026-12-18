"""One-time archive initialization and periodic sensor analytics."""
import argparse
import logging
from ruangsuhu.sensor_batch import reconcile
import time
from datetime import timedelta
from prefect import flow, task, get_run_logger
from prefect.cache_policies import NO_CACHE
from ruangsuhu import db
from ruangsuhu.acquisition import fetch_pages,batch_records
from ruangsuhu.spark_jobs import make_spark,process_snapshot

@task(cache_policy=NO_CACHE,name="Ingest REST API",retries=2,retry_delay_seconds=3)
def acquire(dataset,scenario="normal"):
    rows = fetch_pages(dataset,scenario)
    get_run_logger().info("Fetched %s rows from %s",len(rows),dataset)
    return rows

@task(cache_policy=NO_CACHE,name="Load raw PostgreSQL",retries=2,retry_delay_seconds=3)
def load_raw(dataset,rows):
    return db.store_raw(dataset,batch_records(rows))

@task(cache_policy=NO_CACHE,name="PySpark ETL and aggregation",retries=1,retry_delay_seconds=5)
def process(dataset):
    spark = make_spark("RuangSuhu-batch")
    try:
        return process_snapshot(spark,dataset)
    finally:
        spark.stop()

@flow(name="RuangSuhu Initial Import",log_prints=True)
def historical_flow(dataset="historical",scenario="normal"):
    db.seed_metadata()
    run_id = db.begin_run("import",dataset)
    start = time.monotonic()
    try:
        rows = acquire(dataset,scenario)
        inserted = load_raw(dataset,rows)
        counts = process(dataset)
        if sum(counts.values()) != len(rows):
            raise ValueError("Raw snapshot tidak sesuai sumber")
        elapsed = (time.monotonic()-start)*1000
        db.finish_run(run_id,elapsed,inserted,counts)
        get_run_logger().info("Rows fetched=%s, inserted=%s, counts=%s",len(rows),inserted,counts)
        return counts
    except Exception as exc:
        db.report_failure("import",f"Workflow {dataset}/{scenario}: {type(exc).__name__}",run_id)
        raise

def imported(dataset):
    with db.connect() as conn:
        return conn.execute("""
            SELECT EXISTS(SELECT 1 FROM pipeline_runs
              WHERE component='import' AND source=%s AND status='success')
        """, (dataset,)).fetchone()[0]

@task(name="Rekap sensor valid per 10 menit", cache_policy=NO_CACHE,
      retries=1, retry_delay_seconds=5)
def summarize():
    return reconcile()

@flow(name="RuangSuhu Sensor Batch", log_prints=True)
def sensor_flow():
    run_id = db.begin_run("batch", "stream")
    start = time.monotonic()
    try:
        rows, saved, removed = summarize()
        message = f"Baris dihitung={rows}, rekap ditulis={saved}, dihapus={removed}"
        counts = dict(valid=rows, invalid=0, duplicate=0, conflict=0)
        db.finish_run(run_id, (time.monotonic()-start)*1000, 0, counts, message)
        get_run_logger().info(message)
        return message
    except Exception as exc:
        db.report_failure("batch", f"Rekap sensor: {type(exc).__name__}", run_id)
        raise

def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--once",action="store_true", help="Impor arsip manual")
    modes.add_argument("--sensor-batch",action="store_true", help="Rekap sensor sekali")
    parser.add_argument("--dataset",choices=("baseline","historical","synthetic"),default="historical")
    parser.add_argument("--scenario",choices=("normal","empty","timeout","auth"),default="normal")
    args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    if args.once:
        historical_flow(dataset=args.dataset,scenario=args.scenario)
        return
    if args.sensor_batch:
        sensor_flow()
        return
    for dataset in ("baseline", "synthetic", "historical"):
        if imported(dataset):
            logging.info("Impor %s telah selesai, dilewati", dataset)
            continue
        try:
            historical_flow(dataset=dataset)
        except Exception:
            logging.exception("Impor %s gagal. Ulangi dengan --once --dataset %s", dataset, dataset)
    sensor_flow.serve(name="sensor-10min", interval=timedelta(minutes=10),
                      pause_on_shutdown=False, limit=1)

if __name__ == "__main__":
    main()
