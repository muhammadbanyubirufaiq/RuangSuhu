"""Synthetic sensor stream, not a physical IoT measurement."""
import argparse
import json
import logging
import math
import os
import random
import time
from datetime import datetime,timezone
from uuid import uuid4
from .kafka_io import ensure_topic, producer, topic

log = logging.getLogger(__name__)
DEVICES = ("D01","D02","D03","S04","S05","S06")

def event(device="D01", temperature=25.0):
    return {"event_id":"SIM-"+uuid4().hex,"device_id":device,
            "timestamp":datetime.now(timezone.utc).isoformat(),"temperature":temperature}

def normal_events(rng, cycle):
    return [event(d,round(24 + i*0.55 + 1.1*math.sin(cycle/7+i) + rng.uniform(-0.3,0.3),2))
            for i,d in enumerate(DEVICES)]
def quality_events():
    good = event()
    conflict = event("D02",26)
    missing = event("D03",25)
    del missing["timestamp"]
    return [good,dict(good),event("D01",150),event("D99",25),missing,
            conflict,{**conflict,"temperature":27}]

def send(p, rows):
    errors = []
    def callback(error, msg):
        if error is not None:
            errors.append(str(error))
    for row in rows:
        p.produce(topic(),key=row.get("event_id","").encode(),value=json.dumps(row,allow_nan=False).encode(),
                  callback=callback)
        p.poll(0)
    if p.flush(20) or errors:
        raise RuntimeError(f"Kafka delivery failed ({len(errors)} callback errors)")
    log.info("Dikirim %s pesan sintetis ke Kafka",len(rows))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once",action="store_true",help="Kirim satu kelompok data")
    parser.add_argument("--case",choices=("normal","quality"),default="normal")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    ensure_topic()
    p = producer()
    rng = random.Random(42)
    cycle = 0
    if args.once:
        send(p, quality_events() if args.case=="quality" else normal_events(rng,cycle))
        return
    while True:
        send(p,normal_events(rng,cycle))
        cycle += 1
        time.sleep(float(os.getenv("SIM_INTERVAL","5")))

if __name__ == "__main__":
    main()
