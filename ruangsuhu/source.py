"""Acquisition fixtures and metadata from the original Case Based."""
import csv
import hashlib
import json
import math
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from .sample_data import DATA

DATA_DIR = Path(__file__).resolve().parents[1] / "data"
DATASETS = ("baseline", "historical", "synthetic")
SCENARIOS = ("normal", "empty", "timeout", "auth")

def _number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else value
    except (TypeError, ValueError):
        return value

@lru_cache(maxsize=3)
def dataset_rows(dataset):
    if dataset == "baseline":
        return json.loads((DATA_DIR / "baseline.json").read_text(encoding="utf-8"))
    if dataset == "synthetic":
        return DATA
    if dataset != "historical":
        raise ValueError("Dataset tidak dikenal")
    result = []
    with (DATA_DIR / "sampel-data-sensor.csv").open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f, delimiter=";"):
            device = (row.get("IDdevice") or "").strip()
            stamp_raw = (row.get("Date") or "").strip()
            try:
                stamp = datetime.fromisoformat(stamp_raw.replace("Z", "+00:00")).isoformat()
            except ValueError:
                stamp = stamp_raw
            eid = "P-" + hashlib.sha256(f"{device}|{stamp_raw}".encode()).hexdigest()[:24]
            result.append({"event_id": eid, "device_id": device, "timestamp": stamp,
                           "temperature": _number(row.get("V2"))})
    # Do not silently filter unknown devices or invalid temperatures.
    return result

def metadata_rows():
    rooms, devices = {}, {}
    with (DATA_DIR / "relations-sensor.csv").open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f, delimiter=";"):
            device, block, room = (row[key].strip() for key in ("ID", "block", "room"))
            if not (device and block and room):
                continue
            rid = f"{block}-{room}"
            if device in devices and devices[device] != rid:
                raise ValueError(f"Konflik metadata: {device}")
            rooms[rid] = f"Blok {block} · Ruang {room}"
            devices[device] = rid
    # Same IDs as the original synthetic fixture; add three simulation sensors.
    for rid in ("R101", "R102", "R103"):
        rooms[rid] = f"Ruang simulasi {rid}"
    for device, rid in (("D01","R101"),("D02","R101"),("D03","R102"),
                       ("S04","R102"),("S05","R103"),("S06","R103")):
        devices[device] = rid
    return sorted(rooms.items()), sorted(devices.items())
