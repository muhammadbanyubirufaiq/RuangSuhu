"""Strict JSON/type validation reused by Spark in both processing paths."""
import json
from datetime import datetime, timezone
from .integration import validation_error

def inspect_payload(payload, allow_naive):
    """Return Spark-friendly fields, preserving raw payload in the storage layer."""
    try:
        row = json.loads(payload)
    except (ValueError, TypeError):
        return (None, None, None, None, None, None, "JSON tidak valid")
    if not isinstance(row, dict):
        return (None, None, None, None, None, None, "Payload bukan objek JSON")
    event_id = row.get("event_id")
    event_id = event_id if isinstance(event_id, str) and event_id.strip() else None
    device_id = row.get("device_id")
    device_id = device_id if isinstance(device_id, str) and device_id.strip() else None
    raw_time = row.get("timestamp")
    raw_time = raw_time if isinstance(raw_time, str) else None
    signature = json.dumps(row, sort_keys=True, ensure_ascii=False)
    try:
        reason = validation_error(row, allow_naive=allow_naive)
    except (OverflowError, TypeError):
        reason = "Nilai tidak dapat direpresentasikan"
    # Unknown timezone is not guessed; it stays NULL in the time series.
    utc_time = None
    if raw_time:
        try:
            dt = datetime.fromisoformat(raw_time.replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                utc_time = dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")
        except (ValueError, OverflowError):
            pass
    temperature = float(row["temperature"]) if reason is None else None
    return (event_id, device_id, raw_time, utc_time, temperature, signature, reason)
