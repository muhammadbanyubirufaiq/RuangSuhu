"""Aturan kualitas dan oracle perhitungan dari Case Based v1."""
import json
import math
import re
from collections import defaultdict
from datetime import datetime

FIELDS = ('event_id', 'device_id', 'timestamp', 'temperature')
TIME_PATTERN = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(Z|[+-]\d{2}:\d{2})'

def validation_error(row, allow_naive=False):
    if not isinstance(row, dict) or any(k not in row for k in FIELDS):
        return 'Field wajib tidak lengkap / baris bukan objek'
    for field in ('event_id', 'device_id'):
        if not isinstance(row[field], str) or not row[field].strip():
            return f'{field} harus teks tidak kosong'
    ts = row['timestamp']
    try:
        if not isinstance(ts, str) or not (re.fullmatch(TIME_PATTERN, ts) or (allow_naive and re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?', ts))):
            raise ValueError()
        datetime.fromisoformat(ts.replace('Z', '+00:00'))
    except ValueError:
        return 'timestamp harus ISO 8601 dan tanggal sah' if allow_naive else 'timestamp harus ISO 8601 dengan zona waktu dan tanggal sah'
    value = row['temperature']
    if type(value) not in (int, float) or not math.isfinite(value):
        return 'temperature harus angka berhingga (bukan teks/bool/null)'
    if not 0 <= value <= 50:
        return 'Suhu di luar asumsi rentang 0–50 °C'
    return None

def process_rows(rows, metadata, allow_naive=False):
    # Periksa konflik pada seluruh baris ber-ID sah sebelum memilih salinan.
    signatures = defaultdict(set)
    for row in rows:
        if isinstance(row, dict) and isinstance(row.get('event_id'), str) and row['event_id'].strip():
            signatures[row['event_id']].add(json.dumps(row, sort_keys=True, ensure_ascii=False))
    seen, valid, excluded, audited = set(), [], [], []
    for number, row in enumerate(rows, 1):
        out = dict(row) if isinstance(row, dict) else {'raw': row}
        out['row_number'] = number
        eid = row.get('event_id') if isinstance(row, dict) else None
        conflict = isinstance(eid, str) and len(signatures.get(eid, set())) > 1
        reason = 'Konflik event_id: seluruh baris ID ini dikarantina' if conflict else validation_error(row, allow_naive)
        if not reason and row['device_id'] not in metadata:
            reason = 'Perangkat belum terdaftar / metadata ruang tidak tersedia'
        if reason:
            out.update(status='Bermasalah', reason=reason)
            excluded.append(out)
        elif eid in seen:
            out.update(status='Duplikat', reason='Salinan identik event_id yang sudah diterima')
            excluded.append(out)
        else:
            seen.add(eid)
            out.update(metadata[row['device_id']])
            out.update(status='Valid', reason='Lolos pemeriksaan')
            valid.append(out)
        audited.append(out)
    counts = dict(received=len(rows), problematic=sum(r['status']=='Bermasalah' for r in excluded),
                  duplicates=sum(r['status']=='Duplikat' for r in excluded), valid=len(valid))
    return dict(raw=audited, valid=valid, excluded=excluded, counts=counts, report=summarize(valid))

def summarize(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row['room_id']].append(row['temperature'])
    return [dict(room_id=room, count=len(values), total=sum(values), average=round(sum(values)/len(values), 2))
            for room, values in sorted(groups.items())]
