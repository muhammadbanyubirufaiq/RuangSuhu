"""Batch ingestion via authenticated HTTP. No database publication until complete."""
import json
import logging
import os
from urllib.parse import urlencode
from urllib.request import Request, urlopen

log = logging.getLogger(__name__)

def fetch_pages(dataset, scenario="normal", base=None, token=None, page_size=250, timeout=2):
    base = base or os.environ.get("SOURCE_API", "http://api:5000")
    token = token or os.environ["API_TOKEN"]
    if scenario == "auth":
        token = "intentionally-invalid-for-test"
    rows, visited, total = [], set(), None
    page = 1
    while page is not None:
        if type(page) is not int or page < 1 or page in visited or len(visited) >= 1000:
            raise ValueError("Pagination tidak valid / loop / batas terlampaui")
        visited.add(page)
        params = urlencode({"dataset": dataset,"scenario": scenario,"page": page,"page_size": page_size})
        req = Request(f"{base}/api/readings?{params}", headers={"Authorization": f"Bearer {token}"})
        with urlopen(req, timeout=timeout) as response:
            body = json.load(response)
        if (not isinstance(body, dict) or body.get("dataset") != dataset
                or type(body.get("page")) is not int or body["page"] != page
                or not isinstance(body.get("data"), list) or "next_page" not in body
                or type(body.get("total")) is not int or body["total"] < 0):
            raise ValueError("Kontrak response API tidak valid")
        if total is None:
            total = body["total"]
        if total != body["total"]:
            raise ValueError("Jumlah sumber berubah saat pagination")
        rows.extend(body["data"])
        if len(rows) > total:
            raise ValueError("Jumlah data melebihi total sumber")
        log.info("dataset=%s page=%s count=%s", dataset, page, len(body["data"]))
        page = body["next_page"]
    if len(rows) != total:
        raise ValueError(f"Data tidak lengkap: {len(rows)}/{total}")
    return rows

def batch_records(rows):
    # A repeated run of the same immutable CSV/sample must not duplicate raw rows.
    return [(f"row:{i}", json.dumps(row, ensure_ascii=False, sort_keys=True, allow_nan=False))
            for i, row in enumerate(rows, 1)]
