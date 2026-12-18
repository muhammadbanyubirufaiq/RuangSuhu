"""Flask source API, preserving the original pagination contract."""
import hmac
import os
import time
from flask import Flask, jsonify, request
from .source import DATASETS, SCENARIOS, dataset_rows

def create_app(token=None):
    token = token if token is not None else os.environ.get("API_TOKEN")
    if not token:
        raise RuntimeError("API_TOKEN wajib disetel melalui .env")
    app = Flask(__name__)
    @app.get("/")
    def index():
        return jsonify(service="RuangSuhu source API", endpoints=["/health", "/api/readings"],
                       datasets=list(DATASETS), authorization="Bearer token")
    @app.get("/health")
    def health():
        return jsonify(status="ok")
    @app.get("/api/readings")
    def readings():
        if not hmac.compare_digest(request.headers.get("Authorization", "").encode(),
                                   ("Bearer " + token).encode()):
            return jsonify(error="Unauthorized"), 401
        dataset = request.args.get("dataset", "historical")
        scenario = request.args.get("scenario", "normal")
        if dataset not in DATASETS or scenario not in SCENARIOS:
            return jsonify(error="Dataset/skenario tidak dikenal"), 400
        try:
            page = int(request.args.get("page", "1"))
            size = int(request.args.get("page_size", "250"))
        except ValueError:
            return jsonify(error="Parameter pagination harus integer"), 400
        if not 1 <= size <= 1000 or page < 1:
            return jsonify(error="Pagination di luar batas"), 400
        rows = dataset_rows(dataset)
        pages = [rows[i:i+size] for i in range(0, len(rows), size)] or [[]]
        if scenario == "empty":
            pages.insert(1, [])
        if page > len(pages):
            return jsonify(error="Halaman tidak ditemukan"), 404
        if scenario == "timeout" and page == 2:
            time.sleep(4)
        return jsonify(dataset=dataset, page=page, data=pages[page-1],
                       next_page=page+1 if page < len(pages) else None, total=len(rows))
    return app

if __name__ == "__main__":
    from waitress import serve
    serve(create_app(), host=os.getenv("API_HOST","0.0.0.0"), port=int(os.getenv("API_PORT","5000")), threads=8)
