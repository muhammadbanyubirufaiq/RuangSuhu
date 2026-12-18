"""Generate secrets locally; never overwrite an existing .env."""
from pathlib import Path
import secrets
import os

path = Path(__file__).resolve().parents[1] / ".env"
if path.exists():
    print(".env sudah ada; kredensial dipertahankan.")
else:
    names = ("POSTGRES_PASSWORD","DB_WRITER_PASSWORD","DB_READER_PASSWORD","API_TOKEN","GRAFANA_ADMIN_PASSWORD","PREFECT_PASSWORD")
    with path.open("x", encoding="utf-8", newline="\n") as f:
        for key in names:
            f.write(f"{key}={secrets.token_hex(24)}\n")
    if os.name != "nt":
        path.chmod(0o600)
    print(".env dibuat. Simpan secara privat, jangan commit.")
