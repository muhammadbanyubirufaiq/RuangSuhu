@echo off
cd /d "%~dp0"
docker compose version || (echo Docker Desktop belum siap. & pause & exit /b 1)
py -3 scripts\setup_env.py || (echo Setup gagal. & pause & exit /b 1)
docker compose up -d --build || (echo Build/start gagal. Periksa log. & pause & exit /b 1)
docker compose ps
echo Grafana: http://localhost:3000  -- user admin, password di .env
echo Prefect: http://localhost:4200 -- user admin, password di .env
echo Arsip diimpor sekali. Prefect menjadwalkan rekap sensor tiap 10 menit. Tunggu dan jalankan verify.bat.
pause
