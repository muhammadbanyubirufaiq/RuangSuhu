@echo off
cd /d "%~dp0"
docker compose exec -T workflow python -m ruangsuhu.workflow --sensor-batch
set "rc=%errorlevel%"
if "%rc%"=="0" echo Buka Grafana - Pipeline - Rekap sensor per 10 menit.
pause
exit /b %rc%
