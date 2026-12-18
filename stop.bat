@echo off
cd /d "%~dp0"
docker compose down
echo Data tetap tersimpan pada volume Docker.
pause
