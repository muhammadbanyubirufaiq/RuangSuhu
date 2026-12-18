@echo off
cd /d "%~dp0"
docker compose exec -T workflow python -m ruangsuhu.verify --wait 300
set "rc=%errorlevel%"
pause
exit /b %rc%
