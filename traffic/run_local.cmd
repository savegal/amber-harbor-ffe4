@echo off
setlocal
cd /d "%~dp0"

if not exist ".runtime" mkdir ".runtime"
set "APP_ENV=development"
set "ALLOW_SQLITE_IN_PRODUCTION=false"
set "DATABASE_URL=sqlite:///.runtime/local-preview.db"

echo Local test mode: .runtime\local-preview.db
if /I "%~1"=="--check" (
    python -c "import app; from db import ensure_schema; ensure_schema(); print('Local check: OK')"
) else (
    python app.py
)
exit /b %ERRORLEVEL%
