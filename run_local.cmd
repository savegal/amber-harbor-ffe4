@echo off
setlocal
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"

if exist "traffic\.venv\Scripts\python.exe" (
    "traffic\.venv\Scripts\python.exe" -u "scripts\run_local_hub.py" %*
    goto :done
)

where py >nul 2>nul
if %ERRORLEVEL%==0 (
    py -3 -u "scripts\run_local_hub.py" %*
    goto :done
)

python -u "scripts\run_local_hub.py" %*

:done
exit /b %ERRORLEVEL%
