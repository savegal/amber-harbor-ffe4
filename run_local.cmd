@echo off
setlocal
cd /d "%~dp0"

set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"

if exist "traffic\.venv\Scripts\python.exe" if not exist "traffic\.venv\.proxima-setup-pending" (
    "traffic\.venv\Scripts\python.exe" -c "import sys; sys.exit(not sys.version_info >= (3, 12))" >nul 2>nul
    if not errorlevel 1 (
        "traffic\.venv\Scripts\python.exe" -u "scripts\run_local_hub.py" %*
        goto :done
    )
)

where py >nul 2>nul
if not errorlevel 1 (
    py -3.12 -V >nul 2>nul
    if not errorlevel 1 (
        py -3.12 -u "scripts\run_local_hub.py" %*
        goto :done
    )
    py -3 -c "import sys; sys.exit(not sys.version_info >= (3, 12))" >nul 2>nul
    if not errorlevel 1 (
        py -3 -u "scripts\run_local_hub.py" %*
        goto :done
    )
)

where python >nul 2>nul
if not errorlevel 1 (
    python -u "scripts\run_local_hub.py" %*
    goto :done
)

echo Python 3.12 or later is required to launch Proxima Hub.
exit /b 1

:done
exit /b %ERRORLEVEL%
