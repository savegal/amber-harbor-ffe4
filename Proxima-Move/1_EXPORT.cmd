@echo off
setlocal
set "PYTHONUTF8=1"
cd /d "%~dp0"
call :export > "1_EXPORT.log" 2>&1
if errorlevel 1 (
    echo EXPORT FAILED. Details: "%~dp01_EXPORT.log"
    pause
    exit /b 1
)
echo EXPORT OK. Details: "%~dp01_EXPORT.log"
pause
exit /b 0

:export
if exist "..\traffic\.venv\Scripts\python.exe" (
    "..\traffic\.venv\Scripts\python.exe" -B export_hub.py
) else (
    if exist "..\..\traffic\.venv\Scripts\python.exe" (
        "..\..\traffic\.venv\Scripts\python.exe" -B export_hub.py
    ) else (
        where py >nul 2>nul
        if errorlevel 1 (python -B export_hub.py) else (py -3 -B export_hub.py)
    )
)
exit /b %errorlevel%
