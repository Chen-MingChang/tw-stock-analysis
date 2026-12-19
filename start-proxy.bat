@echo off
cls
echo ========================================
echo Stock Chart - With Proxy Server
echo (Fixes CORS Error)
echo ========================================
echo.
cd /d "%~dp0"
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python not found
    pause
    exit /b 1
)
echo Python: OK
echo.
echo Starting proxy server...
echo This will fix the "Failed to fetch" error
echo.
python server_with_proxy.py
pause
