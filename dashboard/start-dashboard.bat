@echo off
REM Quick start script for Live Traffic Analytics Dashboard

echo.
echo ====================================================================
echo  Live Traffic Analytics Dashboard - Quick Start
echo ====================================================================
echo.

REM Check Python
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python not found. Install Python 3.8+ from python.org
    exit /b 1
)

echo [1/4] Checking Python version...
python --version

echo.
echo [2/4] Installing dependencies...
pip install -q -r requirements-dashboard.txt
if errorlevel 1 (
    echo ERROR: Failed to install dependencies
    exit /b 1
)
echo OK: Dependencies installed

echo.
echo [3/4] Verifying analytics data...
if not exist "warehouse\analytics_exports" (
    echo WARNING: warehouse\analytics_exports not found
    echo Make sure Spark pipeline is running and generating exports
) else (
    dir /b warehouse\analytics_exports | find /c /v "" >nul
    echo OK: Analytics exports directory found
)

echo.
echo [4/4] Starting dashboard...
echo.
echo ====================================================================
echo  Dashboard is starting...
echo ====================================================================
echo.
echo  📊 Open your browser: http://localhost:8050
echo  🔄 Auto-refresh: 10 seconds
echo  🛑 Stop: Press Ctrl+C
echo.
echo ====================================================================
echo.

python dashboard.py
