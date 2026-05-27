#!/bin/bash

# Quick start script for Live Traffic Analytics Dashboard
# Usage: ./start-dashboard.sh

echo ""
echo "===================================================================="
echo "  Live Traffic Analytics Dashboard - Quick Start"
echo "===================================================================="
echo ""

# Check Python
if ! command -v python3 &> /dev/null; then
    echo "ERROR: Python 3 not found. Install Python 3.8+ first."
    exit 1
fi

echo "[1/4] Checking Python version..."
python3 --version

echo ""
echo "[2/4] Installing dependencies..."
pip3 install -q -r requirements-dashboard.txt
if [ $? -ne 0 ]; then
    echo "ERROR: Failed to install dependencies"
    exit 1
fi
echo "OK: Dependencies installed"

echo ""
echo "[3/4] Verifying analytics data..."
if [ ! -d "warehouse/analytics_exports" ]; then
    echo "WARNING: warehouse/analytics_exports not found"
    echo "Make sure Spark pipeline is running and generating exports"
else
    echo "OK: Analytics exports directory found"
    echo "   Found $(find warehouse/analytics_exports -maxdepth 1 -type d | wc -l) analytics datasets"
fi

echo ""
echo "[4/4] Starting dashboard..."
echo ""
echo "===================================================================="
echo "  Dashboard is starting..."
echo "===================================================================="
echo ""
echo "  📊 Open your browser: http://localhost:8050"
echo "  🔄 Auto-refresh: 10 seconds"
echo "  🛑 Stop: Press Ctrl+C"
echo ""
echo "===================================================================="
echo ""

# Run dashboard
python3 dashboard.py
