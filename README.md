# Traffic Pulse

Traffic Pulse tracks congestion, data quality and pipeline health using simulated traffic events from Chennai.

## Tech Stack

Python 3.11, Apache Kafka, Spark Structured Streaming, Delta Lake, Dash, Plotly and Docker Compose.

## Features

- Simulate commute peaks, weather, incidents and historical traffic.
- Compare congestion by road, zone and hour.
- Detect duplicate events and flag late arrivals.
- Quarantine rejected records with explicit reasons.
- Monitor throughput, processing latency and data freshness.

## Architecture

Python producer → Kafka → Spark Structured Streaming → Delta Lake (Bronze, Silver, Gold) → JSON snapshot → Dash dashboard

## Getting Started

On Windows 10 or 11, install Python 3.11 and Docker Desktop with Docker Compose v2.20.2 or later. Start Docker Desktop in Linux container mode, then run these commands in PowerShell from the project root.

```powershell
docker compose version
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
.\run_pipeline.bat
```

Open the [dashboard](http://127.0.0.1:8050). Data appears after the first batch completes. Press Ctrl+C in the launcher terminal to stop the pipeline.

## Testing

Run the syntax checks and lightweight tests without Docker. The Kafka integration test is skipped by default.

```powershell
.\.venv\Scripts\python.exe -m compileall -q apps dashboard producer run_pipeline.py
.\.venv\Scripts\python.exe -m pytest -q
```

## Limitations

- All traffic events are simulated using Chennai road and zone reference data.
- Kafka and Spark run on one machine. Spark defaults to `local[2]`.
- The pipeline is designed for demonstration workloads. Duplicate checks become more expensive as event history grows.
