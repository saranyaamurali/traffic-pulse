# Traffic Pulse

Traffic Pulse monitors congestion and data quality across eight **simulated Chennai road segments**. A Python producer models commute peaks, weather and incidents, then injects faults so you can trace how the pipeline handles unreliable input. All events are synthetic.

## Architecture

The Python producer and Dash/Plotly dashboard run on Windows. [Docker Compose](docker-compose.yml) runs one Kafka 4.2.0 broker and one Spark 3.5.1 container with Delta Lake 3.2.0. Spark Structured Streaming uses `local[2]` by default, with two execution threads on the same machine.

```mermaid
flowchart TD
    P["Python producer"] --> K["Kafka topic"]
    K --> S["Spark Structured Streaming"]
    S --> B[("Bronze: raw messages")]
    S -->|"Same batch after Bronze commit"| V{"Validate and deduplicate"}
    V -->|"Rejected"| Q[("Quarantine")]
    V -->|"Accepted"| A["Typed events and IST features"]
    A --> T[("Silver: accepted events")]
    A --> G[("Gold: traffic facts and hourly measures")]
    V -->|"Quality counts"| M["Publish snapshot after Delta writes"]
    A -->|"Hourly sums and counts"| M
    M --> J["snapshot.json"]
    J --> D["Dash and Plotly"]
```

[The streaming job](apps/traffic_bronze.py) writes each micro-batch to Bronze before collecting its rows on the driver. Python validates and aggregates that batch without rereading Bronze history. Spark writes the results to Delta Lake, then the job atomically replaces the dashboard snapshot.

### Data model

| Layer | Delta tables | Contents |
| --- | --- | --- |
| Bronze | `bronze` | Original bytes, decoded payload, Kafka topic, partition, offset, timestamps and batch ID |
| Silver | `silver` | One accepted row per event ID, with local hour, peak indicator, speed band and late flag |
| Quarantine | `quarantine` | Rejected payload text, first rejection reason and Kafka coordinates linking back to Bronze |
| Gold | `fact_traffic`, `dim_road`, `dim_zone` | Accepted observations with date and incident indicator, plus static road and zone reference tables |
| Gold | `hourly` | Per-batch counts and sums by event hour, road, zone and weather, including vehicle and incident breakdowns |

[Gold aggregation](apps/traffic_gold.py) combines sums and counts across batches. Dash divides the totals to calculate averages, so every observation carries equal weight. [Spark SQL reports](apps/run_sql_analytics.py) support separate full-history analysis.

## Data quality and recovery

[The producer](producer/traffic_dirty_producer.py) can resend an identical cached event, omit fields, change types or inject malformed JSON. [Silver validation](apps/traffic_silver.py) checks the schema, road–zone mapping, coordinates, timestamps, integer speed (0–160 km/h) and congestion (1–5).

- **Duplicates** — The first valid occurrence of an `event_id` wins. Each batch checks its own IDs and earlier Silver batches. A repeated vehicle ID alone is valid.
- **Event time** — Age is measured at Spark ingestion. Events over 10 minutes late are flagged and remain eligible through 48 hours. Older events and timestamps more than 60 seconds ahead go to quarantine. Accepted late events update their original hour in Asia/Kolkata.
- **Restart** — A new stream starts at the earliest retained Kafka offsets. Restarts resume from the checkpoint. Each Delta table uses a stable transaction ID and the Spark batch number to suppress repeated writes. The snapshot also ignores replayed batches.

Tables commit independently. An interruption can leave them temporarily out of sync until replay finishes. Keep the checkpoint, tables and snapshot together under `DATA_DIR`. For a fresh run, choose both a new topic and a new data directory.

## Run on Windows

Install Python 3.11 and Docker Desktop with Compose v2.20.2 or later. Start Docker Desktop in Linux container mode. In PowerShell, run the following from the project root and confirm that `python` reports 3.11.

```powershell
python --version
docker compose version
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
.\run_pipeline.bat
```

The requirements include the producer, dashboard and test dependencies. [The launcher](run_pipeline.py) waits for Kafka, creates the single-partition topic if needed, then starts Spark and both Windows processes.

Open [Traffic Pulse](http://127.0.0.1:8050). The first charts appear after a batch with accepted events completes. Check progress with `docker compose logs -f spark` in a second terminal. Press **Ctrl+C** in the launcher terminal to stop the pipeline.

### Configuration and resource budget

Edit `.env` using the defaults in [.env.example](.env.example), then restart. The default configuration targets an 8 GB Windows laptop. Leave memory available for Windows, Docker Desktop, Python and the browser.

| Setting | Default | Purpose |
| --- | --- | --- |
| `EVENTS_PER_SECOND`, `DIRTY_RATE` | `1`, `0.30` | Live target rate and probability of sampling a fault scenario |
| `BACKFILL_HOURS`, `BACKFILL_PER_HOUR` | `0`, `40` | Historical hours and samples per hour before live generation |
| `TRAFFIC_TOPIC`, `DATA_DIR` | `traffic-topic`, `./warehouse/pulse` | Kafka source and persistent local state |
| `KAFKA_PORT`, `DASH_PORT` | `29092`, `8050` | Windows ports for Kafka and Dash |
| `BATCH_SECONDS`, `MAX_OFFSETS` | `45`, `1000` | Trigger interval and maximum Kafka offsets per trigger |
| `SPARK_THREADS`, `DRIVER_MEMORY` | `2`, `896m` | Local parallelism and driver heap |
| `SPARK_MEMORY`, `KAFKA_MEMORY` | `2g`, `768m` | Container memory limits |

For a one-day demo, set `BACKFILL_HOURS=24` before startup. Backfilled observations count toward lateness. Reset the value to `0` before restarting to avoid generating another day of samples.

## Dashboard

[Dash](dashboard/dashboard.py) checks a cached JSON snapshot every 15 seconds. The refresh clock shows when the browser last checked for data. The processing timestamp shows when the pipeline last completed a nonempty batch.

| View | What to inspect |
| --- | --- |
| Overview | Accepted events, mean speed, congestion level, most congested zone and hourly activity |
| Traffic Analysis | Zone map, road speeds, directional flow, vehicle mix and congestion by weather or incident |
| Data Quality | Accepted and rejected counts, rejection reasons, duplicates, malformed messages and late arrivals |
| Pipeline Health | Last ingestion and processing times, freshness, batch duration, latency and throughput |

Time range (6, 24 or 48 hours), zone and weather filters apply to the first two views. Quality and health cover all completed batches. Late records can be accepted or rejected. Throughput uses elapsed time between batch completions, including idle time.

## Testing

Run the lightweight suite from the project root without starting Docker.

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

[GitHub Actions](.github/workflows/tests.yml) checks Python syntax and runs the suite on pushes and pull requests. Tests cover event generation, validation, quarantine, replay, dashboard calculations and launcher safeguards.

The [integration test](tests/test_integration.py) is skipped by default. It requires an isolated, idle Compose stack with `TRAFFIC_TOPIC` and `DATA_DIR` set in the shell and `PULSE_INTEGRATION=1`. It publishes test records and restarts Spark to check duplicate handling across batches.

## Limitations and next steps

- The simulation uses illustrative [road and zone data](apps/reference_data.py). Weather and incident patterns reflect the generator's rules.
- A single broker and writer provide no failover. Kafka retention is configured for 48 hours. Recovery checks can detect inconsistent state but cannot restore expired messages.
- Driver memory limits batch size. Historical Silver ID lookups grow more expensive over time, and frequent writes accumulate small Delta files.

For longer runs, the next steps are to benchmark duplicate lookups as history grows and evaluate periodic Delta file compaction.
