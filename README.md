# Traffic Pulse

Explore **simulated Chennai traffic** and follow individual messages from Kafka to a Delta Lake warehouse. A Python producer models commute peaks, vehicle mix, weather, incidents and sensor faults. All events are synthetic. Road segments, zone centroids and speed limits are illustrative reference data. No live municipal feeds or actual vehicle identifiers are used.

![Traffic Pulse overview showing hourly activity and mean congestion by zone](docs/overview.png)

## Run on Windows

Use Windows 10/11, Python 3.11, Docker Desktop running Linux containers and a recent Docker Compose v2 (2.20.2+). Start Docker Desktop first. Run these commands from the project root in PowerShell.

```powershell
docker compose version
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r tests/requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
.\run_pipeline.bat
```

The copy step preserves an existing local configuration. The requirements include the producer, dashboard and pytest. If the Python launcher is unavailable, use `python` with Python 3.11. The Spark image includes Python and Java. The matching Delta and Kafka connector jars are in `spark-ivy/jars`.

The launcher waits for Kafka, creates the single-partition topic if needed, then starts Spark, Dash and the producer. Visit [Traffic Pulse](http://127.0.0.1:8050). Allow time for image downloads, the first Spark session and Delta commits. The dashboard can open before the first completed batch. To inspect progress from another terminal run `docker compose logs -f spark`.

**For a demo**, set `BACKFILL_HOURS=24` in `.env` before starting. The producer seeds 40 samples per hour by default and then switches to live generation. Return this setting to zero before the next start to avoid another seed with new IDs. Try filtering to rain, then compare inbound and outbound flows. Check Data Quality to see how backfill affects the late count.

**Stop** with Ctrl+C in the launcher terminal. It closes both local processes and stops Spark and Kafka. If the terminal was closed unexpectedly, stop containers with `docker compose stop`. Restart with the same launcher and data directory. Kafka uses a persistent Docker volume. Keep the Spark checkpoint, snapshot and tables together.

## Architecture

```mermaid
flowchart LR
    P[Python producer on Windows] --> K[Kafka 4.2.0 KRaft]
    K --> S[Spark Structured Streaming]
    S --> B[(Bronze raw Delta)]
    S --> V[Validate the same micro-batch after Bronze commit]
    V --> Q[(Quarantine Delta)]
    V --> C[(Silver Delta)]
    C --> G[(Gold facts and hourly measures)]
    R[Chennai reference data] --> P
    R --> D[(Gold dimensions)]
    V --> M[Batch metrics]
    M --> A[Atomic JSON snapshot]
    G --> A
    A --> U[Dash and Plotly on Windows]
```

One Apache Spark 3.5.1 driver runs in `local[2]` inside one container. Spark handles Kafka offsets, checkpoints, Delta Lake 3.2.0 writes and lookups. Within `foreachBatch`, Python validates a bounded batch and builds additive measures on the driver. Each stage receives the current batch in memory. No periodic Bronze scans, separate Spark cluster, Hive catalog or external database are needed.

### Storage and recovery

All paths below are relative to `DATA_DIR`, which defaults to `./warehouse/pulse`. The previous warehouse layout is left untouched.

| Path | Contents |
| --- | --- |
| `bronze` | Append-only Kafka value bytes, decoded JSON text, topic, partition, offset, Kafka timestamp, Spark ingestion timestamp and batch ID |
| `silver` | One accepted record per event ID with source coordinates, typed fields, IST hour, peak flag, speed band and late flag |
| `quarantine` | Rejected payload text, source coordinates, late flag and first rejection reason. Use topic, partition and offset to retrieve original bytes in Bronze |
| `dim_road`, `dim_zone` | Static reference snapshots created on first start. Roads include zone and model limit, zones include type and centroid |
| `fact_traffic` | Accepted events with IST date and incident indicator |
| `hourly` | One row per batch, IST hour start (epoch seconds), road, zone and weather. Counts and sums include speed, congestion, violations, inbound traffic, vehicle mix and incident breakdowns |
| `snapshot.json` | Rolling traffic aggregates and cumulative quality counters, published after successful Delta writes |
| `checkpoint` | Spark query offsets and commit logs |

On first start the query reads the earliest retained Kafka offsets. Subsequent starts resume the checkpoint. A stable transaction application ID per table and the Spark batch ID make Delta retries idempotent. Validation orders records by partition and offset, checks accepted IDs within the batch and looks up candidate IDs in earlier Silver batches. Excluding the replayed batch prevents its own writes being mistaken for new duplicates. The snapshot ignores repeat batch IDs and is replaced atomically.

Each table commits independently. A failure can leave tables temporarily out of sync until the same batch retries. Use one writer. Never delete just the checkpoint or snapshot, change topic in place or reuse a directory for a different stream. For a fresh demo choose both a new topic and a new data directory. Back up the whole directory while stopped. Kafka retention is configured for 48 hours. Missing offsets cause a visible streaming failure and require recovery from retained data or a fresh demo.

### Quality rules

- The producer assigns separate event and vehicle UUIDs. Duplicate injection republishes a cached clean event byte for byte. Other scenarios include missing fields, nulls, impossible speeds, malformed bytes, schema drift, wrong types and shifted timestamps. The dirty sampling probability differs from the rejection rate.
- Silver requires a JSON object with the expected fields, valid enumerations, road–zone match, numeric coordinates, integer congestion from 1 to 5, integer speed from 0 to 160 km/h and an offset-aware timestamp. A plausible speed above the model road limit is counted as a violation. Unknown fields go to quarantine.
- Age uses Spark ingestion time, so queue delays and intentional backfills count. More than 60 seconds ahead is rejected. More than 10 minutes behind is flagged late. Through 48 hours, valid late records update their original IST hour. Older events go to quarantine as `too_late`. No watermark drops records. Late counts cover records reaching timestamp validation, including late duplicates.
- Validation takes precedence over deduplication. The first valid occurrence of an ID wins. Peak hours are 08–10 and 17–20 inclusive in Asia/Kolkata. Speed bands start at 0, 30 and 70 km/h.

## Dashboard

**Overview** shows accepted events, event-weighted speed, congestion, busiest zone by congestion, hourly activity, incident events and limit violations. Mean congestion below 2.5 is light, 2.5 to below 3.5 is moderate and 3.5 or above is heavy.

**Traffic Analysis** compares zone centroids, road speeds, hourly and rolling congestion, directional flow, vehicle share, weather and incidents. The 6/24/48-hour filters include the current partial IST hour. Charts show hours with observations. Map tiles require internet access.

**Data Quality** shows cumulative outcomes and rejection reasons across completed batches. Late events overlap these outcomes. Traffic filters apply only to the first two tabs.

![Data Quality showing validation outcomes and rejection reasons from a local run](docs/data-quality.png)

**Pipeline Health** distinguishes the browser refresh clock from the latest completed batch and ingestion timestamp. Throughput is the latest input count divided by wall time between completions, including idle time. It is unavailable for the first batch. Ingestion-to-Gold latency excludes time waiting in Kafka. A stale indicator means no successful nonempty batch for at least three trigger intervals or 120 seconds, whichever is longer. It cannot distinguish idle input from a stopped process. Counts exclude in-flight work.

Dash checks one snapshot every 15 seconds and caches it by file metadata. Speed and congestion use sums divided by counts. The retained analytical SQL queries are optional full-history reports. After a successful run with accepted events, stop the launcher and run this separately to avoid two Spark drivers.

```powershell
docker compose run --rm --no-deps spark /opt/spark/bin/spark-submit --driver-memory 896m --driver-class-path '/connectors/*' /project/apps/run_sql_analytics.py
```

## Resource budget and settings

Designed for an 8 GB Windows laptop. Default limits are 768 MiB for Kafka and 2 GiB for Spark with an 896 MiB driver heap and two CPUs. Leave room for Docker Desktop, Windows, Python and the browser. The producer defaults to one acknowledged event per second. The trigger defaults to 45 seconds with up to 1,000 offsets per batch. Cold starts and slow storage can take longer.

Use simple unquoted `KEY=value` lines in [.env.example](.env.example) copied to `.env`. Environment variables take precedence. Restart after edits.

| Settings | Purpose |
| --- | --- |
| `KAFKA_PORT`, `TRAFFIC_TOPIC`, `DASH_PORT`, `DATA_DIR` | Local broker port, topic, dashboard port and shared host directory |
| `EVENTS_PER_SECOND`, `DIRTY_RATE`, `BACKFILL_HOURS`, `BACKFILL_PER_HOUR` | Live target rate, corruption probability and optional seed volume |
| `SPARK_THREADS`, `SPARK_MEMORY`, `DRIVER_MEMORY`, `KAFKA_MEMORY` | Local parallelism and memory limits |
| `MAX_OFFSETS`, `BATCH_SECONDS` | Batch size and trigger interval |
| `UI_PORT` | Optional Kafka UI on localhost, default 8090. Start with `docker compose --profile ui up -d kafka-ui` and stop with `docker compose --profile ui stop kafka-ui` |

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m compileall -q apps dashboard producer tests run_pipeline.py
```

GitHub Actions runs these lightweight checks on pushes and pull requests. They exercise the actual generator, validation, quarantine, deduplication, aggregate replay and dashboard functions without Docker.

The local Windows audit passed 66 lightweight tests and one separately enabled Kafka restart test. During a forced interruption after Silver committed, Spark replayed the unfinished batch. Across the recovery checks, all 12 Kafka offsets appeared exactly once in either Silver (4) or quarantine (8). The four Gold facts matched the accepted IDs. These checks cover a short local run. Extended load, a Windows reboot and installation on a second machine remain untested.

For the **opt-in integration test**, stop the launcher and use a separate PowerShell session with Docker Desktop running. The test publishes to an idle topic and restarts Spark. Use matching fresh topic and folder names. Close that PowerShell session afterward to clear the overrides.

```powershell
$env:TRAFFIC_TOPIC = "pulse-check"
$env:DATA_DIR = "./warehouse/check"
$env:KAFKA_PORT = "29092"
$env:PULSE_INTEGRATION = "1"
docker compose up -d --wait kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic pulse-check --partitions 1 --replication-factor 1
docker compose up -d spark
.\.venv\Scripts\python.exe -m pytest tests/test_integration.py -q -s
docker compose stop spark kafka
```

## Limitations

Startup checks compare the checkpoint, recent Bronze transactions and dashboard snapshot using the pinned Spark and Delta log formats. They can detect missing or inconsistent state but cannot reconstruct lost data. If a check fails, restore a consistent backup or use a fresh topic and data directory.

This is a single-broker, single-writer teaching system with local plaintext listeners. It has no replication or high availability. Model limits and the two named segments of Anna Salai / Mount Road are illustrative. Events represent observations, so incident counts can include multiple observations and do not identify distinct incidents. Weather relationships reflect simulation rules. Static dimension changes require a new dataset.

The Python driver collects the bounded batch, so keep message sizes and offset limits modest. Exact historical deduplication reads Silver ID columns and gets more expensive over time. Frequent Delta writes accumulate small files and disk use. The project targets local demonstrations and does not automate compaction, archival or disaster recovery.
