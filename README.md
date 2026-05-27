# Live Traffic Analytics

A real-time traffic data pipeline and visualization system built with Apache Spark, Kafka, and Dash. This project implements a medallion architecture (Bronze, Silver, Gold layers) to process raw traffic events and provide interactive analytics dashboards.

## Project Overview

The system captures real-time traffic events from Kafka, processes them through a multi-layer data warehouse using Spark and Delta Lake, runs analytics queries, and displays results in a professional web dashboard.

**Architecture:** Bronze Layer (raw data) → Silver Layer (cleaned/validated) → Gold Layer (aggregated facts/dimensions) → Analytics Dashboard

## Core Components

### Infrastructure (Docker Compose)

The project uses Docker containers orchestrated by docker-compose.yml:

- **PostgreSQL (Hive Metastore)**: Port 5435 - Metadata store for Hive
- **Hive Metastore**: Port 9083 - Manages table metadata
- **Apache Spark Master**: Port 7077/8080 - Cluster manager and driver
- **Apache Spark Worker**: 1 core, 1GB memory - Executor node
- **Apache Kafka**: Port 9092 (internal), 29092 (external) - Message broker
- **Kafka UI**: Port 8081 - Web UI for Kafka monitoring
- **PostgreSQL (Dashboard)**: Port 5436 - Dashboard data store

Start all services:
```bash
docker-compose up -d
```

### Data Pipeline (Spark Applications)

#### 1. Traffic Producer (producer/traffic_dirty_producer.py)

Generates synthetic traffic events and publishes to Kafka. Produces 70% clean events and 30% corrupted events to simulate real-world data quality issues.

**Features:**
- Generates 100-150 events per batch every 5 seconds
- Clean events: Valid vehicle_id, road_id, city_zone, speed (20-100 km/h), congestion_level (1-5), weather, timestamp
- Dirty events: 9 types of corruption (null values, negative speeds, extreme speeds, duplicates, late timestamps, future timestamps, wrong data types, schema drift, malformed JSON)

**Run:**
```bash
python producer/traffic_dirty_producer.py
```

#### 2. Bronze Layer (apps/traffic_bronze.py)

Reads raw events from Kafka and writes them to Delta Lake in their raw form.

**What it does:**
- Connects to Kafka topic "traffic-topic"
- Streams raw JSON events
- Applies schema to parse JSON
- Writes to warehouse/traffic_bronze as Delta table
- Checkpoint location: warehouse/chk/traffic_bronze

**Status:** WORKING - Creates _delta_log with 30+ commits

**Run:**
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/traffic_bronze.py
```

#### 3. Silver Layer (apps/traffic_silver.py)

Transforms and validates Bronze data. Applies data quality checks, deduplication, and feature engineering.

**Features:**
- Casts speed to integer with fallback for invalid values
- Validates timestamps (event_time in reasonable range)
- Deduplicates based on vehicle_id within 15-minute watermark
- Flags speed violations
- Adds peak hour flag
- Creates speed bands (slow/medium/fast)

**Status:** NOT IMPLEMENTED AS BATCH - Currently designed for streaming but has issues with state management. Recommended: Convert to batch ETL with 30-second loop.

**Expected output:** warehouse/traffic_silver (Delta format)

#### 4. Gold Layer (apps/traffic_gold.py)

Creates dimension and fact tables from Silver data for BI and reporting.

**Creates:**
- dim_zone: Zone reference data
- fact_traffic: Traffic events fact table

**Status:** BLOCKED - Requires Silver layer to produce _delta_log successfully

**Run (when Silver is fixed):**
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /opt/spark-apps/traffic_gold.py
```

#### 5. Analytics SQL Jobs (apps/run_sql_analytics.py)

Executes SQL queries on Gold layer tables and exports results as CSV files.

**Exports 15 analytics datasets:**
- avg_speed_by_road
- avg_speed_by_weather
- high_risk_zone_analysis
- hourly_traffic_analysis
- most_congested_zones
- peak_hour_traffic
- road_type_analysis
- speed_band_distribution
- speed_limit_violations
- top_busy_roads
- total_vehicles_processed
- traffic_distribution_by_weather
- vehicle_count_by_zone
- weather_vs_congestion
- zone_category_analysis

**Output location:** warehouse/analytics_exports/

**Status:** WORKING - Creates CSV exports every time it runs

**Run:**
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /opt/spark-apps/run_sql_analytics.py
```

### Dashboard Visualization

#### Dashboard Application (dashboard.py)

Interactive web-based traffic analytics dashboard built with Dash and Plotly.

**Features:**
- Auto-loads all 15 CSV analytics exports from warehouse/analytics_exports/
- Dark modern theme with professional styling
- 4 KPI cards displaying key metrics
- 5 interactive Plotly charts with hover details
- 10-second auto-refresh interval
- Responsive grid layout
- Real-time data updates

**KPI Metrics:**
1. Total Vehicles Processed
2. Average Speed (all roads)
3. High Congestion Zones Count
4. Speed Violations Count

**Charts:**
1. Average Speed by Road (Top 10)
2. Most Congested Zones
3. Traffic Impact by Weather Conditions
4. Peak Hour Traffic Distribution
5. High Risk Zone Analysis

**Dependencies:** Dash 2.14.2, Plotly 5.18.0, Pandas 2.1.4, python-dateutil 2.8.2

**Port:** 8050

**Run locally:**
```bash
pip install -r requirements-dashboard.txt
python dashboard.py
```

**Access:** http://localhost:8050

**Run in Docker:**
```bash
docker build -f Dockerfile.dashboard -t traffic-dashboard .
docker run -p 8050:8050 traffic-dashboard
```

#### Startup Scripts

- **start-dashboard.bat** (Windows) - Automated setup and launch script
- **start-dashboard.sh** (Linux/Mac) - Bash version of startup script

Both scripts:
1. Verify Python installation
2. Install dependencies from requirements-dashboard.txt
3. Check analytics_exports directory exists
4. Start dashboard on port 8050

## Project Structure

```
live-traffic-analytics/
├── README.md                           # This file
├── docker-compose.yml                  # Infrastructure orchestration
├── requirements-dashboard.txt           # Python dependencies
│
├── producer/
│   └── traffic_dirty_producer.py       # Kafka event producer (70% clean, 30% dirty)
│
├── apps/
│   ├── traffic_bronze.py               # Bronze layer: raw data ingestion
│   ├── traffic_silver.py               # Silver layer: validation/cleaning
│   ├── traffic_gold.py                 # Gold layer: dimension/fact tables
│   └── run_sql_analytics.py            # Analytics query execution
│
├── dashboard/
│   ├── dashboard.py                    # Dash web application (CORE)
│   ├── start-dashboard.bat             # Windows launcher
│   ├── start-dashboard.sh              # Linux/Mac launcher
│   ├── Dockerfile.dashboard            # Docker container definition
│   └── requirements-dashboard.txt      # Python dependencies
│
├── hive-conf/
│   └── hive-site.xml                   # Hive configuration
│
└── warehouse/                          # Data lake (generated by Spark)
    ├── traffic_bronze/                 # Raw events (Delta table)
    ├── traffic_silver/                 # Cleaned events (Delta table)
    ├── dim_zone/                       # Zone dimension (Parquet)
    ├── fact_traffic/                   # Traffic facts (Parquet)
    ├── analytics_exports/              # CSV exports
    │   ├── avg_speed_by_road/
    │   ├── high_risk_zone_analysis/
    │   ├── most_congested_zones/
    │   ├── peak_hour_traffic/
    │   └── ... (15 total)
    └── chk/                            # Checkpoint directories
        ├── traffic_bronze/
        └── traffic_silver/
```

## Quick Start

### 1. Start Infrastructure
```bash
docker-compose up -d
```

### 2. Start Kafka Producer
```bash
python producer/traffic_dirty_producer.py
```

This generates traffic events to Kafka topic "traffic-topic".

### 3. Start Bronze Layer
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/spark-apps/traffic_bronze.py
```

Wait for Spark to start (check Spark UI at localhost:8080).

### 4. Run Analytics
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /opt/spark-apps/run_sql_analytics.py
```

This exports CSV analytics files.

### 5. Start Dashboard
```bash
python dashboard.py
```

Open browser to http://localhost:8050

## Key Technologies

- **Apache Spark 3.5.1** - Distributed data processing
- **Delta Lake 3.2.0** - ACID data lake layer
- **Apache Kafka 3.5.1** - Real-time streaming
- **Apache Hive 3.1.3** - Metadata management
- **PostgreSQL 13** - Metastore and dashboard data
- **Dash 2.14.2** - Web application framework
- **Plotly 5.18.0** - Interactive visualizations
- **Docker** - Container orchestration

## Configuration

### Spark Configuration
- Master: spark://spark-master:7077
- Worker: 1 core, 1GB memory
- Ivy cache: /tmp/.ivy

### Kafka Configuration
- Bootstrap servers (internal): kafka:9092
- Bootstrap servers (external): localhost:29092
- Topic: traffic-topic

### PostgreSQL Instances
1. Hive Metastore: localhost:5435 (user: hive, password: hive)
2. Dashboard DB: localhost:5436 (user: traffic, password: traffic)

### Dashboard Theme Colors
- Dark background: #0A0E27
- Card background: #1A1F3A
- Primary (cyan): #00D9FF
- Success (green): #4ECB71
- Warning (orange): #FFB84D
- Danger (red): #FF5757

## Known Issues and Next Steps

### Silver Layer
Current implementation uses Spark Structured Streaming with state management, which terminates prematurely. Recommended fix:
- Convert to batch ETL with 30-second processing loop
- Replace streaming with batch read/write cycle
- Remove watermark and dropDuplicates operations
- Implement deduplication logic within batch processing

### Data Quality
The producer intentionally generates 30% corrupted data to test data quality pipelines:
- Null/missing values
- Out-of-range values
- Duplicate records
- Invalid timestamps
- Schema drift

This is intentional for testing data cleaning logic.

## Performance Notes

- Dashboard refreshes every 10 seconds
- Spark executors limited to 1GB memory (adjust in docker-compose.yml if needed)
- CSV exports are read from disk; consider caching for high-frequency updates
- Bronze layer writes are append-only; consider compaction for production

## Monitoring

### Spark UI
http://localhost:8080 - Monitor jobs, stages, and tasks

### Kafka UI
http://localhost:8081 - View topics, partitions, and messages

### Database Connections
```bash
# Hive Metastore (localhost:5435)
psql -h localhost -p 5435 -U hive -d metastore

# Dashboard DB (localhost:5436)
psql -h localhost -p 5436 -U traffic -d trafficdb
```

## Cleanup

To clean up generated data:
```bash
# Stop all containers
docker-compose down

# Remove data volumes
docker-compose down -v

# Clean warehouse directory
rm -rf warehouse/
```

## License

This project is for educational and demonstration purposes.

## Support

For issues or questions about the traffic analytics system, verify:
1. All Docker containers are running (docker ps)
2. Kafka producer is generating events
3. Bronze layer is writing to Delta Lake
4. Analytics exports exist in warehouse/analytics_exports/
5. Dashboard can access CSV files at startup
