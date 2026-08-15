# Live Traffic Analytics Platform 🚦

A robust, end-to-end real-time data engineering pipeline and analytics platform built with **Apache Spark**, **Apache Kafka**, **Delta Lake**, and **Dash**. This project implements an industry-standard **Medallion Architecture** (Bronze, Silver, Gold layers) to ingest, process, and visualize high-velocity traffic events.

## 🌟 Project Highlights

* **End-to-End Pipeline**: Handles the entire data lifecycle from live event generation (Python Producer) to ingestion (Kafka), stream processing (Spark Structured Streaming), batch aggregation (Spark SQL), and visualization (Dash).
* **Medallion Architecture**: Enforces ACID compliance and data quality through Delta Lake layers (Bronze for raw data, Silver for deduplication/cleaning, Gold for optimized Fact and Dimension tables).
* **Containerized Microservices**: Fully orchestrated using Docker Compose, simulating a distributed ecosystem on a single machine.
* **Notion-Style Dashboard**: A minimalist, interactive UI built with Dash and Plotly to track live congestion, peak-hour distributions, and active incidents.

---

## 🏗️ Architecture Overview

The system captures real-time traffic events from Kafka, processes them through a multi-layer Delta Lake warehouse using Spark, executes analytics queries, and displays the results in a live web dashboard.

**Data Flow**:
`Live IoT Feed (Producer)` → `Kafka` → `Bronze Layer (Raw)` → `Silver Layer (Clean/Dedup)` → `Gold Layer (Aggregated)` → `CSV Exports` → `Analytics Dashboard`

### Core Technologies
- **Data Processing**: Apache Spark 3.5.1 (PySpark)
- **Data Lake**: Delta Lake 3.2.0
- **Streaming**: Apache Kafka 3.5.1
- **Orchestration**: Docker, Docker Compose
- **Visualization**: Python, Dash 2.14.2, Plotly 5.18.0, Pandas

---

## 🚀 Quick Start (Automated)

The entire infrastructure and pipeline has been automated. You can run the entire project end-to-end with a single script.

### Prerequisites
- Docker & Docker Compose
- Python 3.9+
- Windows OS (for `.bat` execution, easily adaptable to bash)

### Run the Pipeline
1. Clone the repository.
2. Double-click or run the orchestrator script from the root directory:
```cmd
.\run_pipeline.bat
```

**What the script does automatically:**
1. Spins up the Docker infrastructure (Kafka, Spark Master/Worker, Hive).
2. Starts the **Live Traffic Producer** in the background to simulate real-time IoT events.
3. Executes the **Bronze Layer** (120s Spark Structured Streaming job).
4. Executes the **Silver Layer** (Data quality checks, casting, and deduplication).
5. Executes the **Gold Layer** (Fact and Dimension table creation).
6. Executes the **Analytics Layer** (SQL aggregations exported to CSV).
7. Launches the **Dash Web Application**.

Once complete, open your browser to [http://localhost:8050](http://localhost:8050).

---

## 📂 Project Structure

```text
live-traffic-analytics/
├── docker-compose.yml                  # Infrastructure orchestration
├── run_pipeline.bat                    # Automated end-to-end orchestrator
│
├── producer/
│   ├── traffic_dirty_producer.py       # Kafka event producer (70% clean, 30% dirty)
│   └── reference_data.py               # Real Chennai road/zone reference data
│
├── apps/
│   ├── traffic_bronze.py               # Bronze layer: raw data ingestion
│   ├── traffic_silver.py               # Silver layer: validation/cleaning
│   ├── traffic_gold.py                 # Gold layer: dimension/fact tables
│   └── run_sql_analytics.py            # Analytics query execution
│
├── dashboard/
│   ├── dashboard.py                    # Dash web application
│   └── start-dashboard.bat             # Dashboard launcher
│
├── tests/
│   ├── test_producer.py                # Unit tests for event generation
│   └── test_silver_logic.py            # Unit tests for DQ/casting/dedup logic
│
└── warehouse/                          # Delta Lake (generated at runtime)
```

---

## 🛠️ Deep Dive: The Data Pipeline

### 1. The Traffic Producer
Generates synthetic Chennai traffic events and publishes to Kafka. Produces 70% clean events and 30% corrupted events (nulls, duplicates, future timestamps) to stress-test the data quality pipelines. Simulates diurnal traffic patterns and weather-correlated incidents (e.g., waterlogging during storms).

### 2. Bronze Layer
Connects to the Kafka `traffic-topic`, parses raw JSON events, and writes them to a Delta table in append-only mode.

### 3. Silver Layer
Transforms and validates the Bronze data. Features include:
- Casting schemas and handling invalid data types.
- Validating timestamps and filtering anomalies.
- Deduplication using `dropDuplicates` and an anti-join against existing Silver rows.
- Feature engineering (flagging speed violations, creating speed bands).

### 4. Gold Layer
Builds the BI-ready data models:
- **`dim_zone`**: Reference data for city zones and calculated traffic risk.
- **`dim_road`**: Reference data for roads and speed limits.
- **`fact_traffic`**: Cleaned, structured traffic events.

### 5. Analytics Dashboard
A minimalist, Notion-style Dash application that automatically loads 20 different CSV datasets generated by the SQL analytics layer. Features 6 key KPI metrics and 9 interactive Plotly charts, including a live open-street congestion map. Auto-refreshes every 10 seconds to display the latest processed data.
