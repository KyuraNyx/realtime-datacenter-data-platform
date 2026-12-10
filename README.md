# Real-Time Data Center Telemetry & Analytics Platform

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.8%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-LocalExecutor-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20Star%20Schema-4169E1?logo=postgresql&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7.0%20Raw%20Archive-47A248?logo=mongodb&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-11.3%20Auto--Provisioned-F46800?logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose%20v2-2496ED?logo=docker&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

An end-to-end **Lambda-architecture data engineering platform** that ingests, validates, streams, warehouses, and visualizes IoT telemetry from a simulated 22-device server room (**16 servers across 4 racks, 4 PDUs, and 2 CRAC cooling units**).

Built to demonstrate production-oriented data engineering patterns: **lossless raw archival**, **event-time stateful stream processing**, **idempotent hourly batch ETL**, **automated data-quality quarantine**, **7-day historical backfill**, and **full-stack containerized observability** with a single `docker compose up` command.

---

## Key Engineering Highlights

- **Dual-Path Lambda Architecture:** Combines a low-latency **Speed Layer** (MQTT → Kafka → PySpark Structured Streaming → PostgreSQL/Kafka) with a **Batch Layer** (Kafka → MongoDB Raw Lake → Airflow + Pandas ETL → PostgreSQL Star Schema).
- **Lossless Raw Ingestion & Replayability:** The Kafka archive consumer stores raw payload bytes (including malformed JSON) in MongoDB keyed by `(topic, partition, offset)` using idempotent upserts **before** synchronous offset commits—guaranteeing zero data loss and safe replay.
- **Event-Time Streaming with Watermarks & Watchdogs:** PySpark processes out-of-order telemetry with 5-minute watermarks, sliding 5-minute windows (1-minute slide) for ASHRAE-inspired rack hotspot detection (`INLET`, `DELTA_T`, and `INLET_AND_DELTA_T` with automatic `ACTIVE` → `RESOLVED` transitions), rolling PUE calculation, and a 15-second liveness watchdog for silent/recovered devices.
- **Data Quality Gate & Quarantine Table:** Validates schema, canonical units (`degC`, `kW`), MySQL master metadata, counter monotonicity (`uptime_s`), deduplication, and physical bounds—routing invalid records to `quarantine_invalid_metrics` across 6 audit categories (`malformed`, `out_of_range`, `missing`, `duplicate`, `inconsistent_unit`, `counter_reset`).
- **7-Day Historical Bootstrap & Chaos Injection:** Seeds 168 UTC hours of clean minute-level telemetry at startup, then runs a live simulator capable of controlled fault injection (dirty data, HPC thermal surges, fan faults, and device heartbeat dropouts) with an isolated ground-truth audit log for recall verification.
- **Resource-Tuned 19-Service Stack:** Orchestrated via Docker Compose v2 with strict memory limits (`~3–4 GiB` steady-state), healthcheck dependency chains, and auto-provisioned Grafana dashboards.

---

## System Architecture

```mermaid
flowchart LR
    SIM["IoT Fleet Simulator<br/>(22 Devices: 16 Servers, 4 PDUs, 2 CRACs)<br/>+ Chaos & Dirty-Data Injector"] -->|MQTT QoS 1| MQTT["Eclipse Mosquitto<br/>(:1883)"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge<br/>(device_id key routing)"]
    BRIDGE -->|telemetry.servers / pdus / cracs| KAFKA["Apache Kafka 3.8 KRaft<br/>(:9092 internal / :9094 host)"]

    KAFKA --> SPARK["PySpark Structured Streaming<br/>(Hotspot + Rack Metrics + PUE + Watchdog)"]
    KAFKA --> ARCHIVE["Kafka Archive Consumer<br/>(Idempotent Raw Bytes)"]
    ARCHIVE --> MONGO[("MongoDB 7.0<br/>raw_documents.raw_telemetry")]

    BACKFILL["7-Day Historical Backfill<br/>(168 UTC Hours)"] --> MONGO
    BACKFILL --> PG[("PostgreSQL 16<br/>Star Schema + Streaming Tables")]

    MYSQL[("MySQL 8.4<br/>Master Metadata & Thresholds")] --> AIRFLOW["Apache Airflow<br/>(warehouse_etl @hourly + bootstrap)"]
    MONGO --> AIRFLOW
    AIRFLOW --> PG

    SPARK -->|alerts.hotspot / alerts.heartbeat / telemetry.pue| KAFKA
    SPARK --> PG
    PG --> GRAFANA["Grafana OSS 11.3<br/>(:3000 Auto-Provisioned)"]
```

---

## Dashboards & Observability Showcase

### Real-Time Streaming Telemetry (Grafana — Speed Layer)

Live monitoring of 22 IoT devices powered by **PySpark Structured Streaming** (`5s` dashboard refresh):

<table>
  <tr>
    <td width="50%">
      <img src="docs/images/grafana-realtime-overview.jpg" alt="Real-Time ASHRAE Hotspot Overview" />
      <p align="center"><em>Live ASHRAE hotspot status banner, inlet temperature &amp; ΔT gauges, and per-rack thermal bars</em></p>
    </td>
    <td width="50%">
      <img src="docs/images/grafana-realtime-alerts.jpg" alt="ASHRAE Hotspot Alert Lifecycle" />
      <p align="center"><em>Stateful hotspot alert lifecycle showing <code>ACTIVE</code> (<code>INLET</code>) and auto-<code>RESOLVED</code> (<code>DELTA_T</code>) transitions</em></p>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <img src="docs/images/grafana-realtime-metrics.jpg" alt="Per-Rack Thermal Heatmap & Resource Metrics" />
      <p align="center"><em>1-minute rack thermal heatmap alongside CPU, memory, and fan RPM time-series</em></p>
    </td>
    <td width="50%">
      <img src="docs/images/grafana-realtime-pue-heartbeat.jpg" alt="Rolling PUE & Watchdog Heartbeat Alerts" />
      <p align="center"><em>5-minute rolling PUE gauge/trend (~1.36) and watchdog liveness alerts (<code>SILENT</code> → <code>RECOVERED</code>)</em></p>
    </td>
  </tr>
</table>

### Historical Warehouse, Data Quality & Orchestration (Batch Layer)

7-day analytical warehouse (**PostgreSQL Star Schema**) and hourly ETL orchestrated by **Apache Airflow**:

<table>
  <tr>
    <td width="50%">
      <img src="docs/images/grafana-historical-pue.jpg" alt="7-Day Historical PUE & Power Analytics" />
      <p align="center"><em>Hourly &amp; daily PUE trends (<code>facility_pue_daily</code>) and IT vs. CRAC cooling energy breakdown</em></p>
    </td>
    <td width="50%">
      <img src="docs/images/grafana-historical-correlation.jpg" alt="Workload vs Power & Thermal Correlation" />
      <p align="center"><em>Diurnal CPU workload correlation against facility/IT power draw and server temperatures</em></p>
    </td>
  </tr>
  <tr>
    <td width="50%">
      <img src="docs/images/grafana-historical-quarantine.jpg" alt="Data Quality Quarantine Audit" />
      <p align="center"><em>Per-rack hotspot aggregation and <code>quarantine_invalid_metrics</code> audit across 6 anomaly categories</em></p>
    </td>
    <td width="50%">
      <img src="docs/images/airflow-warehouse-dag.png" alt="Apache Airflow warehouse_etl DAG" />
      <p align="center"><em>Apache Airflow <code>warehouse_etl</code> (<code>@hourly</code> UTC) DAG managing transactional warehouse loads</em></p>
    </td>
  </tr>
</table>

---

## Data Flow & Pipeline Layers

### 1. Ingestion & Streaming Layer (`bridge`, `archive`, `hotspot`)
- **Topic-Driven Partitioning (`src/bridge/router.py`):** Extracts `device_id` directly from the MQTT topic path (`datacenter/rack/{rack_id}/{type}/{device_id}` or `datacenter/facility/crac/{device_id}`) as the Kafka message key so even malformed JSON payloads partition deterministically without blocking ingestion.
- **Lossless Raw Archival (`src/archive/main.py`):** Consumes `telemetry.servers`, `telemetry.pdus`, and `telemetry.cracs` in batches, performs idempotent `$setOnInsert` bulk writes into MongoDB with a unique index on `(topic, partition, offset)`, and commits Kafka offsets only after persistence succeeds.
- **Stateful Streaming Analytics (`src/streaming/`):**
  - **Hotspot Detection (`alert_hotspot` & `alerts.hotspot`):** 5-minute sliding window (1-minute slide, 5-minute watermark). Triggers `ACTIVE` alerts when rack `avg(inlet_temp_c) > 27.0°C` (`INLET`), `max(outlet - inlet) > 20.0°C`, or rack `avg_delta_t_c` exceeds peer racks in the same window by `> 5.0°C` (`DELTA_T` / `INLET_AND_DELTA_T`), automatically marking windows `RESOLVED` when conditions normalize.
  - **Per-Rack Minute Metrics (`streaming_rack_metrics`):** 1-minute tumbling window aggregating inlet/outlet temperature, ΔT, CPU %, memory %, and fan RPM per rack.
  - **Rolling PUE (`streaming_pue` & `telemetry.pue`):** 5-minute sliding PUE computed as `1.10 × (ΣPDU_kW + ΣCRAC_kW) / ΣPDU_kW`.
  - **Liveness Watchdog (`device_last_seen` & `alert_device_heartbeat`):** Polls every 15 seconds to flag devices silent for `> 2 minutes` (`SILENT`) and log recovery (`RECOVERED`) when telemetry resumes.

### 2. Batch Warehouse & Data Quality Layer (`backfill`, `etl-bootstrap`, `warehouse_etl`)
- **Master Data Management (`MySQL`):** Stores authoritative rack topology (`master_racks`), device inventory (`master_devices`), and warning/critical validation bands (`master_thresholds`).
- **Hourly Transactional ETL (`src/etl/pipeline.py`, `src/airflow/dags/warehouse_etl.py`):**
  - Triggered `@hourly` by Airflow (`warehouse_etl` DAG) plus initial 7-day bootstrap (`etl-bootstrap`).
  - Rebuilds each UTC hour transactionally in PostgreSQL (`dim_rack`, `dim_device`, `dim_time`, `fact_server_metrics` at `(device_key, minute_timestamp)` grain, and `fact_facility_power_hourly` with `facility_pue_daily` view).
  - Quarantines invalid payloads idempotently (keyed by MongoDB `source_id`) into `quarantine_invalid_metrics` with raw payload preservation for auditability.

---

## Tech Stack & Container Topology

| Service | Role | Host Port | Memory Limit |
| :--- | :--- | :--- | :--- |
| `mosquitto` | Eclipse Mosquitto MQTT Broker | `127.0.0.1:1883` | `64 MB` |
| `kafka` | Apache Kafka 3.8 (KRaft mode, 4 partitions) | `127.0.0.1:9094` | `768 MB` (`-Xmx512m`) |
| `mongodb` | Raw telemetry document store (`raw_telemetry`) | `127.0.0.1:27017` | `512 MB` (`0.25 GB` cache) |
| `mysql` | Master device & threshold metadata | `127.0.0.1:3306` | `640 MB` |
| `postgres` | Star Schema DW, streaming tables & Airflow DB | `127.0.0.1:5432` | `384 MB` |
| `airflow-webserver` | Apache Airflow Web UI (2 Gunicorn workers) | `127.0.0.1:8080` | `896 MB` |
| `airflow-scheduler` | Schedules `warehouse_etl` (`@hourly` UTC) | — | `896 MB` |
| `hotspot` | PySpark Structured Streaming + watchdog | — | `1024 MB` (`512m` driver) |
| `bridge` | MQTT `datacenter/#` → Kafka topic router | — | `192 MB` |
| `archive` | Lossless Kafka → MongoDB raw archiver | — | `192 MB` |
| `simulator` | 22-device telemetry generator + fault injector | — | `192 MB` |
| `grafana` | Real-time & 7-day historical dashboards | `127.0.0.1:3000` | `256 MB` |
| *Init / Bootstrap Jobs* | `kafka-init`, `schema-init`, `master-init`, `airflow-db-init`, `airflow-init`, `backfill`, `etl-bootstrap` | — | `512–768 MB` (one-shot) |

---

## Quick Start

### Prerequisites
- **Docker Engine / Docker Desktop** with **Docker Compose v2** (`docker compose version`)
- **RAM:** 16 GB recommended (8 GB minimum with ≥ 6 GB allocated to Docker/WSL2; steady-state footprint is ~3–4 GiB)
- **Python 3.11+** *(optional, only needed to run `pytest` directly from the host)*

### 1. Configure Environment
```bash
git clone https://github.com/KyuraNyx/realtime-datacenter-data-platform.git
cd realtime-datacenter-data-platform
cp .env.example .env
```
> **Note:** Update all `change_me_*` credentials in `.env` before exposing any services beyond `127.0.0.1`.

### 2. Launch the Entire Stack
```bash
docker compose up -d --build --wait
```
On first boot, Compose automatically initializes Kafka topics, PostgreSQL/MySQL schemas, Airflow metadata, a 168-hour (7-day) historical backfill, and runs `etl-bootstrap` before starting the live streaming and scheduler services.

### 3. Verify Bootstrap & Service Health
```bash
docker compose ps -a
docker compose logs -f backfill etl-bootstrap
```
Wait until `backfill` and `etl-bootstrap` exit with `0` and all runtime services report `Up` / `healthy`.

### 4. Access Observability & Orchestration UIs
- **Grafana (`http://127.0.0.1:3000`):** Anonymous Viewer access enabled by default; auto-provisioned with **Data Center - Real-Time Telemetry** and **Data Center - Historical Analytics**.
- **Apache Airflow (`http://127.0.0.1:8080`):** Default credentials from `.env` (`admin` / `change_me_airflow`); inspect and trigger the `warehouse_etl` DAG.

---

## Live Fault & Anomaly Demo Mode

By default, the simulator triggers thermal surges every 50 minutes (`HPC_SURGE_EVERY=10`), fan faults every 2 hours (`FAN_FAULT_EVERY=24`), and device dropouts every 30 minutes (`SIM_DROPOUT_INTERVAL_S=1800`). To showcase all streaming alerts and recovery states within 3–5 minutes:

1. Set fast-demo parameters in `.env`:
   ```env
   HPC_SURGE_EVERY=2
   FAN_FAULT_EVERY=2
   FAN_FAULT_RACK=RACK-03
   SIM_DROPOUT_INTERVAL_S=300
   SIM_DROPOUT_DURATION_S=150
   SIM_DROPOUT_DEVICE=srv-r03-04
   ```
   *(Use `1` instead of `2` for continuous active alerts, or `2` to demonstrate `ACTIVE` → `RESOLVED` transitions.)*

2. Recreate the `simulator` container to apply the updated environment:
   ```bash
   docker compose up -d simulator
   docker compose logs -f simulator hotspot
   ```

---

## Testing & Verification

The repository includes unit tests and an end-to-end integration test (`src/tests/test_pipeline.py`) that exercises `MQTT → Kafka → MongoDB/Spark → Airflow → PostgreSQL`, evaluates recall across all 6 dirty-data categories in an isolated test hour, and cleans up synthetic test records afterward.

```bash
set -a && source .env && set +a
pytest src/tests -v
```

---

## Project Structure

```text
.
├── .env.example                # Environment template (ports, DB credentials, simulator knobs)
├── .gitignore
├── Dockerfile                  # Shared Python runtime (simulator, bridge, archive, backfill)
├── Dockerfile.airflow          # Airflow image + Pandas warehouse ETL dependencies
├── Dockerfile.spark            # PySpark + OpenJDK 17 + bundled Kafka connector JARs
├── docker-compose.yml          # Full 19-service orchestration with healthchecks & mem limits
├── pytest.ini
├── requirements.txt
├── config/
│   ├── grafana/
│   │   ├── dashboards/         # Auto-provisioned realtime.json & historical.json
│   │   └── provisioning/       # PostgreSQL datasource & dashboard provider configs
│   └── mosquitto/              # Eclipse Mosquitto broker configuration
├── docs/
│   └── images/                 # Grafana dashboard & Airflow DAG screenshots
└── src/
    ├── constants.py            # Single source of truth for Kafka topics, PUE & ASHRAE limits
    ├── airflow/dags/           # warehouse_etl (@hourly UTC) DAG definition
    ├── archive/                # Lossless Kafka -> MongoDB raw consumer
    ├── bridge/                 # MQTT -> Kafka topic router & bridge service
    ├── etl/                    # Pandas validation, quarantine engine & Star Schema loader
    ├── master/                 # MySQL master fleet & threshold DDL/seed
    ├── simulator/              # 22-device generator, dirty-data injector & 7-day backfill
    ├── streaming/              # PySpark Structured Streaming, rules, watchdog & DDL
    ├── tests/                  # Unit & end-to-end integration test suite (pytest)
    └── warehouse/              # PostgreSQL Star Schema DDL & facility_pue_daily view
```

---

## Author

**Hayqal Husein Alhabsyi** — [@KyuraNyx](https://github.com/KyuraNyx)

Released under the [MIT License](LICENSE).
