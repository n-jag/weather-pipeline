# Real-Time Weather Data Pipeline

A production-grade, end-to-end streaming data pipeline built with **Apache Kafka**, **PySpark Structured Streaming**, **Apache Airflow** and **Delta Lake**, running entirely in Docker.

> Built as a portfolio project demonstrating modern data engineering skills.  
> **Author:** Jagathesan Natarajan | [LinkedIn](https://www.linkedin.com/in/jagathesan-natarajan)

---

## Architecture

```
OpenWeatherMap API
        │
        ▼
┌───────────────┐
│ Kafka Producer│  Fetches live weather data every 60s
│  (Python)     │  for 8 European cities → publishes to
└───────┬───────┘  Kafka topic: weather-raw
        │
        ▼ Kafka Topic: weather-raw
┌───────────────────────────────────────┐
│     PySpark Structured Streaming      │
│                                       │
│  BRONZE  Raw JSON, schema-validated   │
│     ↓    Partitioned by country       │
│  SILVER  Cleaned, deduplicated,       │
│     ↓    enriched (wind category,     │
│          comfort index, daytime flag) │
│  GOLD    Hourly aggregations per city │
│          (avg/min/max temp, humidity, │
│           wind, cloud cover)          │
└───────────────┬───────────────────────┘
                │ Delta Lake (local filesystem)
                ▼
┌───────────────────────────────────────┐
│         Apache Airflow DAG            │
│  (hourly schedule)                    │
│                                       │
│  1. Health check Kafka broker         │
│  2. Validate Bronze freshness         │
│  3. Validate Silver freshness         │
│  4. OPTIMIZE + VACUUM Gold table      │
│  5. Generate daily JSON report        │
│  6. Pipeline success notification     │
└───────────────────────────────────────┘
```

---

## Tech Stack

| Component | Technology | Version |
|---|---|---|
| Message Broker | Apache Kafka | 7.4.0 (Confluent) |
| Stream Processing | PySpark Structured Streaming | 3.4.0 |
| Table Format | Delta Lake | 2.4.0 |
| Orchestration | Apache Airflow | 2.8.0 |
| Containerisation | Docker + Docker Compose | 3.8 |
| Language | Python | 3.11 |
| Data Source | OpenWeatherMap API | v2.5 |

---

## Medallion Architecture

### 🥉 Bronze Layer (`/data/bronze/weather/`)
- Raw JSON events as received from Kafka
- Schema enforced via PySpark StructType
- Kafka metadata preserved (partition, offset, timestamp)
- Partitioned by `country`
- Append-only — source of truth, never modified

### 🥈 Silver Layer (`/data/silver/weather/`)
- Null records dropped (city, temp, country required)
- Deduplication on `event_id` within 1-hour watermark window
- Timestamps parsed to proper TimestampType
- Derived columns added:
  - `wind_category` — Beaufort wind scale (Calm → Near Gale)
  - `comfort_index` — Comfortable / Hot / Freezing / Moderate
  - `is_daytime` — boolean based on sunrise/sunset times
  - `temp_fahrenheit` — converted from Celsius
- Partitioned by `country` and `weather_main`

### 🥇 Gold Layer (`/data/gold/weather_hourly/`)
- Hourly aggregations per city using tumbling windows
- Metrics: avg/min/max temperature, avg humidity, avg/max wind speed, avg pressure, avg cloud cover
- Distinct weather conditions observed per hour
- Optimised with Delta OPTIMIZE + ZORDER for fast query access
- Partitioned by `country`

---

## Cities Monitored

| City | Country |
|---|---|
| Berlin | 🇩🇪 Germany |
| Amsterdam | 🇳🇱 Netherlands |
| Stockholm | 🇸🇪 Sweden |
| Helsinki | 🇫🇮 Finland |
| Paris | 🇫🇷 France |
| Brussels | 🇧🇪 Belgium |
| London | 🇬🇧 United Kingdom |
| Rome | 🇮🇹 Italy |

---

## Quick Start

### Prerequisites
- Docker Desktop (or Docker Engine + Docker Compose)
- A free OpenWeatherMap API key — [get one here](https://openweathermap.org/api) (takes 2 minutes)

### 1. Clone the repository
```bash
git clone https://github.com/YOUR_USERNAME/weather-pipeline.git
cd weather-pipeline
```

### 2. Set up environment variables
```bash
cp .env.example .env
# Edit .env and add your OpenWeatherMap API key
```

> **No API key?** The producer automatically falls back to realistic mock data so you can run the full pipeline without registering.

### 3. Start the full stack
```bash
docker-compose up --build
```

This starts all services:
- Kafka + Zookeeper
- Weather producer
- PySpark streaming consumer
- Airflow webserver + scheduler

### 4. Access the UIs

| Service | URL | Credentials |
|---|---|---|
| Airflow UI | http://localhost:8081 | admin / admin |
| Kafka UI | http://localhost:8080 | — |

### 5. Watch data flow

```bash
# See Kafka messages arriving in real time
docker logs -f weather-producer

# See Spark processing Bronze → Silver → Gold
docker logs -f spark-consumer

# Check Delta Lake files on disk
ls -la data/bronze/weather/
ls -la data/silver/weather/
ls -la data/gold/weather_hourly/
```

### 6. Stop everything
```bash
docker-compose down
```

---

## Project Structure

```
weather-pipeline/
├── docker-compose.yml          # Full stack definition
├── .env.example                # Environment variable template
├── .gitignore
│
├── producers/
│   ├── weather_producer.py     # Kafka producer — fetches & publishes
│   ├── Dockerfile
│   └── requirements.txt
│
├── consumers/
│   ├── spark_consumer.py       # PySpark streaming — Bronze→Silver→Gold
│   ├── Dockerfile
│   └── requirements.txt
│
├── dags/
│   └── weather_pipeline_dag.py # Airflow DAG — orchestration & validation
│
├── data/                       # Created at runtime (gitignored)
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── checkpoints/
│   └── reports/
│
└── docs/
    └── architecture.md
```

---

## Airflow DAG

The hourly DAG validates data quality at each layer and optimises the Gold table:

```
health_check_kafka
       │
   ┌───┴───┐
   ▼       ▼
bronze   silver
validate validate
   │       │
   └───┬───┘
       ▼
 gold_compaction
 (OPTIMIZE + VACUUM)
       │
       ▼
 generate_daily_report
 (/data/reports/YYYY-MM-DD.json)
       │
       ▼
 pipeline_success
```

---

## Key Design Decisions

**Why Kafka for weather data?**  
Weather APIs are pull-based. Wrapping them in a Kafka producer decouples ingestion from processing, allows multiple consumers, and provides a replayable event log — the same pattern used in production telemetry pipelines at scale.

**Why Delta Lake instead of plain Parquet?**  
Delta Lake adds ACID transactions, schema enforcement, time travel, and `OPTIMIZE`/`VACUUM` support. These are production requirements — plain Parquet has no transaction log and cannot deduplicate safely in streaming contexts.

**Why three Medallion layers?**  
Bronze preserves raw source data for auditability and replay. Silver is the trusted, cleaned dataset for analytics. Gold is pre-aggregated for fast dashboard queries. Separating concerns makes debugging, reprocessing and schema evolution straightforward.

**Why Airflow for orchestration?**  
The streaming jobs run continuously. Airflow handles the batch orchestration layer — validating data quality, compacting Delta files, and generating reports on a schedule. This mirrors how production pipelines combine streaming and batch processing.

---

## Sample Gold Layer Output

```json
{
  "city": "Berlin",
  "country": "DE",
  "window_start": "2024-03-13T14:00:00",
  "window_end": "2024-03-13T15:00:00",
  "avg_temp_celsius": 8.3,
  "min_temp_celsius": 7.1,
  "max_temp_celsius": 9.4,
  "avg_humidity_pct": 72.0,
  "avg_wind_speed_ms": 4.2,
  "max_wind_speed_ms": 6.1,
  "avg_pressure_hpa": 1013.0,
  "avg_cloud_cover_pct": 85.0,
  "event_count": 4,
  "weather_conditions_observed": ["Clouds"],
  "predominant_wind_category": "Gentle Breeze",
  "predominant_comfort_index": "Moderate"
}
```

---

## Licence

MIT — free to use, fork and build on.
