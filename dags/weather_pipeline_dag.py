"""
Weather Pipeline — Apache Airflow DAG
────────────────────────────────────────────────────────────────
Orchestrates the full weather data pipeline:

  1. health_check        — verify Kafka broker is reachable
  2. validate_bronze     — check Bronze Delta table has recent data
  3. validate_silver     — check Silver Delta table has recent data
  4. run_gold_compaction — optimise Gold Delta table (OPTIMIZE + ZORDER)
  5. generate_report     — produce daily summary stats to /data/reports/
  6. pipeline_success    — final success notification

Schedule: Every hour
SLA:       30 minutes (alerts if tasks exceed this)

Author: Jagathesan Natarajan
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

# ── DEFAULT ARGS ──────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner":            "jagathesan",
    "depends_on_past":  False,
    "start_date":       datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=3),
    "sla":              timedelta(minutes=30),
}

# ── PATHS ─────────────────────────────────────────────────────────
BRONZE_PATH  = "/data/bronze/weather"
SILVER_PATH  = "/data/silver/weather"
GOLD_PATH    = "/data/gold/weather_hourly"
REPORTS_PATH = "/data/reports"


# ════════════════════════════════════════════════════════════════
# TASK FUNCTIONS
# ════════════════════════════════════════════════════════════════

def check_kafka_health(**context):
    """
    Verify Kafka broker is reachable by listing topics.
    Raises an exception if broker is unreachable — fails the DAG run.
    """
    from kafka import KafkaAdminClient
    from kafka.errors import NoBrokersAvailable

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

    try:
        admin = KafkaAdminClient(
            bootstrap_servers=bootstrap_servers,
            client_id="airflow-health-check",
            request_timeout_ms=5000,
        )
        topics = admin.list_topics()
        admin.close()
        logger.info(f"✔ Kafka healthy — {len(topics)} topics found: {topics}")
        return "kafka_healthy"
    except NoBrokersAvailable:
        logger.error("✘ Kafka broker unreachable")
        raise
    except Exception as e:
        logger.error(f"✘ Kafka health check failed: {e}")
        raise


def validate_bronze_data(**context):
    """
    Check that Bronze Delta table exists and has data written
    within the last 2 hours. Raises on failure.
    """
    bronze_path = Path(BRONZE_PATH)

    if not bronze_path.exists():
        raise FileNotFoundError(
            f"Bronze table not found at {BRONZE_PATH}. "
            "Is the Spark consumer running?"
        )

    # Check for recent parquet files (Delta writes parquet parts)
    parquet_files = list(bronze_path.rglob("*.parquet"))
    if not parquet_files:
        raise ValueError("Bronze table exists but contains no parquet files.")

    # Check most recent file is within 2 hours
    latest_mtime = max(f.stat().st_mtime for f in parquet_files)
    age_minutes  = (datetime.now().timestamp() - latest_mtime) / 60

    if age_minutes > 120:
        raise ValueError(
            f"Bronze data is stale — most recent file is "
            f"{age_minutes:.0f} minutes old (threshold: 120 min)"
        )

    logger.info(
        f"✔ Bronze table valid — {len(parquet_files)} files, "
        f"most recent: {age_minutes:.1f} min ago"
    )

    # Push stats to XCom for downstream tasks
    context["ti"].xcom_push(
        key="bronze_stats",
        value={
            "file_count": len(parquet_files),
            "latest_age_minutes": round(age_minutes, 1),
        }
    )


def validate_silver_data(**context):
    """
    Check Silver table exists and has been updated recently.
    """
    silver_path = Path(SILVER_PATH)

    if not silver_path.exists():
        raise FileNotFoundError(f"Silver table not found at {SILVER_PATH}")

    parquet_files = list(silver_path.rglob("*.parquet"))
    if not parquet_files:
        raise ValueError("Silver table contains no parquet files.")

    latest_mtime = max(f.stat().st_mtime for f in parquet_files)
    age_minutes  = (datetime.now().timestamp() - latest_mtime) / 60

    if age_minutes > 180:
        raise ValueError(
            f"Silver data is stale — {age_minutes:.0f} min old (threshold: 180 min)"
        )

    logger.info(
        f"✔ Silver table valid — {len(parquet_files)} files, "
        f"most recent: {age_minutes:.1f} min ago"
    )

    context["ti"].xcom_push(
        key="silver_stats",
        value={
            "file_count": len(parquet_files),
            "latest_age_minutes": round(age_minutes, 1),
        }
    )


def run_gold_compaction(**context):
    """
    Compact small Delta files in the Gold table using PySpark OPTIMIZE.
    This improves query performance for downstream analytics.
    In a real deployment this would use delta.optimize() via Spark.
    """
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder
        .appName("WeatherPipeline-GoldCompaction")
        .config(
            "spark.jars.packages",
            "io.delta:delta-core_2.12:2.4.0"
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .getOrCreate()
    )

    try:
        # OPTIMIZE compacts small files → faster reads
        spark.sql(f"OPTIMIZE delta.`{GOLD_PATH}` ZORDER BY (city, window_start)")
        logger.info(f"✔ Gold table compacted: {GOLD_PATH}")

        # Vacuum old files (retain 7 days)
        spark.sql(f"VACUUM delta.`{GOLD_PATH}` RETAIN 168 HOURS")
        logger.info("✔ Gold table vacuumed (7-day retention)")
    except Exception as e:
        # Non-fatal — log and continue if Gold table not yet populated
        logger.warning(f"Gold compaction skipped (table may not exist yet): {e}")
    finally:
        spark.stop()


def generate_daily_report(**context):
    """
    Read Gold Delta table and produce a JSON summary report
    with key statistics per city for the past 24 hours.
    Saved to /data/reports/YYYY-MM-DD.json
    """
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    execution_date = context["ds"]  # YYYY-MM-DD string from Airflow
    report_path    = Path(REPORTS_PATH)
    report_path.mkdir(parents=True, exist_ok=True)

    gold_path = Path(GOLD_PATH)
    if not gold_path.exists():
        logger.warning("Gold table not yet available — skipping report.")
        return

    spark = (
        SparkSession.builder
        .appName("WeatherPipeline-DailyReport")
        .config(
            "spark.jars.packages",
            "io.delta:delta-core_2.12:2.4.0"
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .getOrCreate()
    )

    try:
        df = spark.read.format("delta").load(GOLD_PATH)

        # Filter last 24 hours
        cutoff = datetime.now() - timedelta(hours=24)
        recent = df.filter(F.col("window_start") >= cutoff)

        if recent.count() == 0:
            logger.warning("No Gold data in last 24 hours for report.")
            return

        # Aggregate per city
        summary = (
            recent
            .groupBy("city", "country")
            .agg(
                F.round(F.avg("avg_temp_celsius"), 1).alias("daily_avg_temp"),
                F.round(F.min("min_temp_celsius"), 1).alias("daily_min_temp"),
                F.round(F.max("max_temp_celsius"), 1).alias("daily_max_temp"),
                F.round(F.avg("avg_humidity_pct"), 0).alias("daily_avg_humidity"),
                F.round(F.avg("avg_wind_speed_ms"), 1).alias("daily_avg_wind"),
                F.sum("event_count").alias("total_events"),
            )
            .orderBy("country", "city")
        )

        report = {
            "report_date":    execution_date,
            "generated_at":   datetime.now().isoformat(),
            "pipeline":       "weather-data-pipeline",
            "author":         "Jagathesan Natarajan",
            "cities_covered": summary.count(),
            "data":           summary.toPandas().to_dict(orient="records"),
        }

        report_file = report_path / f"{execution_date}.json"
        with open(report_file, "w") as f:
            json.dump(report, f, indent=2, default=str)

        logger.info(f"✔ Daily report saved: {report_file}")
        logger.info(f"  Cities covered: {report['cities_covered']}")

    finally:
        spark.stop()


def notify_success(**context):
    """Log pipeline completion with summary stats from XCom."""
    ti = context["ti"]
    bronze_stats = ti.xcom_pull(task_ids="validate_bronze", key="bronze_stats") or {}
    silver_stats = ti.xcom_pull(task_ids="validate_silver", key="silver_stats") or {}

    logger.info("=" * 50)
    logger.info("✔ Weather Pipeline Run Complete")
    logger.info(f"  Execution date : {context['ds']}")
    logger.info(f"  Bronze files   : {bronze_stats.get('file_count', 'N/A')}")
    logger.info(f"  Silver files   : {silver_stats.get('file_count', 'N/A')}")
    logger.info("=" * 50)


# ════════════════════════════════════════════════════════════════
# DAG DEFINITION
# ════════════════════════════════════════════════════════════════
with DAG(
    dag_id="weather_data_pipeline",
    description="Real-time weather data pipeline: Kafka → PySpark → Delta Lake Medallion",
    default_args=DEFAULT_ARGS,
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["weather", "kafka", "pyspark", "delta-lake", "medallion"],
) as dag:

    # ── Task 1: Kafka health check ────────────────────────────────
    health_check = PythonOperator(
        task_id="health_check_kafka",
        python_callable=check_kafka_health,
        doc_md="Verify Kafka broker is reachable before pipeline proceeds.",
    )

    # ── Task 2: Validate Bronze ───────────────────────────────────
    validate_bronze = PythonOperator(
        task_id="validate_bronze",
        python_callable=validate_bronze_data,
        doc_md="Check Bronze Delta table has fresh data (< 2 hours old).",
    )

    # ── Task 3: Validate Silver ───────────────────────────────────
    validate_silver = PythonOperator(
        task_id="validate_silver",
        python_callable=validate_silver_data,
        doc_md="Check Silver Delta table has fresh data (< 3 hours old).",
    )

    # ── Task 4: Gold compaction ───────────────────────────────────
    gold_compaction = PythonOperator(
        task_id="gold_compaction",
        python_callable=run_gold_compaction,
        doc_md="Run OPTIMIZE + VACUUM on Gold Delta table for query performance.",
    )

    # ── Task 5: Daily report ──────────────────────────────────────
    daily_report = PythonOperator(
        task_id="generate_daily_report",
        python_callable=generate_daily_report,
        doc_md="Generate JSON summary report of last 24h weather stats per city.",
    )

    # ── Task 6: Success notification ─────────────────────────────
    pipeline_success = PythonOperator(
        task_id="pipeline_success",
        python_callable=notify_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
        doc_md="Final task — logs pipeline completion summary.",
    )

    # ── DEPENDENCIES ─────────────────────────────────────────────
    #
    #  health_check
    #       │
    #   ┌───┴───┐
    #   ▼       ▼
    # bronze  silver
    #   │       │
    #   └───┬───┘
    #       ▼
    #   gold_compaction
    #       │
    #       ▼
    #   daily_report
    #       │
    #       ▼
    #   pipeline_success

    health_check >> [validate_bronze, validate_silver]
    [validate_bronze, validate_silver] >> gold_compaction
    gold_compaction >> daily_report
    daily_report >> pipeline_success
