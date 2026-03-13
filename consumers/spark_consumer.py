"""
PySpark Structured Streaming Consumer — Medallion Architecture
────────────────────────────────────────────────────────────────
Consumes weather events from Kafka and writes them to a local
Delta Lake Medallion structure:

  Bronze  → raw JSON, schema-validated, append-only
  Silver  → cleaned, deduplicated, enriched
  Gold    → aggregated hourly stats per city, analysis-ready

Author: Jagathesan Natarajan
"""

import os
import logging
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, LongType, IntegerType, TimestampType
)

# ── LOGGING ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("spark-consumer")

# ── CONFIG ───────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC", "weather-raw")
BRONZE_PATH             = "/data/bronze/weather"
SILVER_PATH             = "/data/silver/weather"
GOLD_PATH               = "/data/gold/weather_hourly"
CHECKPOINT_BRONZE       = "/data/checkpoints/bronze"
CHECKPOINT_SILVER       = "/data/checkpoints/silver"
CHECKPOINT_GOLD         = "/data/checkpoints/gold"

# ── SCHEMA ───────────────────────────────────────────────────────
WEATHER_SCHEMA = StructType([
    StructField("event_id",        StringType(),  True),
    StructField("ingested_at",     StringType(),  True),
    StructField("city",            StringType(),  True),
    StructField("country",         StringType(),  True),
    StructField("latitude",        DoubleType(),  True),
    StructField("longitude",       DoubleType(),  True),
    StructField("weather_main",    StringType(),  True),
    StructField("weather_desc",    StringType(),  True),
    StructField("weather_icon",    StringType(),  True),
    StructField("temp_celsius",    DoubleType(),  True),
    StructField("temp_feels_like", DoubleType(),  True),
    StructField("temp_min",        DoubleType(),  True),
    StructField("temp_max",        DoubleType(),  True),
    StructField("pressure_hpa",    IntegerType(), True),
    StructField("humidity_pct",    IntegerType(), True),
    StructField("visibility_m",    IntegerType(), True),
    StructField("clouds_pct",      IntegerType(), True),
    StructField("wind_speed_ms",   DoubleType(),  True),
    StructField("wind_deg",        IntegerType(), True),
    StructField("wind_gust_ms",    DoubleType(),  True),
    StructField("sunrise_utc",     LongType(),    True),
    StructField("sunset_utc",      LongType(),    True),
    StructField("data_timestamp",  LongType(),    True),
    StructField("source",          StringType(),  True),
    StructField("api_version",     StringType(),  True),
])


def create_spark_session() -> SparkSession:
    """Create Spark session with Kafka and Delta Lake packages."""
    return (
        SparkSession.builder
        .appName("WeatherPipeline-StreamingConsumer")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,"
            "io.delta:delta-core_2.12:2.4.0"
        )
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")  # low for local dev
        .getOrCreate()
    )


# ════════════════════════════════════════════════════════════════
# BRONZE LAYER — Raw ingest from Kafka, schema-validated
# ════════════════════════════════════════════════════════════════
def write_bronze(spark: SparkSession):
    """
    Read raw JSON from Kafka → parse schema → write to Bronze Delta table.
    Append-only. No transformations — preserves source fidelity.
    """
    logger.info("Starting Bronze layer stream...")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON payload
    parsed = (
        raw_stream
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(
                F.col("value").cast("string"),
                WEATHER_SCHEMA
            ).alias("data")
        )
        .select(
            "kafka_key",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "data.*"
        )
        # Add processing metadata
        .withColumn("bronze_processed_at", F.current_timestamp())
        .withColumn("pipeline_version", F.lit("1.0.0"))
    )

    return (
        parsed.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_BRONZE)
        .option("path", BRONZE_PATH)
        .partitionBy("country")          # partition by country for efficient reads
        .trigger(processingTime="30 seconds")
        .start()
    )


# ════════════════════════════════════════════════════════════════
# SILVER LAYER — Cleaned, deduplicated, enriched
# ════════════════════════════════════════════════════════════════
def write_silver(spark: SparkSession):
    """
    Read from Bronze Delta → clean → deduplicate → enrich → write Silver.
    Applied transformations:
      - Drop rows with null city or temp
      - Deduplicate on event_id within watermark window
      - Parse ingested_at to proper timestamp
      - Add derived columns (heat index, wind category, daytime flag)
    """
    logger.info("Starting Silver layer stream...")

    bronze_stream = (
        spark.readStream
        .format("delta")
        .option("path", BRONZE_PATH)
        .load()
    )

    cleaned = (
        bronze_stream
        # ── Drop critical nulls ──────────────────────────────────
        .filter(F.col("city").isNotNull())
        .filter(F.col("temp_celsius").isNotNull())
        .filter(F.col("country").isNotNull())

        # ── Parse timestamps ─────────────────────────────────────
        .withColumn(
            "ingested_at_ts",
            F.to_timestamp(F.col("ingested_at"))
        )
        .withColumn(
            "event_datetime",
            F.from_unixtime(F.col("data_timestamp")).cast(TimestampType())
        )

        # ── Derived columns ──────────────────────────────────────

        # Beaufort wind scale category
        .withColumn(
            "wind_category",
            F.when(F.col("wind_speed_ms") < 0.5,  F.lit("Calm"))
             .when(F.col("wind_speed_ms") < 1.6,  F.lit("Light Air"))
             .when(F.col("wind_speed_ms") < 3.4,  F.lit("Light Breeze"))
             .when(F.col("wind_speed_ms") < 5.5,  F.lit("Gentle Breeze"))
             .when(F.col("wind_speed_ms") < 8.0,  F.lit("Moderate Breeze"))
             .when(F.col("wind_speed_ms") < 10.8, F.lit("Fresh Breeze"))
             .when(F.col("wind_speed_ms") < 13.9, F.lit("Strong Breeze"))
             .otherwise(F.lit("Near Gale or stronger"))
        )

        # Simple comfort index
        .withColumn(
            "comfort_index",
            F.when(
                (F.col("temp_celsius").between(18, 24)) &
                (F.col("humidity_pct").between(40, 60)),
                F.lit("Comfortable")
            ).when(
                F.col("temp_celsius") < 0,
                F.lit("Freezing")
            ).when(
                F.col("temp_celsius") > 30,
                F.lit("Hot")
            ).otherwise(F.lit("Moderate"))
        )

        # Daytime flag
        .withColumn(
            "is_daytime",
            F.col("data_timestamp").between(
                F.col("sunrise_utc"),
                F.col("sunset_utc")
            )
        )

        # Temperature in Fahrenheit
        .withColumn(
            "temp_fahrenheit",
            F.round(F.col("temp_celsius") * 9 / 5 + 32, 1)
        )

        # Silver processing metadata
        .withColumn("silver_processed_at", F.current_timestamp())

        # ── Drop raw kafka metadata no longer needed ─────────────
        .drop("kafka_key", "kafka_partition", "kafka_offset", "pipeline_version")
    )

    # Watermark + deduplication on event_id
    deduplicated = (
        cleaned
        .withWatermark("ingested_at_ts", "1 hour")
        .dropDuplicates(["event_id", "city"])
    )

    return (
        deduplicated.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_SILVER)
        .option("path", SILVER_PATH)
        .partitionBy("country", "weather_main")
        .trigger(processingTime="60 seconds")
        .start()
    )


# ════════════════════════════════════════════════════════════════
# GOLD LAYER — Hourly aggregations per city, analysis-ready
# ════════════════════════════════════════════════════════════════
def write_gold(spark: SparkSession):
    """
    Read from Silver → aggregate hourly stats per city → write Gold.
    Output is optimised for dashboards and analytical queries.
    """
    logger.info("Starting Gold layer stream...")

    silver_stream = (
        spark.readStream
        .format("delta")
        .option("path", SILVER_PATH)
        .load()
    )

    gold = (
        silver_stream
        .withWatermark("ingested_at_ts", "2 hours")
        .groupBy(
            F.window(F.col("ingested_at_ts"), "1 hour").alias("hour_window"),
            F.col("city"),
            F.col("country"),
        )
        .agg(
            F.avg("temp_celsius").alias("avg_temp_celsius"),
            F.min("temp_celsius").alias("min_temp_celsius"),
            F.max("temp_celsius").alias("max_temp_celsius"),
            F.avg("humidity_pct").alias("avg_humidity_pct"),
            F.avg("wind_speed_ms").alias("avg_wind_speed_ms"),
            F.max("wind_speed_ms").alias("max_wind_speed_ms"),
            F.avg("pressure_hpa").alias("avg_pressure_hpa"),
            F.avg("clouds_pct").alias("avg_cloud_cover_pct"),
            F.count("event_id").alias("event_count"),
            F.collect_set("weather_main").alias("weather_conditions_observed"),
            F.first("wind_category").alias("predominant_wind_category"),
            F.first("comfort_index").alias("predominant_comfort_index"),
        )
        .withColumn("window_start", F.col("hour_window.start"))
        .withColumn("window_end",   F.col("hour_window.end"))
        .withColumn("gold_processed_at", F.current_timestamp())
        .drop("hour_window")
    )

    return (
        gold.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_GOLD)
        .option("path", GOLD_PATH)
        .partitionBy("country")
        .trigger(processingTime="5 minutes")
        .start()
    )


# ════════════════════════════════════════════════════════════════
# MAIN
# ════════════════════════════════════════════════════════════════
def main():
    logger.info("=" * 60)
    logger.info("Weather Pipeline — PySpark Streaming Consumer")
    logger.info("Medallion Architecture: Bronze → Silver → Gold")
    logger.info("=" * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Start all three layers
    bronze_query = write_bronze(spark)
    silver_query = write_silver(spark)
    gold_query   = write_gold(spark)

    logger.info("All streaming queries started. Awaiting termination...")
    logger.info(f"  Bronze checkpoint: {CHECKPOINT_BRONZE}")
    logger.info(f"  Silver checkpoint: {CHECKPOINT_SILVER}")
    logger.info(f"  Gold   checkpoint: {CHECKPOINT_GOLD}")

    # Keep alive — wait for any query to terminate
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
