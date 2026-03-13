"""
Weather Data Kafka Producer
────────────────────────────────────────────────────────────────
Fetches live weather data from OpenWeatherMap API for a set of
cities and publishes JSON events to a Kafka topic.

Topic:    weather-raw
Key:      city name (used for Kafka partition routing)
Value:    JSON weather event

Author: Jagathesan Natarajan
"""

import os
import json
import time
import logging
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

# ── LOGGING ──────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("weather-producer")

# ── CONFIG ───────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC", "weather-raw")
API_KEY                 = os.getenv("OPENWEATHER_API_KEY", "")
POLL_INTERVAL           = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))

# Cities to monitor — covers the EU countries you're targeting
CITIES = [
    {"city": "Berlin",    "country": "DE"},
    {"city": "Amsterdam", "country": "NL"},
    {"city": "Stockholm", "country": "SE"},
    {"city": "Helsinki",  "country": "FI"},
    {"city": "Paris",     "country": "FR"},
    {"city": "Brussels",  "country": "BE"},
    {"city": "London",    "country": "GB"},
    {"city": "Rome",      "country": "IT"},
]

BASE_URL = "https://api.openweathermap.org/data/2.5/weather"


def create_producer() -> KafkaProducer:
    """Create and return a configured Kafka producer."""
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",                  # wait for all replicas
        retries=3,
        retry_backoff_ms=500,
    )


def fetch_weather(city: str, country_code: str) -> dict | None:
    """
    Fetch current weather for a city from OpenWeatherMap API.
    Returns a normalised event dict, or None on failure.
    """
    try:
        response = requests.get(
            BASE_URL,
            params={
                "q": f"{city},{country_code}",
                "appid": API_KEY,
                "units": "metric",
            },
            timeout=10,
        )
        response.raise_for_status()
        data = response.json()

        # ── Normalise into a clean event schema ──────────────────
        event = {
            # Identifiers
            "event_id":        f"{city.lower()}_{int(time.time())}",
            "ingested_at":     datetime.now(timezone.utc).isoformat(),
            "city":            data.get("name"),
            "country":         data.get("sys", {}).get("country"),
            "latitude":        data.get("coord", {}).get("lat"),
            "longitude":       data.get("coord", {}).get("lon"),

            # Weather conditions
            "weather_main":    data.get("weather", [{}])[0].get("main"),
            "weather_desc":    data.get("weather", [{}])[0].get("description"),
            "weather_icon":    data.get("weather", [{}])[0].get("icon"),

            # Temperature metrics
            "temp_celsius":    data.get("main", {}).get("temp"),
            "temp_feels_like": data.get("main", {}).get("feels_like"),
            "temp_min":        data.get("main", {}).get("temp_min"),
            "temp_max":        data.get("main", {}).get("temp_max"),

            # Atmosphere
            "pressure_hpa":   data.get("main", {}).get("pressure"),
            "humidity_pct":   data.get("main", {}).get("humidity"),
            "visibility_m":   data.get("visibility"),
            "clouds_pct":     data.get("clouds", {}).get("all"),

            # Wind
            "wind_speed_ms":  data.get("wind", {}).get("speed"),
            "wind_deg":       data.get("wind", {}).get("deg"),
            "wind_gust_ms":   data.get("wind", {}).get("gust"),

            # Timestamps
            "sunrise_utc":    data.get("sys", {}).get("sunrise"),
            "sunset_utc":     data.get("sys", {}).get("sunset"),
            "data_timestamp": data.get("dt"),

            # Source metadata
            "source": "openweathermap",
            "api_version": "2.5",
        }
        return event

    except requests.exceptions.HTTPError as e:
        logger.error(f"HTTP error fetching {city}: {e}")
    except requests.exceptions.ConnectionError:
        logger.error(f"Connection error fetching {city} — API unreachable")
    except requests.exceptions.Timeout:
        logger.error(f"Timeout fetching {city}")
    except Exception as e:
        logger.error(f"Unexpected error fetching {city}: {e}")

    return None


def on_send_success(record_metadata):
    logger.info(
        f"✔ Sent → topic={record_metadata.topic} "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(exc):
    logger.error(f"✘ Failed to send message: {exc}")


def run():
    """Main producer loop — fetches and publishes on every interval."""
    if not API_KEY:
        logger.warning(
            "OPENWEATHER_API_KEY not set. "
            "Set it in your .env file. Using mock data for testing."
        )

    logger.info(f"Starting weather producer → topic: {KAFKA_TOPIC}")
    logger.info(f"Poll interval: {POLL_INTERVAL}s | Cities: {len(CITIES)}")

    producer = create_producer()

    try:
        while True:
            batch_start = time.time()
            success_count = 0
            fail_count = 0

            for location in CITIES:
                city    = location["city"]
                country = location["country"]

                if API_KEY:
                    event = fetch_weather(city, country)
                else:
                    # ── Mock event for testing without API key ───
                    event = _mock_event(city, country)

                if event:
                    producer.send(
                        KAFKA_TOPIC,
                        key=city.lower(),
                        value=event,
                    ).add_callback(on_send_success).add_errback(on_send_error)
                    success_count += 1
                else:
                    fail_count += 1

            producer.flush()
            elapsed = time.time() - batch_start
            logger.info(
                f"Batch complete — {success_count} sent, "
                f"{fail_count} failed in {elapsed:.2f}s"
            )

            time.sleep(max(0, POLL_INTERVAL - elapsed))

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        producer.close()
        logger.info("Kafka producer closed.")


def _mock_event(city: str, country: str) -> dict:
    """Generate a realistic mock event when no API key is available."""
    import random
    return {
        "event_id":        f"{city.lower()}_{int(time.time())}",
        "ingested_at":     datetime.now(timezone.utc).isoformat(),
        "city":            city,
        "country":         country,
        "latitude":        round(random.uniform(48.0, 60.0), 4),
        "longitude":       round(random.uniform(2.0, 25.0), 4),
        "weather_main":    random.choice(["Clear", "Clouds", "Rain", "Snow"]),
        "weather_desc":    "mock data — no API key",
        "weather_icon":    "01d",
        "temp_celsius":    round(random.uniform(-5.0, 30.0), 1),
        "temp_feels_like": round(random.uniform(-8.0, 28.0), 1),
        "temp_min":        round(random.uniform(-7.0, 25.0), 1),
        "temp_max":        round(random.uniform(-3.0, 33.0), 1),
        "pressure_hpa":    random.randint(990, 1030),
        "humidity_pct":    random.randint(30, 95),
        "visibility_m":    random.randint(3000, 10000),
        "clouds_pct":      random.randint(0, 100),
        "wind_speed_ms":   round(random.uniform(0.5, 15.0), 1),
        "wind_deg":        random.randint(0, 360),
        "wind_gust_ms":    round(random.uniform(1.0, 20.0), 1),
        "sunrise_utc":     1700000000,
        "sunset_utc":      1700040000,
        "data_timestamp":  int(time.time()),
        "source":          "mock",
        "api_version":     "mock",
    }


if __name__ == "__main__":
    run()
