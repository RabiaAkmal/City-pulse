"""
Collects data on a schedule and saves every response exactly as received.
It never cleans data: that is the worker's job (worker/transform.py).

Each batch is one folder:
    staging/raw/<date>/<source>_<time>_<id>/
        request.json     what we asked for
        page_001.json    raw response bytes, untouched
"""
import hashlib
import json
import logging
import os
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pika
import psycopg2
import requests
from apscheduler.schedulers.blocking import BlockingScheduler
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

DB = os.getenv("DATABASE_URL", "postgresql://city_pulse:change_me@postgres:5432/city_pulse")
MQ = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
STAGING = Path(os.getenv("STAGING_DIR", "/app/staging"))
RAW = STAGING / "raw"
INBOX = STAGING / "inbox"
DONE = INBOX / "done"

START_YEAR = 2000
INDICATORS = [
    "NY.GDP.MKTP.CD",        # GDP (current US$)
    "NY.GDP.MKTP.KD.ZG",     # GDP growth
    "SP.POP.TOTL",           # Population
    "SP.DYN.LE00.IN",        # Life expectancy
    "EN.GHG.CO2.PC.CE.AR5",  # CO2 per capita
    "IT.NET.USER.ZS",        # Internet users %
    "SL.UEM.TOTL.ZS",        # Unemployment
    "FP.CPI.TOTL.ZG",        # Inflation
]

# Capital cities of 20 economies.
CITIES = [
    {"country_code": "PAK", "city": "Islamabad", "latitude": 33.6844, "longitude": 73.0479},
    {"country_code": "USA", "city": "Washington", "latitude": 38.9072, "longitude": -77.0369},
    {"country_code": "GBR", "city": "London", "latitude": 51.5072, "longitude": -0.1276},
    {"country_code": "CHN", "city": "Beijing", "latitude": 39.9042, "longitude": 116.4074},
    {"country_code": "IND", "city": "New Delhi", "latitude": 28.6139, "longitude": 77.209},
    {"country_code": "BRA", "city": "Brasilia", "latitude": -15.7939, "longitude": -47.8828},
    {"country_code": "ZAF", "city": "Pretoria", "latitude": -25.7479, "longitude": 28.2293},
    {"country_code": "AUS", "city": "Canberra", "latitude": -35.2809, "longitude": 149.13},
    {"country_code": "CAN", "city": "Ottawa", "latitude": 45.4215, "longitude": -75.6972},
    {"country_code": "FRA", "city": "Paris", "latitude": 48.8566, "longitude": 2.3522},
    {"country_code": "DEU", "city": "Berlin", "latitude": 52.52, "longitude": 13.405},
    {"country_code": "ITA", "city": "Rome", "latitude": 41.9028, "longitude": 12.4964},
    {"country_code": "ESP", "city": "Madrid", "latitude": 40.4168, "longitude": -3.7038},
    {"country_code": "RUS", "city": "Moscow", "latitude": 55.7558, "longitude": 37.6173},
    {"country_code": "JPN", "city": "Tokyo", "latitude": 35.6762, "longitude": 139.6503},
    {"country_code": "KOR", "city": "Seoul", "latitude": 37.5665, "longitude": 126.978},
    {"country_code": "IDN", "city": "Jakarta", "latitude": -6.2088, "longitude": 106.8456},
    {"country_code": "EGY", "city": "Cairo", "latitude": 30.0444, "longitude": 31.2357},
    {"country_code": "SAU", "city": "Riyadh", "latitude": 24.7136, "longitude": 46.6753},
    {"country_code": "BGD", "city": "Dhaka", "latitude": 23.8103, "longitude": 90.4125},
]

# Retry temporary API failures with exponential backoff.
session = requests.Session()
session.mount("https://", HTTPAdapter(max_retries=Retry(
    total=4,
    backoff_factor=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET"],
)))


def fetch(url, params):
    response = session.get(url, params=params, timeout=(10, 60))
    response.raise_for_status()
    return response.content  # raw bytes, exactly as received


def queue_publish(payload):
    for attempt in range(10):
        try:
            connection = pika.BlockingConnection(pika.URLParameters(MQ))
            channel = connection.channel()
            channel.exchange_declare("batches", "direct", durable=True)
            channel.queue_declare("pipeline", durable=True, arguments={"x-queue-type": "quorum"})
            channel.queue_bind("pipeline", "batches", "new")
            channel.confirm_delivery()  # RabbitMQ must confirm it has the message
            channel.basic_publish(
                "batches", "new", json.dumps(payload).encode(),
                properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
            )
            connection.close()
            return
        except Exception:
            if attempt == 9:
                raise
            time.sleep(min(2 ** attempt, 30))


def save_batch(source, request, files):
    """Stage the raw files, record the batch, then publish one message."""
    # The hash covers the raw bytes, so unchanged data is skipped.
    digest = hashlib.sha256()
    for content in files.values():
        digest.update(content)

    batch_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    folder = RAW / f"{now:%Y-%m-%d}" / f"{source}_{now:%H%M%S}_{batch_id[:8]}"
    folder.mkdir(parents=True)

    for name, content in files.items():
        (folder / name).write_bytes(content)
    (folder / "request.json").write_text(
        json.dumps({"source": source, "fetched_at": now.isoformat(), **request}, indent=2),
        encoding="utf-8",
    )

    conn = psycopg2.connect(DB)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""
                INSERT INTO batches(id, source, file_path, content_hash, status)
                VALUES (%s, %s, %s, %s, 'queued')
                ON CONFLICT(source, content_hash) DO NOTHING
                RETURNING id
            """, (batch_id, source, str(folder), digest.hexdigest()))
            inserted = cur.fetchone()
    finally:
        conn.close()

    if not inserted:
        shutil.rmtree(folder)
        logging.info("%s unchanged since last time, skipped", source)
        return

    # If this fails, the batch stays 'queued' and the reconciler resends it.
    queue_publish({"batch_id": batch_id, "file_path": str(folder), "source": source})
    logging.info("Published %s batch %s", source, batch_id)


def collect_world_bank():
    """One batch per indicator, one raw file per page."""
    for code in INDICATORS:
        try:
            files = {}
            page = pages = 1
            while page <= pages:
                content = fetch(
                    f"https://api.worldbank.org/v2/country/all/indicator/{code}",
                    {"format": "json", "per_page": 1000, "page": page,
                     "date": f"{START_YEAR}:{datetime.now().year}"},
                )
                files[f"page_{page:03d}.json"] = content
                # Look only at the page count; the data itself is not touched.
                pages = int(json.loads(content)[0]["pages"])
                page += 1
            save_batch("world_bank", {"indicator": code}, files)
        except Exception:
            logging.exception("World Bank collection failed for %s", code)


def collect_weather():
    """Two APIs, one batch: weather and air quality for all cities."""
    try:
        where = {
            "latitude": ",".join(str(c["latitude"]) for c in CITIES),
            "longitude": ",".join(str(c["longitude"]) for c in CITIES),
            "timezone": "GMT",
        }
        weather = fetch("https://api.open-meteo.com/v1/forecast", {
            **where, "wind_speed_unit": "ms",
            "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
        })
        air = fetch("https://air-quality-api.open-meteo.com/v1/air-quality", {
            **where, "current": "pm2_5,us_aqi",
        })
        save_batch("open_meteo", {"cities": CITIES},
                   {"weather.json": weather, "air_quality.json": air})
    except Exception:
        logging.exception("Open-Meteo collection failed")


def collect_csv():
    """Every CSV dropped into staging/inbox becomes one batch."""
    for path in sorted(INBOX.glob("*.csv")):
        try:
            save_batch("csv_upload", {"original_name": path.name},
                       {"upload.csv": path.read_bytes()})
            path.rename(DONE / f"{datetime.now():%Y%m%d%H%M%S}_{path.name}")
        except Exception:
            logging.exception("CSV collection failed for %s", path.name)


if __name__ == "__main__":
    for folder in (RAW, DONE):
        folder.mkdir(parents=True, exist_ok=True)

    scheduler = BlockingScheduler()
    for job, setting, default in (
        (collect_weather, "WEATHER_INTERVAL_MINUTES", "5"),
        (collect_csv, "CSV_SCAN_INTERVAL_MINUTES", "1"),
        (collect_world_bank, "INGEST_INTERVAL_MINUTES", "1440"),
    ):
        minutes = int(os.getenv(setting, default))
        scheduler.add_job(job, "interval", minutes=minutes, max_instances=1,
                          coalesce=True, next_run_time=datetime.now())
        logging.info("%s runs every %s minutes", job.__name__, minutes)
    scheduler.start()
