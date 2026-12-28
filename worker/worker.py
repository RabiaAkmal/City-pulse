
import os
import json
import time
import uuid
import logging
from pathlib import Path

import pika
import psycopg2
from psycopg2.extras import execute_values
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from transform import (
    csv_rows, transform_indicators, transform_weather, world_bank_rows
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

DB = os.getenv(
    "DATABASE_URL",
    "postgresql://city_pulse:change_me@postgres:5432/city_pulse"
)

MQ = os.getenv(
    "RABBITMQ_URL",
    "amqp://guest:guest@rabbitmq:5672/"
)

MAX_RETRIES = 3
METRICS_PORT = 8001

# prometheus_client adds "_total" to the counter names.
BATCHES_PROCESSED = Counter(
    "batches_processed", "Batches completed by this worker"
)
BATCHES_FAILED = Counter(
    "batches_failed", "Failed batch attempts on this worker"
)
ROWS_WRITTEN = Counter(
    "rows_written", "Rows inserted or updated by this worker"
)
PROCESSING_SECONDS = Histogram(
    "batch_processing_seconds",
    "Time taken to process one batch",
    buckets=(0.1, 0.5, 1, 2.5, 5, 10, 20, 30, 45, 60, 90, 120, 180)
)
WORKER_BUSY = Gauge(
    "worker_busy", "1 while this worker is processing a batch, otherwise 0"
)


def connect_db():
    return psycopg2.connect(DB)


def declare(ch):
    ch.exchange_declare(
        "batches",
        "direct",
        durable=True
    )

    ch.queue_declare(
        "pipeline",
        durable=True,
        arguments={"x-queue-type": "quorum"}
    )

    ch.queue_bind(
        "pipeline",
        "batches",
        "new"
    )

    ch.exchange_declare(
        "retry-exchange",
        "direct",
        durable=True
    )

    ch.queue_declare(
        "retry-queue",
        durable=True,
        arguments={
            "x-message-ttl": 15000,
            "x-dead-letter-exchange": "batches",
            "x-dead-letter-routing-key": "new"
        }
    )

    ch.queue_bind(
        "retry-queue",
        "retry-exchange",
        "retry"
    )

    ch.exchange_declare(
        "dead-letter-exchange",
        "direct",
        durable=True
    )

    ch.queue_declare(
        "dead-letter-queue",
        durable=True
    )

    ch.queue_bind(
        "dead-letter-queue",
        "dead-letter-exchange",
        "dead"
    )


def mark_processing(batch_id):
    """
    Saved in its own transaction, so the status is visible while the batch
    runs and the attempt is still counted if the batch fails.
    """
    conn = connect_db()

    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batches
                SET status = 'processing',
                    attempts = attempts + 1,
                    updated_at = NOW()
                WHERE id = %s
                """,
                (batch_id,)
            )
    finally:
        conn.close()


def save_indicators(cur, rows, batch_id):
    # Lock by indicator so different indicators run in parallel.
    # GDP and population share one lock because GDP per capita needs both.
    # Sorted order prevents deadlocks.
    lock_keys = sorted({
        "gdp_pop"
        if r["indicator_code"] in ("NY.GDP.MKTP.CD", "SP.POP.TOTL")
        else r["indicator_code"]
        for r in rows
    })
    for lock_key in lock_keys:
        cur.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (lock_key,)
        )

    # Idempotent upsert, 1000 rows per statement.
    execute_values(
        cur,
        """
        INSERT INTO indicator_data(
            country_code, country_name, indicator_code,
            indicator_name, year, value, source_batch
        )
        VALUES %s
        ON CONFLICT(country_code, indicator_code, year)
        DO UPDATE SET
            country_name = EXCLUDED.country_name,
            indicator_name = EXCLUDED.indicator_name,
            value = EXCLUDED.value,
            source_batch = EXCLUDED.source_batch,
            updated_at = NOW()
        """,
        [
            (
                r["country_code"], r["country_name"], r["indicator_code"],
                r["indicator_name"], r["year"], r["value"], batch_id
            )
            for r in rows
        ],
        page_size=1000
    )

    # Derived field 1: year-on-year change. A changed year also affects
    # the year after it, so both are checked. Unchanged rows are left alone.
    cur.execute(
        """
        UPDATE indicator_data AS d
        SET yoy_change = c.change
        FROM (
            SELECT this.id, this.value - prev.value AS change
            FROM indicator_data AS this
            LEFT JOIN indicator_data AS prev
              ON prev.country_code = this.country_code
             AND prev.indicator_code = this.indicator_code
             AND prev.year = this.year - 1
            WHERE this.source_batch = %s OR prev.source_batch = %s
        ) AS c
        WHERE d.id = c.id
          AND d.yoy_change IS DISTINCT FROM c.change
        """,
        (batch_id, batch_id)
    )

    # Derived field 2: GDP per capita = GDP / population.
    if "gdp_pop" in lock_keys:
        cur.execute(
            """
            UPDATE indicator_data AS g
            SET gdp_per_capita = g.value / NULLIF(p.value, 0)
            FROM indicator_data AS p
            WHERE g.indicator_code = 'NY.GDP.MKTP.CD'
              AND p.indicator_code = 'SP.POP.TOTL'
              AND p.country_code = g.country_code
              AND p.year = g.year
              AND g.gdp_per_capita IS DISTINCT FROM g.value / NULLIF(p.value, 0)
            """
        )


def save_weather(cur, rows, batch_id):
    # Idempotent upsert: one row per city and observation time.
    execute_values(
        cur,
        """
        INSERT INTO weather_data(
            country_code, city, latitude, longitude, temperature_c,
            relative_humidity, wind_speed_kmh, pm2_5, us_aqi,
            aqi_level, observed_at, source_batch
        )
        VALUES %s
        ON CONFLICT(country_code, city, observed_at)
        DO UPDATE SET
            temperature_c = EXCLUDED.temperature_c,
            relative_humidity = EXCLUDED.relative_humidity,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            pm2_5 = EXCLUDED.pm2_5,
            us_aqi = EXCLUDED.us_aqi,
            aqi_level = EXCLUDED.aqi_level,
            source_batch = EXCLUDED.source_batch
        """,
        [
            (
                r["country_code"], r["city"], r["latitude"], r["longitude"],
                r["temperature_c"], r["relative_humidity"],
                r["wind_speed_kmh"], r["pm2_5"], r["us_aqi"],
                r["aqi_level"], r["observed_at"], batch_id
            )
            for r in rows
        ]
    )


def process(payload):
    """Read the raw files, clean them, and save everything in one transaction."""
    batch_id = payload["batch_id"]
    folder = Path(payload["file_path"])
    request = json.loads(
        (folder / "request.json").read_text(encoding="utf-8")
    )
    source = request["source"]

    if source == "world_bank":
        rows = transform_indicators(world_bank_rows(folder))
        save = save_indicators
    elif source == "csv_upload":
        rows = transform_indicators(csv_rows(folder))
        save = save_indicators
    elif source == "open_meteo":
        rows = transform_weather(folder, request["cities"])
        save = save_weather
    else:
        raise ValueError(f"Unknown source: {source}")

    conn = connect_db()

    try:
        with conn, conn.cursor() as cur:

            save(cur, rows, batch_id)

            # Tell the API that new data is ready.
            # PostgreSQL delivers this only if the transaction commits.
            cur.execute(
                "SELECT pg_notify('data_updated', %s)",
                (
                    json.dumps({
                        "event": "data_updated",
                        "batch_id": batch_id,
                        "source": source
                    }),
                )
            )

            # Same transaction as the data, so they can never disagree.
            cur.execute(
                """
                UPDATE batches
                SET status = 'completed',
                    record_count = %s,
                    updated_at = NOW(),
                    error_message = NULL
                WHERE id = %s
                """,
                (len(rows), batch_id)
            )

    finally:
        conn.close()

    return len(rows)


def on_message(ch, method, properties, body):

    payload = None
    attempts = 0
    readable = False
    WORKER_BUSY.set(1)

    try:
        payload = json.loads(body)

        if not isinstance(payload, dict):
            raise ValueError("Message payload must be a JSON object")

        if not payload.get("batch_id") or not payload.get("file_path"):
            raise ValueError("Message is missing batch_id or file_path")

        # Raises ValueError if batch_id is not a real UUID.
        uuid.UUID(str(payload["batch_id"]))
        readable = True

        headers = properties.headers or {}

        attempts = int(
            headers.get("x-retry-count", 0)
        )

        mark_processing(payload["batch_id"])
        with PROCESSING_SECONDS.time():
            rows = process(payload)

        ch.basic_ack(method.delivery_tag)

        BATCHES_PROCESSED.inc()
        ROWS_WRITTEN.inc(rows)

        logging.info(
            "Completed batch %s",
            payload["batch_id"]
        )

    except Exception as exc:

        BATCHES_FAILED.inc()

        logging.exception(
            "Batch failed: %s",
            payload.get("batch_id") if isinstance(payload, dict) else "unknown"
        )

        try:
            # An unreadable message will never succeed, so retrying is
            # pointless. Send it straight to the dead-letter queue.
            if not readable:
                ch.basic_publish(
                    exchange="dead-letter-exchange",
                    routing_key="dead",
                    body=body,
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        headers={"x-last-error": str(exc)[:500]}
                    ),
                    mandatory=True
                )
                ch.basic_ack(method.delivery_tag)
                logging.error("Unreadable message moved to dead-letter queue")
                return

            if attempts < MAX_RETRIES - 1:

                ch.basic_publish(
                    exchange="retry-exchange",
                    routing_key="retry",
                    body=body,
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json",
                        headers={
                            "x-retry-count": attempts + 1,
                            "x-last-error": str(exc)[:500]
                        }
                    ),
                    mandatory=True
                )

                ch.basic_ack(method.delivery_tag)

                logging.warning(
                    "Batch %s sent for retry %s",
                    payload["batch_id"],
                    attempts + 1
                )

            else:

                # Publish to the dead-letter queue first.
                ch.basic_publish(
                    exchange="dead-letter-exchange",
                    routing_key="dead",
                    body=body,
                    properties=pika.BasicProperties(
                        delivery_mode=2,
                        content_type="application/json"
                    ),
                    mandatory=True
                )

                # Record the failure in PostgreSQL.
                conn = connect_db()

                try:
                    with conn, conn.cursor() as cur:

                        cur.execute(
                            """
                            UPDATE batches
                            SET status = 'dead_letter',
                                error_message = %s,
                                updated_at = NOW()
                            WHERE id = %s
                            """,
                            (
                                str(exc)[:1000],
                                payload["batch_id"]
                            )
                        )

                        cur.execute(
                            """
                            INSERT INTO dead_letters(
                                batch_id,
                                payload,
                                error_message,
                                attempts
                            )
                            VALUES(%s,%s,%s,%s)
                            ON CONFLICT(batch_id) DO NOTHING
                            """,
                            (
                                payload["batch_id"],
                                json.dumps(payload),
                                str(exc)[:1000],
                                attempts + 1
                            )
                        )

                        # Update the dashboard's dead-letter counter live.
                        cur.execute(
                            "SELECT pg_notify('data_updated', %s)",
                            (
                                json.dumps({
                                    "event": "batch_failed",
                                    "batch_id": payload["batch_id"]
                                }),
                            )
                        )

                finally:
                    conn.close()

                ch.basic_ack(method.delivery_tag)

                logging.error(
                    "Batch %s moved to dead-letter queue",
                    payload["batch_id"]
                )

        except Exception:

            logging.exception(
                "Could not safely handle failure for batch %s; requeuing",
                payload.get("batch_id") if isinstance(payload, dict) else "unknown"
            )

            # Wait before requeuing, so an outage does not cause a fast loop.
            time.sleep(5)

            ch.basic_nack(
                method.delivery_tag,
                requeue=True
            )

    finally:
        WORKER_BUSY.set(0)


def main():

    # Serves http://<worker>:8001/metrics in a background thread.
    start_http_server(METRICS_PORT)

    while True:

        try:
            connection = pika.BlockingConnection(
                pika.URLParameters(MQ)
            )

            channel = connection.channel()

            declare(channel)

            # Enable publisher confirmations.
            channel.confirm_delivery()

            channel.basic_qos(
                prefetch_count=1
            )

            channel.basic_consume(
                "pipeline",
                on_message
            )

            logging.info("Worker listening...")

            channel.start_consuming()

        except Exception:

            logging.exception(
                "Worker connection lost; reconnecting in 5 seconds"
            )

            time.sleep(5)


if __name__ == "__main__":
    main()
