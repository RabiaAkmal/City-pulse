"""
Reconciler: finds batches that got stuck and sends them again.
A batch is stuck if it has been 'queued' or 'processing' for too long,
for example because its message was lost. Resending is safe because the
worker's upsert is idempotent.
"""
import json
import logging
import os
import time
from pathlib import Path

import pika
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)

DB = os.environ["DATABASE_URL"]
MQ = os.environ["RABBITMQ_URL"]
STUCK_MINUTES = int(os.getenv("STUCK_MINUTES", "5"))
CHECK_SECONDS = int(os.getenv("RECONCILE_SECONDS", "60"))


def reconcile():
    conn = psycopg2.connect(DB)
    try:
        with conn, conn.cursor() as cur:
            cur.execute("""
                SELECT id, file_path, source FROM batches
                WHERE status IN ('queued', 'processing')
                  AND updated_at < NOW() - make_interval(mins => %s)
                ORDER BY created_at
            """, (STUCK_MINUTES,))
            stuck = cur.fetchall()

        if not stuck:
            return

        mq = pika.BlockingConnection(pika.URLParameters(MQ))
        channel = mq.channel()
        channel.confirm_delivery()

        for batch_id, folder, source in stuck:
            with conn, conn.cursor() as cur:
                if not (Path(folder or "") / "request.json").is_file():
                    cur.execute("""
                        UPDATE batches SET status = 'failed', updated_at = NOW(),
                            error_message = 'Raw files not found in staging'
                        WHERE id = %s
                    """, (batch_id,))
                    logging.warning("Batch %s has no raw files, marked failed", batch_id)
                    continue

                # Updating updated_at restarts the clock, so a waiting batch
                # is not sent again on every check.
                cur.execute("""
                    UPDATE batches SET status = 'queued', updated_at = NOW()
                    WHERE id = %s
                """, (batch_id,))
                channel.basic_publish(
                    "batches", "new",
                    json.dumps({"batch_id": batch_id, "file_path": folder,
                                "source": source}).encode(),
                    pika.BasicProperties(delivery_mode=2),
                )
                logging.info("Resent stuck batch %s (%s)", batch_id, source)
        mq.close()
    finally:
        conn.close()


if __name__ == "__main__":
    logging.info("Reconciler started: checks every %s s for batches stuck over %s min",
                 CHECK_SECONDS, STUCK_MINUTES)
    while True:
        try:
            reconcile()
        except Exception:
            logging.exception("Reconciler error, trying again soon")
        time.sleep(CHECK_SECONDS)
