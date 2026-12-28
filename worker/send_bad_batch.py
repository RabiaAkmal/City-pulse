"""Viva demo: send one corrupted batch and one unreadable message."""
import json
import os
import uuid
from pathlib import Path

import pika
import psycopg2

batch_id = str(uuid.uuid4())
folder = Path(os.environ["STAGING_DIR"]) / "raw" / f"bad_batch_{batch_id[:8]}"
folder.mkdir(parents=True)

# Corrupted batch: the record has no indicator, year or value.
(folder / "request.json").write_text(json.dumps({"source": "world_bank"}))
(folder / "page_001.json").write_text('[{"pages": 1}, [{"countryiso3code": "PAK"}]]')

conn = psycopg2.connect(os.environ["DATABASE_URL"])
with conn, conn.cursor() as cur:
    cur.execute("""
        INSERT INTO batches(id, source, file_path, content_hash, record_count)
        VALUES (%s, 'bad_batch_demo', %s, %s, 1)
    """, (batch_id, str(folder), batch_id))
conn.close()

mq = pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ_URL"]))
channel = mq.channel()
channel.basic_publish("batches", "new", json.dumps({
    "batch_id": batch_id, "file_path": str(folder), "source": "bad_batch_demo"
}).encode(), pika.BasicProperties(delivery_mode=2))
channel.basic_publish("batches", "new", b"{this is not json",
                      pika.BasicProperties(delivery_mode=2))
mq.close()

print(f"Corrupted batch sent: {batch_id}")
print("  -> tried 3 times, 15 seconds apart, then dead-lettered")
print("Unreadable message sent")
print("  -> goes straight to the dead-letter queue")
