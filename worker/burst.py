"""
Viva demo: resend the newest World Bank batch of each indicator and time it.
Usage: python burst.py [rounds]     (each round is 8 batches, default 5)
"""
import json
import os
import select
import sys
import time
from pathlib import Path

import pika
import psycopg2

rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 5

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()

# Newest batch first, so we keep only the latest one for each indicator.
cur.execute("""
    SELECT id, file_path FROM batches
    WHERE source = 'world_bank' AND status = 'completed'
    ORDER BY created_at DESC
""")
latest = {}
for batch_id, file_path in cur.fetchall():
    request = Path(file_path) / "request.json"
    if request.exists():
        latest.setdefault(json.loads(request.read_text())["indicator"],
                          (str(batch_id), file_path))
if not latest:
    raise SystemExit("No completed World Bank batches yet. Wait for the ingestor.")

cur.execute("SELECT COUNT(*) FROM indicator_data")
rows_before = cur.fetchone()[0]
cur.execute("LISTEN data_updated")  # workers announce every finished batch

mq = pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ_URL"]))
channel = mq.channel()
for _ in range(rounds):
    for batch_id, file_path in latest.values():
        message = {"batch_id": batch_id, "file_path": file_path, "source": "world_bank"}
        channel.basic_publish("batches", "new", json.dumps(message).encode(),
                              pika.BasicProperties(delivery_mode=2))
mq.close()

total = rounds * len(latest)
print(f"Sent {total} batches. Waiting...", flush=True)

ids = {batch_id for batch_id, _ in latest.values()}
started, finished = time.time(), 0
while finished < total:
    if time.time() - started > 900:
        raise SystemExit("Not finished after 15 minutes. Check the worker logs.")
    select.select([conn], [], [], 5)
    conn.poll()
    while conn.notifies:
        event = json.loads(conn.notifies.pop(0).payload)
        if event["event"] == "data_updated" and event["batch_id"] in ids:
            finished += 1

seconds = time.time() - started
cur.execute("SELECT COUNT(*) FROM indicator_data")
print(f"Finished in {seconds:.1f} seconds ({total / seconds * 60:.0f} batches per minute)")
print(f"Rows before: {rows_before}, rows after: {cur.fetchone()[0]}")
