"""Viva demo: pretend a batch's message was lost, then watch it get rescued."""
import os
import time

import psycopg2

conn = psycopg2.connect(os.environ["DATABASE_URL"])
conn.autocommit = True
cur = conn.cursor()

cur.execute("""
    UPDATE batches
    SET status = 'queued', updated_at = NOW() - INTERVAL '10 minutes'
    WHERE id = (SELECT id FROM batches
                WHERE source = 'open_meteo' AND status = 'completed'
                ORDER BY created_at DESC LIMIT 1)
    RETURNING id
""")
row = cur.fetchone()
if not row:
    raise SystemExit("No completed weather batch found yet.")

print(f"Batch {row[0]} is now stuck: 'queued', but with no message.", flush=True)
started = time.time()
while time.time() - started < 180:
    cur.execute("SELECT status FROM batches WHERE id = %s", (row[0],))
    if cur.fetchone()[0] == "completed":
        raise SystemExit(f"Rescued and completed after {time.time() - started:.0f} seconds")
    time.sleep(1)
print("Not rescued after 3 minutes. Check: docker compose logs reconciler")
