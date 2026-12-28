"""Republish queued/processing batches whose files still exist (simple reconciler)."""
import os, json, time
from pathlib import Path
import psycopg2, pika

DB=os.getenv("DATABASE_URL","postgresql://city_pulse:change_me@postgres:5432/city_pulse")
MQ=os.getenv("RABBITMQ_URL","amqp://guest:guest@rabbitmq:5672/")
def main():
    conn=psycopg2.connect(DB)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT id,file_path,source FROM batches WHERE status IN ('queued','processing') AND created_at < NOW()-INTERVAL '5 minutes'")
        rows=cur.fetchall()
    conn.close()
    if not rows: print("No stale batches."); return
    c=pika.BlockingConnection(pika.URLParameters(MQ)); ch=c.channel()
    ch.exchange_declare("batches","direct",durable=True)
    for bid,path,source in rows:
        if path and Path(path).exists():
            ch.basic_publish("batches","new",json.dumps({"batch_id":str(bid),"file_path":path,"source":source}).encode(),
                properties=pika.BasicProperties(delivery_mode=2,content_type="application/json"))
            print("Requeued",bid)
    c.close()
if __name__=="__main__":
    while True:
        try: main()
        except Exception as e: print("Reconciler error:",e)
        time.sleep(60)
