
import os
import json
import asyncio
import logging
import select
import threading
import time
from pathlib import Path
from contextlib import asynccontextmanager

import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, Response
from prometheus_client import Counter, Gauge, generate_latest, CONTENT_TYPE_LATEST

DB = os.getenv(
    "DATABASE_URL",
    "postgresql://city_pulse:change_me@postgres:5432/city_pulse"
)

BASE_DIR = Path(__file__).resolve().parent
ECONOMIES_FILE = BASE_DIR / "economies.json"

connections = set()

REQUESTS = Counter("city_pulse_api_requests_total", "API requests")
ROWS = Gauge("city_pulse_indicator_rows", "Number of indicator rows")


def query(sql, args=None):
    conn = psycopg2.connect(DB)
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, args)
            return [dict(x) for x in cur.fetchall()]
    finally:
        conn.close()


with open(ECONOMIES_FILE, encoding="utf-8-sig") as f:
    ECONOMIES = json.load(f)

ECONOMY_CODES = {item["code"] for item in ECONOMIES}


async def broadcast(message):
    """Push one event to every connected browser."""
    for ws in list(connections):
        try:
            await ws.send_json(message)
        except Exception:
            connections.discard(ws)


def listen_for_updates(loop):
    """
    Runs in a background thread. Workers send a PostgreSQL NOTIFY after each
    batch; this waits for it and pushes the event to the browsers.
    """
    while True:
        conn = None
        try:
            conn = psycopg2.connect(DB)
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("LISTEN data_updated")

            logging.warning("Listening for data_updated events")
            # Browsers reload once, in case events were missed while disconnected.
            asyncio.run_coroutine_threadsafe(broadcast({"event": "resync"}), loop)

            while True:
                # Sleeps until PostgreSQL sends something (checks every 30 s).
                ready = select.select([conn], [], [], 30)[0]
                if not ready:
                    with conn.cursor() as cur:
                        cur.execute("SELECT 1")
                conn.poll()
                while conn.notifies:
                    event = json.loads(conn.notifies.pop(0).payload)
                    asyncio.run_coroutine_threadsafe(broadcast(event), loop)

        except Exception:
            logging.exception("Event listener lost; reconnecting in 3 seconds")
            time.sleep(3)
        finally:
            if conn is not None:
                conn.close()


@asynccontextmanager
async def lifespan(app):
    loop = asyncio.get_running_loop()
    threading.Thread(target=listen_for_updates, args=(loop,), daemon=True).start()
    yield


app = FastAPI(title="Global Development Monitor", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
def dashboard():
    REQUESTS.inc()
    return (BASE_DIR / "index.html").read_text(encoding="utf-8")


@app.get("/chart.js")
def chart_library():
    # Served from this container, so the charts work without internet.
    return FileResponse(BASE_DIR / "chart.js", media_type="text/javascript")


@app.get("/api/countries")
def countries():
    REQUESTS.inc()
    return ECONOMIES


@app.get("/api/summary")
def summary():
    REQUESTS.inc()

    totals = query("""
        SELECT
            COUNT(*) AS records,
            COUNT(DISTINCT country_code)
                FILTER (WHERE country_code = ANY(%s)) AS countries,
            COUNT(DISTINCT indicator_code) AS indicators
        FROM indicator_data
    """, (list(ECONOMY_CODES),))[0]

    batches = query("""
        SELECT status, COUNT(*) AS count
        FROM batches
        GROUP BY status
    """)

    latest = query("""
        SELECT indicator_code, indicator_name, MAX(year) AS latest_year
        FROM indicator_data
        GROUP BY indicator_code, indicator_name
        ORDER BY indicator_name
    """)

    weather = query("""
        SELECT DISTINCT ON (w.country_code, w.city)
            w.country_code,
            w.city,
            w.temperature_c,
            w.pm2_5,
            w.us_aqi,
            w.observed_at,
            b.created_at AS collected_at
        FROM weather_data w
        LEFT JOIN batches b ON w.source_batch = b.id
        ORDER BY w.country_code, w.city, w.observed_at DESC, w.id DESC
    """)

    dead = query("SELECT COUNT(*) AS count FROM dead_letters")[0]["count"]
    ROWS.set(totals["records"])

    return {
        "totals": totals,
        "batches": batches,
        "latest": latest,
        "weather": weather,
        "dead_letters": dead
    }


@app.get("/api/indicators")
def indicators(country: str = "PAK", indicator: str = "NY.GDP.MKTP.CD"):
    REQUESTS.inc()
    country = country.upper()

    if country not in ECONOMY_CODES:
        return []

    return query("""
        SELECT
            country_code,
            country_name,
            indicator_code,
            indicator_name,
            year,
            value,
            gdp_per_capita,
            yoy_change
        FROM indicator_data
        WHERE country_code = %s AND indicator_code = %s
        ORDER BY year
    """, (country, indicator))


@app.get("/api/air-quality")
def air_quality():
    REQUESTS.inc()

    rows = query("""
        SELECT DISTINCT ON (w.country_code, w.city)
            w.country_code,
            w.city,
            w.temperature_c,
            w.pm2_5,
            w.us_aqi,
            COALESCE(w.aqi_level, 'Unavailable') AS aqi_category,
            w.observed_at,
            b.created_at AS collected_at
        FROM weather_data w
        LEFT JOIN batches b ON w.source_batch = b.id
        ORDER BY w.country_code, w.city, w.observed_at DESC, w.id DESC
    """)

    return rows


@app.get("/api/air-quality/history")
def air_quality_history(city: str = None):
    REQUESTS.inc()

    if city:
        rows = query("""
            SELECT city, observed_at, us_aqi, pm2_5
            FROM weather_data
            WHERE LOWER(city) = LOWER(%s)
            ORDER BY observed_at
        """, (city,))
    else:
        rows = query("""
            SELECT city, observed_at, us_aqi, pm2_5
            FROM weather_data
            ORDER BY city, observed_at
        """)

    return rows


@app.get("/api/air-quality/alerts")
def air_quality_alerts():
    REQUESTS.inc()

    rows = query("""
        SELECT DISTINCT ON (country_code, city)
            country_code,
            city,
            us_aqi,
            COALESCE(aqi_level, 'Unavailable') AS aqi_category,
            pm2_5,
            observed_at
        FROM weather_data
        ORDER BY country_code, city, observed_at DESC, id DESC
    """)

    alerts = []

    for row in rows:
        if row["us_aqi"] is not None and row["us_aqi"] > 100:
            alerts.append({
                **row,
                "message": f"{row['aqi_category']}: elevated air pollution detected in {row['city']}."
            })

    return alerts

@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    connections.add(ws)

    try:
        # Browsers send nothing; this just waits until they disconnect.
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        connections.discard(ws)
