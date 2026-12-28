# Global Development Monitor

A fault-tolerant, event-driven data pipeline. It collects World Bank development
indicators and live weather and air quality, cleans them with scalable workers,
stores them in PostgreSQL, and pushes updates to a live dashboard.

**Team:** Rabia Akmal (2025-AI-65) and Kinza Jahanzeb (2025-AI-117)

## Run it

You need [Docker Desktop](https://www.docker.com/products/docker-desktop/) and an internet connection.

```
docker compose up -d --build
```

The first start downloads images and packages, so it can take several minutes.
Weather appears first; the World Bank data follows as it downloads.
To change passwords or schedules, copy `.env.example` to `.env` and edit it before the first start.

| Page | Address | Login |
|---|---|---|
| Main dashboard | http://localhost:8000 | none |
| Grafana health dashboard | http://localhost:3000/d/citypulse-health | admin / admin |
| RabbitMQ | http://localhost:15672 | citypulse / citypulse123 |
| Prometheus targets | http://localhost:9090/targets | none |
| Adminer (database) | http://localhost:8081 | city_pulse / change_me, server `postgres`, system PostgreSQL |

Stop with `docker compose down`. Data is kept. Adding `-v` **deletes all stored data**.

## Architecture

```mermaid
flowchart LR
    WB[World Bank API] --> ING[ingestor]
    OM[Open-Meteo APIs] --> ING
    CSV[CSV inbox] --> ING
    ING -->|raw files| ST[(staging folder)]
    ING -->|one message per batch| MQ[[RabbitMQ]]
    MQ --> W[worker x4]
    ST --> W
    W -->|3 failures| DLQ[[dead-letter queue]]
    W -->|clean rows| PG[(PostgreSQL)]
    REC[reconciler] -->|resends stuck batches| MQ
    PG -->|NOTIFY| API[api]
    API -->|WebSocket| UI[dashboard]
    W -->|/metrics| PR[Prometheus]
    MQ -->|/metrics| PR
    PR --> GR[Grafana]
```

| Container | Job |
|---|---|
| `ingestor` | Fetches on a schedule and saves responses exactly as received. Never cleans data. |
| `rabbitmq` | Durable queue, 15-second retry queue, dead-letter queue. |
| `worker` (4 copies) | Cleans, derives fields and saves each batch in one transaction. |
| `reconciler` | Resends batches stuck for more than 5 minutes. |
| `postgres` | Stores clean data and the status of every batch. |
| `api` | Serves the dashboard and pushes live events. |
| `prometheus`, `grafana` | Collect and show pipeline health and alerts. |
| `adminer` | Browser view of the database. |

The containers and database keep the project's internal name, `city-pulse`.

## Data sources

| Source | Data | Schedule |
|---|---|---|
| World Bank API v2 | 8 indicators, about 217 economies, from 2000 | daily |
| Open-Meteo weather and air quality | 20 capital cities | every 5 minutes |
| CSV files in `staging/inbox` | `country_code, country_name, indicator_code, indicator_name, year, value` | every minute |

Air quality is the US AQI from the Copernicus CAMS model. It is a modelled estimate
for a grid area, so it can differ from a single ground station.

## What the worker does (`worker/transform.py`)

- Removes empty, invalid and duplicate rows
- Rejects impossible values, such as an AQI of -999
- Converts wind from m/s to km/h and times to UTC
- Adds the AQI level, year-on-year change and GDP per capita

## Database tables

| Table | Contents | Unique key |
|---|---|---|
| `batches` | Source, raw folder, status and attempts of each batch | source + content hash |
| `indicator_data` | Clean indicator values and derived fields | country + indicator + year |
| `weather_data` | Weather, PM2.5, AQI and AQI level | country + city + time |
| `dead_letters` | Batches that failed 3 times, with the error | batch |

## Demo

**Scaling.** Compare the two times:
```
docker compose up -d --scale worker=1
docker compose exec worker python burst.py
docker compose up -d --scale worker=4
docker compose exec worker python burst.py
```

**Fault tolerance.** Start a burst, then kill a worker from a second terminal while it runs:
```
docker compose exec worker python burst.py 10
docker kill city-pulse-worker-3
```
The burst still finishes and the row count does not change. `docker kill` counts as a manual
stop, so bring the worker back with `docker compose up -d`.

**Error handling.** Sends a corrupted batch and an unreadable message:
```
docker compose exec worker python send_bad_batch.py
```

**Stuck batch.** The reconciler rescues it:
```
docker compose exec worker python make_stuck_batch.py
```

**CSV upload.** Copy `samples/sample_upload.csv` (made-up values) into `staging/inbox`.

**Separation of concerns.** Compare the untouched files in `staging/raw` with the clean rows in Adminer.

## How it stays reliable

- **No lost batches:** a worker acknowledges a message only after the database commit.
- **No duplicates:** every write is an upsert on a unique key, so repeating a batch is safe.
- **No repeated work:** a hash of the raw data skips sources that have not changed.
- **No missed updates:** the browser reconnects by itself and reloads the latest data.

## Who did what

- **Rabia:** ingestion, staging and file tracking, Docker Compose, Prometheus and Grafana
- **Kinza:** RabbitMQ, workers, PostgreSQL schema, FastAPI WebSocket service and dashboard
- **Both:** testing, documentation and viva
