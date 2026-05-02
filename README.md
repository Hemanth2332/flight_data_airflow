
# Flight ETL Pipeline

A real-time flight data pipeline built with **Apache Airflow 3.2**, **PostgreSQL**, and a **Streamlit** dashboard. The pipeline extracts live aircraft state vectors from the [OpenSky Network API](https://opensky-network.org/), transforms the data, and loads it into Postgres via an upsert strategy.

<video src="output/screen_recording_1.mp4" controls alt="demo video"></video>

## Architecture

```
OpenSky API ──► Airflow DAG ──► PostgreSQL ──► Streamlit Dashboard
                (extract)       (aviation_data.flights)
                (transform)
                (load)
```

**DAG tasks:**

| Task | Description |
|------|-------------|
| `extract_flight_data` | Fetches live state vectors from OpenSky and saves raw JSON to `/tmp` |
| `transform` | Cleans data, drops rows without coordinates, writes Parquet |
| `load` | Upserts into `aviation_data.flights` via a staging table |

## Prerequisites

- **Docker** & **Docker Compose**
- **Python 3.12+**
- **uv** (Python package manager) — [install guide](https://docs.astral.sh/uv/getting-started/installation/)

## Project Structure

```
.
├── config/
│   └── airflow.cfg            # Airflow configuration
├── dags/
│   └── flight_etl_dag.py      # Airflow DAG definition
├── include/
│   ├── extract/
│   │   └── flight_extract.py  # OpenSky API extraction
│   ├── transform/
│   │   └── transform_data.py  # Data cleaning & Parquet output
│   └── load/
│       └── postgres_loader.py # Upsert into Postgres
├── sql/
│   └── init.sql               # Database schema setup
├── docker-compose.yml          # Airflow + Postgres services
├── streamlit_app.py            # Dashboard UI
├── .env                        # Environment variables (not committed)
└── README.md
```

## Setup

### 1. Environment variables

Create a `.env` file in the project root (see `.env.example` below):

```env
AIRFLOW_UID=50000
FERNET_KEY=<generate-with: python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())">
_PIP_ADDITIONAL_REQUIREMENTS=pandas requests apache-airflow-providers-postgres

POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
```

### 2. Start Airflow & Postgres

```bash
docker compose up -d
```

Wait for all services to become healthy:

```bash
docker compose ps
```

### 3. Set up the database

Run the SQL init script against the Postgres container:

```bash
docker exec -i airflow_docker-postgres-1 psql -U airflow -d airflow < sql/init.sql
```

> **Note:** Replace `airflow_docker-postgres-1` with your actual Postgres container name. Find it with `docker compose ps`.

This creates:
- `aviation_data` schema
- `aviation_data.flights` table with `icao24` as the primary key
- Indexes on `origin_country` and `ingested_at`

### 4. Create the Airflow Postgres connection

Open the Airflow UI at [http://localhost:8080](http://localhost:8080) (user: `airflow`, password: `airflow`), then:

1. Go to **Admin → Connections**
2. Add a new connection:
   - **Connection Id:** `postgres_connection_id`
   - **Connection Type:** Postgres
   - **Host:** `postgres`
   - **Schema:** `airflow`
   - **Login:** `airflow`
   - **Password:** `airflow`
   - **Port:** `5432`

### 5. Install Python dependencies (for the dashboard)

```bash
uv add streamlit pandas plotly sqlalchemy psycopg2-binary requests
```

### 6. Run the Streamlit dashboard

```bash
uv run streamlit run streamlit_app.py
```

The dashboard opens at [http://localhost:8501](http://localhost:8501).

## Usage

### Trigger the pipeline

You can trigger the DAG from:

- **Streamlit UI** — click the "🚀 Trigger DAG Run" button in the Trigger tab
- **Airflow UI** — unpause the `flight_etl_dag` and trigger manually
- **API** — see the example in `test.ipynb`

### Dashboard tabs

| Tab | What it shows |
|-----|---------------|
| 🚀 Trigger | Trigger the DAG and monitor task status in real time |
| 📊 Overview | Key metrics, ground vs airborne pie chart, top countries, altitude & velocity histograms |
| 🌍 Countries | Per-country flight count, avg altitude, avg velocity, airborne %, treemap |
| 📈 Altitude | Baro vs geo scatter, altitude bands, vertical rate distribution, altitude box plots |
| ⚡ Speed | Velocity histogram, heading wind rose, speed box plots, fastest flights, polar scatter |
| 🗺️ Map | Interactive scatter map with color options, density heatmap |
| 📋 Data | Searchable raw data table with CSV download |

## SQL Reference

The full database setup script is at [`sql/init.sql`](sql/init.sql). Key points:

- **Schema:** `aviation_data`
- **Table:** `aviation_data.flights`
- **Primary key:** `icao24` (unique aircraft transponder ID)
- **Upsert strategy:** On conflict with `icao24`, updates `last_contact`, `longitude`, `latitude`, and `velocity`

### Table schema

| Column | Type | Description |
|--------|------|-------------|
| `icao24` | `TEXT` (PK) | ICAO 24-bit aircraft address |
| `callsign` | `TEXT` | Callsign (8 chars max) |
| `origin_country` | `TEXT` | Country of aircraft registration |
| `time_position` | `DOUBLE PRECISION` | Unix timestamp of last position update |
| `last_contact` | `DOUBLE PRECISION` | Unix timestamp of last contact |
| `longitude` | `DOUBLE PRECISION` | WGS-84 longitude |
| `latitude` | `DOUBLE PRECISION` | WGS-84 latitude |
| `baro_altitude` | `DOUBLE PRECISION` | Barometric altitude in meters |
| `on_ground` | `BOOLEAN` | Whether the aircraft is on ground |
| `velocity` | `DOUBLE PRECISION` | Ground speed in m/s |
| `heading` | `DOUBLE PRECISION` | Track angle in degrees (clockwise from north) |
| `vertical_rate` | `DOUBLE PRECISION` | Vertical rate in m/s |
| `sensors` | `TEXT` | Sensor IDs that contributed to the state |
| `geo_altitude` | `DOUBLE PRECISION` | Geometric altitude in meters |
| `squawk` | `TEXT` | Transponder code |
| `spi` | `BOOLEAN` | Special purpose indicator |
| `position_source` | `INTEGER` | Source of position (0=ADS-B, 1=ASTERIX, 2=MLAT) |
| `ingested_at` | `TIMESTAMPTZ` | Pipeline ingestion timestamp |

## Troubleshooting

- **405 on API calls** — Make sure you're using `/api/v2/` endpoints. Airflow 3.x dropped the v1 API.
- **Auth errors** — Airflow 3.x uses JWT tokens from `/auth/token`, not basic auth.
- **`relation aviation_data.flights does not exist`** — Run the SQL init script (step 3 above).
- **OpenSky API returns 429** — The free tier has rate limits. Wait a minute and retry.
- **Dashboard shows no data** — Trigger the DAG first, then click Refresh Data in the sidebar.
