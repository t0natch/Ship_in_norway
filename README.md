# Live AIS Dashboard with ETA Prediction

A real-time maritime dashboard for Norwegian waters. It shows every vessel live on a map and predicts when each ship will arrive at its destination port.

Live AIS positions from the [BarentsWatch AIS API](https://developer.barentswatch.no/docs/AIS/live-ais-api) are streamed into **Apache Kafka** and processed by **Spark Structured Streaming**. One Spark job feeds the live map. A second Spark job applies a machine-learning model, trained on our own archive of past voyages, that predicts each ship's arrival time (ETA). The dashboard compares our predicted ETAs with the ETA declared by the crew in AIS.

## Team

| Member | Role |
| --- | --- |
| **Micah** | Streaming pipeline (producer, Kafka, Spark jobs) and dashboard |
| **Tonatiuh** | Data labels (port polygons, arrival detection, voyages) and ETA model |

## Architecture

```mermaid
flowchart LR
    API[BarentsWatch<br/>AIS API] --> P[Kafka producer<br/>Python]
    P --> K[(Kafka topic<br/>ais-raw)]
    K --> L[Spark: live view job<br/>latest position per ship]
    K --> E[Spark: ETA job<br/>features + model]
    K --> A[Spark: archive job<br/>raw messages to Parquet]
    A --> T[Model training<br/>Spark MLlib, offline]
    T -- trained model --> E
    L --> D[Dashboard<br/>Streamlit]
    E --> D
```

**Kafka topics**

| Topic | Content |
| --- | --- |
| `ais-raw` | Every message from the AIS API |
| `ais-live` | Cleaned latest position per vessel |
| `eta-predictions` | One predicted ETA per vessel update |

## Data source

All data comes from the BarentsWatch AIS API (Norwegian Coastal Administration).

- **Coverage:** Norwegian economic zone, Svalbard and Jan Mayen.
- **Not included:** fishing vessels under 15 m, and leisure or sailing craft under 45 m.
- **History:** the API only keeps the last 14 days. That is why the archive job runs continuously from day one.

Fields used: `mmsi`, `name`, `latitude`, `longitude`, `speedOverGround`, `courseOverGround`, `trueHeading`, `shipType`, `msgtime`, `destination`, `eta`, `navigationalStatus`, `draught`, `shipLength`, `shipWidth`.

## ETA model

The model predicts, for each new position of a vessel under way, the **minutes left until arrival** at its destination port.

**Labels** are built from the archive:

1. Each port is defined as a polygon.
2. An arrival is detected when a vessel enters the polygon, its speed drops below 1 kn, and it stays at least 15 minutes (or its status turns to moored).
3. Tracks are cut into voyages, from one port to the next.
4. Each position gets the label `arrival_time - msgtime`, in minutes.
5. The free-text `destination` field is matched to the port list. Voyages that don't match are dropped.

**Features:** distance to port, current and average speed (30 and 60 min), course vs. bearing to port, ship type, length, draught, hour, weekday, destination port, traffic near the port.

**Baselines:** (1) the ETA declared in AIS, (2) distance remaining ÷ current speed.

**Model:** gradient-boosted trees (Spark MLlib `GBTRegressor`).

**Evaluation:** mean absolute error in minutes, by distance left (< 10 km, 10–50 km, > 50 km). The train/test split is by time, never random.

## Dashboard

| Page | Content |
| --- | --- |
| Live map | All vessels refreshed every few seconds, colored by ship type; click a vessel to see its track, speed and destination |
| ETA board | Incoming vessels per port with predicted ETA, declared ETA and distance left |
| Model & pipeline | Model error vs. baselines, predicted vs. actual arrivals, Kafka lag and Spark batch times |

## Tech stack

- Python 3, `confluent-kafka` or `kafka-python`
- Apache Kafka (KRaft mode)
- Apache Spark 3 (PySpark, Structured Streaming, MLlib)
- Parquet (archive), PostgreSQL or Redis (live state)
- Streamlit with pydeck / Folium
- Docker Compose

## Getting started

### 1. Get API credentials

1. Create a user at [barentswatch.no](https://www.barentswatch.no).
2. On **MyPage**, create an API client and note its `client_id` and `client_secret`.

### 2. Configure

Create a `.env` file in the project root (never commit it):

```env
BW_CLIENT_ID=your_client_id
BW_CLIENT_SECRET=your_client_secret
BW_TOKEN_URL=https://id.barentswatch.no/connect/token
BW_SCOPE=ais
```

### 3. Run

```bash
docker compose up -d
```

Then open the dashboard at <http://localhost:8501>.

## Project structure

```text
.
├── docker-compose.yml
├── .env.example
├── producer/            # BarentsWatch → Kafka producer
├── spark/
│   ├── live_view_job.py
│   ├── archive_job.py
│   └── eta_job.py
├── ml/
│   ├── ports/           # Port polygons (GeoJSON)
│   ├── labels.py        # Arrival detection and voyage labels
│   ├── features.py
│   └── train.py
├── dashboard/           # Streamlit app
└── data/                # Parquet archive (git-ignored)
```

## Roadmap

| Week | Micah: Streaming + Dashboard | Tonatiuh: Data labels + ML |
| --- | --- | --- |
| 1 | Docker Compose, Kafka, Spark, producer, archive job running 24/7 | Port polygons, explore sample data |
| 2 | Live view job, live map page | Arrival detection and voyage cutting |
| 3 | ETA and model pages (on dummy data), pipeline metrics | Labels, destination matching, features, baselines |
| 4 | Reconnects, downsampling, tests | GBT model training and evaluation |
| 5 | Streaming ETA job (together) | Streaming ETA job (together) |
| 6 | Dashboard polish, demo | Model report, demo |

## Data license

AIS data is provided by the Norwegian Coastal Administration via BarentsWatch. Check the BarentsWatch API terms and conditions before redistributing data.
