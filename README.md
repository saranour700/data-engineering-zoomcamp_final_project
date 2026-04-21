# Solar Energy Monitoring Platform

##  Project Overview

This project is an **end-to-end data engineering pipeline** that ingests, processes, and visualizes real-time data from a solar fleet (sites, inverters, weather stations, and grid meters). It follows the **Medallion Architecture** (Bronze, Silver, Gold) and implements **streaming data processing** using Kafka, dbt for transformations, Airflow for orchestration, and Streamlit for dashboarding.

The dataset is a public MQTT stream from TDengine simulating a solar power plant. The pipeline processes over 34,000 raw events, cleans and structures them, and produces business KPIs.

## Tech Stack

| Layer | Tools |
|-------|-------|
| **Streaming** | Kafka, Zookeeper, Kafka-UI |
| **Storage** | PostgreSQL (Data Warehouse), MinIO (Data Lake - optional) |
| **Transformations** | dbt (Silver & Gold layers) |
| **Orchestration** | Apache Airflow |
| **Dashboard** | Streamlit |
| **Containerization** | Docker & Docker Compose |

##  Architecture (Medallion)
MQTT (TDengine) → Kafka → Bronze (PostgreSQL) → Silver (dbt) → Gold (dbt) → Streamlit Dashboard


- **Bronze**: Raw JSON payloads stored in `bronze_raw` table.
- **Silver**: Cleaned, parsed, and validated data split into 4 tables: `silver_sites`, `silver_weather`, `silver_inverters`, `silver_grid`.
- **Gold**: Aggregated business metrics: daily site summary, inverter performance, weather impact.

##  Features

- **Real-time streaming** using Kafka (producer → consumer → PostgreSQL).
- **Incremental processing** in dbt (only new rows are processed on each run).
- **Orchestration** with Airflow (DAG runs every 10 minutes).
- **Interactive dashboard** built with Streamlit (charts, tables, filters).
- **Fully containerized** with Docker Compose (one-command setup).

## Sample Dashboard

<img width="1366" height="823" alt="Screenshot From 2026-04-21 23-04-32" src="https://github.com/user-attachments/assets/ee9b2595-8d20-4775-b060-977bc0e6a92d" />

*Dashboard showing daily site summary (total AC power, performance ratio, availability).*

## 🛠️ How to Run the Project

### Prerequisites
- Docker & Docker Compose
- Python 3.8+ (for local Streamlit dashboard, optional)
- Git

### Steps

1. **Clone the repository**
   ```bash
   git clone https://github.com/saranour700/data-engineering-zoomcamp_final_project.git
   cd data-engineering-zoomcamp_final_project
   Set up environment variables (optional)
Copy .env.example to .env and modify if needed.

Start all services

bash
docker compose up -d
This will start: Zookeeper, Kafka, Kafka-UI, PostgreSQL, MinIO, Airflow.

Run the producer (to simulate streaming data)

bash
docker compose exec kafka bash -c "python /opt/bitnami/kafka/producer.py"
Note: The producer script is not included in this repo due to size; you can write a simple Python script that sends JSON messages to topic raw-solar-data.

Run dbt transformations

bash
docker compose exec airflow-webserver /home/airflow/.local/bin/dbt run --project-dir /opt/airflow/dbt
Trigger Airflow DAG (optional, automatic every 10 minutes)

Open Airflow UI at http://localhost:8081 (admin/admin)

Unpause dbt_solar_pipeline DAG.

Launch Streamlit dashboard (locally)

bash
pip install streamlit pandas psycopg2-binary
streamlit run dashboard/app.py
Then open http://localhost:8501.

##  Project Structure
text
.
├── docker-compose.yml
├── .env.example
├── dbt/
│   ├── dbt_project.yml
│   ├── models/
│   │   ├── sources.yml
│   │   ├── silver/
│   │   │   ├── silver_sites.sql
│   │   │   ├── silver_weather.sql
│   │   │   ├── silver_inverters.sql
│   │   │   └── silver_grid.sql
│   │   └── gold/
│   │       ├── gold_daily_site_summary.sql
│   │       ├── gold_inverter_performance.sql
│   │       └── gold_weather_impact.sql
├── airflow/
│   └── dags/
│       └── dbt_solar_pipeline.py
├── dashboard/
│   └── app.py
└── README.md

##   License
MIT License – see LICENSE file.

##  Author
Sara Nour – GitHub
