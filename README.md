# 🏗️ E-Commerce Data Engineering Pipeline

> **Stack:** Apache Hadoop (HDFS) · Apache Spark · YARN · Apache Airflow · PostgreSQL · Docker

A production-style **Big Data pipeline** that automatically ingests, processes, and stores e-commerce sales data — fully orchestrated end-to-end.

---

## 🗺️ Architecture

```
┌──────────────────────────────────────────────────┐
│                  DATA SOURCES                     │
│     [Sales CSV]        [Weather API (Free)]       │
└──────────────┬───────────────────┬───────────────┘
               │                   │
               ▼                   ▼
        [Python Scripts: generate + fetch]
               │
               ▼
┌──────────────────────────────────────────────────┐
│          HDFS — Hadoop Distributed Storage        │
│          hdfs://namenode/pipeline/raw/            │
└──────────────────────┬───────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────┐
│     APACHE SPARK (Processing Engine)              │
│     Managed by YARN (Resource Manager)            │
│                                                   │
│  ✦ Data Cleaning  (nulls, negatives, types)       │
│  ✦ Transformations (aggregations, joins)          │
│  ✦ Save as Parquet → HDFS /processed/             │
└──────────────────────┬───────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────┐
│          PostgreSQL — Output Database             │
│  • daily_sales_summary                           │
│  • top_products                                  │
│  • weather_sales_correlation                     │
│  • pipeline_runs                                 │
└──────────────────────────────────────────────────┘

      ┌──────────────────────────────┐
      │     APACHE AIRFLOW           │
      │   Orchestrates EVERYTHING    │
      │   Runs daily @ 2:00 AM       │
      │   Auto-retry on failure      │
      └──────────────────────────────┘
```

---

## ⚡ Quick Start

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running

### 1. Clone the repo
```bash
git clone https://github.com/YOUR_USERNAME/data-pipeline.git
cd data-pipeline
```

### 2. Run setup (Windows)
```powershell
.\setup.ps1
```

### 3. Open Airflow & trigger the pipeline
```
http://localhost:8090
Username: admin
Password: admin
```
Find the DAG `ecommerce_sales_pipeline` → click ▶️ to run

---

## 🌐 Service URLs

| Service | URL | Info |
|---------|-----|------|
| 🎛️ **Airflow UI** | http://localhost:8090 | admin / admin |
| 📂 **HDFS UI** | http://localhost:9870 | Browse files |
| 📊 **YARN UI** | http://localhost:8088 | Resource manager |
| ⚡ **Spark UI** | http://localhost:8080 | Job monitoring |
| 🗄️ **PostgreSQL** | localhost:5432 | pipeline / pipeline |

---

## 📁 Project Structure

```
data-pipeline/
│
├── 🐳 docker-compose.yml       ← All services in one file
├── ⚙️  setup.ps1                ← Windows setup script (run first)
│
├── dags/
│   └── pipeline_dag.py         ← Airflow DAG (main orchestrator)
│
├── jobs/
│   └── spark_transform.py      ← Spark: clean, transform, save
│
├── scripts/
│   ├── generate_data.py        ← Generates ~6000 sales records
│   ├── fetch_weather.py        ← Fetches real weather (Open-Meteo API)
│   └── upload_to_hdfs.py       ← Uploads files to HDFS
│
├── sql/
│   └── init.sql                ← PostgreSQL schema & tables
│
├── config/
│   └── hadoop.env              ← Hadoop/YARN configuration
│
└── data/
    └── raw/                    ← Local staging (gitignored)
```

---

## 🔄 Pipeline DAG Flow

```
pipeline_start
    ├── generate_sample_data   → Creates 6,000+ sales CSV records
    └── fetch_weather_api      → Calls Open-Meteo (free, no API key)
              ↓
        upload_to_hdfs         → Stores raw data in HDFS
              ↓
        spark_processing       → Cleans + transforms + aggregates
              ↓
        validate_results       → Verifies PostgreSQL tables
              ↓
        log_pipeline_run       → Records success in DB
              ↓
        pipeline_end
```

---

## 📊 Output Tables

| Table | Description |
|-------|-------------|
| `daily_sales_summary` | Revenue by category, city, and day |
| `top_products` | Top 50 best-selling products |
| `weather_sales_correlation` | Revenue vs temperature & rain |
| `pipeline_runs` | History of all pipeline executions |

---

## 🛑 Stop Everything

```powershell
# Stop services
docker-compose down

# Stop + delete all data
docker-compose down -v
```

---

## 🧰 Tech Stack

| Technology | Role | Version |
|-----------|------|---------|
| Apache Hadoop (HDFS) | Distributed storage | 3.2.1 |
| Apache Spark | Data processing | 3.3.0 |
| YARN | Resource management | 3.2.1 |
| Apache Airflow | Orchestration & scheduling | 2.8.1 |
| PostgreSQL | Output database | 15 |
| Python | Glue language | 3.11 |
| Docker | Containerization | Latest |

---

## 👤 Author

Built as a complete Data Engineering portfolio project demonstrating real-world pipeline architecture.
