# Data Engineering Projects — Kibet Brian

A collection of end-to-end data engineering projects built around real-world insurance claims data, inspired by work done at Penda Health.

## Projects

### 1. 📊 Insurance Claims SQL Analytics
**Stack:** Python, SQLite, Pandas  
**Concepts:** Window functions, CTEs, fraud detection, aggregations

Analytical query suite on a normalized claims schema (patients, providers, claims, claim_items).
Covers revenue trends, approval rates, processing time, fraud signals, and outlier detection.

```bash
cd project1_sql
pip install pandas
python setup_db.py
python run_queries.py
```

---

### 2. 🧹 Claims File Processor
**Stack:** Python, Pandas, PyArrow  
**Concepts:** ETL, data cleaning, Parquet output, logging

Automates the manual Excel reconciliation process — ingests a messy Slade360-style CSV export,
cleans it (nulls, duplicates, mixed dates, bad amounts), and outputs analytics-ready Parquet.

```bash
cd project2_processor
pip install pandas pyarrow
python claims_processor.py
```

---

### 3. ⚡ Kafka-Style ETL Pipeline
**Stack:** Python, Pandas, SQLite  
**Concepts:** Kafka producer/consumer pattern, batch processing, idempotency, indexing

Simulates a real Kafka-based claims ingestion pipeline. Produces 200 claim events to a topic,
consumes them in batches, transforms and loads into SQLite with idempotency guarantees.

> In production: swap `KafkaSimulator` for `kafka-python` consumer — architecture is identical.

```bash
cd project3_etl
pip install pandas
python etl_kafka_pipeline.py
```

---

### 4. 🚀 FastAPI Claims Data Service
**Stack:** Python, FastAPI, SQLite  
**Concepts:** REST API design, data serving layer, query parameters, HTTP error handling

Exposes the pipeline data via a REST API with auto-generated Swagger docs.

```bash
cd project4_api
pip install fastapi uvicorn pandas
# Run project3 first to populate pipeline.db, then:
cp ../project3_etl/pipeline.db .
uvicorn api:app --reload
# Visit http://localhost:8000/docs
```

**Endpoints:**
| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/` | Health check |
| GET | `/claims/summary` | Overall stats |
| GET | `/claims/by-scheme` | Breakdown by insurance scheme |
| GET | `/claims/by-region` | Breakdown by region |
| GET | `/claims/high-value` | High-value claims (filterable) |
| GET | `/claims/trend` | Daily submission trend |
| GET | `/claims/{claim_id}` | Specific claim events |

---

### 5. 🏗️ System Design: Health Claims Pipeline
**Concepts:** Kafka, Spark, Medallion architecture, BigQuery, idempotency, scalability

End-to-end system design for a production-grade claims data pipeline processing 50,000+ events/day.
Covers ingestion, processing, storage (Bronze/Silver/Gold), and serving layers.

📄 [Read the design doc](project5_design/system_design.md)

---

## Tech Stack

| Category | Technologies |
|----------|-------------|
| Languages | Python, SQL |
| Data Processing | Pandas, Apache Spark (design) |
| Messaging | Apache Kafka (simulated + design) |
| Databases | SQLite, PostgreSQL (design) |
| Cloud | AWS S3, BigQuery (design) |
| API | FastAPI |
| Storage Formats | Parquet (Snappy), JSON |
| DevOps | Docker, GitHub Actions |

---

## Background

These projects are grounded in real experience processing insurance claims data at **Penda Health**,
where I built Power BI dashboards and streamlined claims reconciliation workflows using Excel and Slade360.
This codebase represents the engineering automation of those manual processes at scale.

---

## Author

**Kibet Brian** — [linkedin.com/in/its-kibet-brian](https://linkedin.com/in/its-kibet-brian) | [kibetbrian.pro](https://kibetbrian.pro)