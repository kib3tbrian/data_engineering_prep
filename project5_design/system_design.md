# System Design: Health Insurance Claims Data Pipeline
### Kibet Brian | Data Engineering Interview

---

## Problem Statement
Design a scalable data pipeline for a health insurance company (like Penda Health)
that processes thousands of daily insurance claims, detects anomalies, and serves
analytics to business stakeholders in near real-time.

**Requirements:**
- Ingest 50,000+ claim events per day from multiple source systems (Slade360, hospital EMRs)
- Detect high-value and potentially fraudulent claims within minutes
- Serve dashboards to claims analysts and finance teams
- Data must be queryable within 5 minutes of submission
- System must handle provider/patient data from 5 regions across Kenya

---

## Architecture Overview

```
Source Systems          Ingestion           Processing          Storage             Serving
─────────────────────────────────────────────────────────────────────────────────────────────
Slade360 EMR    ──►  Kafka Topic        ──►  Spark            ──►  S3 / GCS       ──►  Power BI
Hospital APIs   ──►  (claims-events)         Structured              (Raw Layer)         Dashboards
Manual Uploads  ──►  (claims-updates)         Streaming        ──►  BigQuery /     ──►  FastAPI
                                                                     Snowflake            REST API
                                                                     (Warehouse)    ──►  Alerts
                                                                ──►  PostgreSQL          (high-value)
                                                                     (Operational)
```

---

## Layer-by-Layer Design

### 1. Ingestion Layer — Apache Kafka
- **Why Kafka:** Decouples source systems from processing; handles burst traffic
  (end-of-month claims spikes); durable, replayable message log
- **Topics:**
  - `claims-submitted` — new claim events
  - `claims-status-updates` — approval/rejection events
  - `provider-data` — provider info updates
- **Retention:** 7 days (allows reprocessing on pipeline failure)
- **Partitioning:** by `region` — ensures claims from same region are processed in order

### 2. Processing Layer — Apache Spark
- **Spark Structured Streaming** consumes from Kafka topics
- **Transformations:**
  - Parse and validate claim fields
  - Normalize scheme names, claim types, regions
  - Join with provider/patient dimension tables
  - Flag high-value claims (> KES 50,000)
  - Detect duplicate submissions (dedup by claim_id + patient_id + submission_date)
- **Batch processing (nightly):**
  - Spark batch jobs for heavy aggregations (monthly reports, fraud scoring)
- **Why Spark over plain Python:** Scales horizontally; handles millions of records;
  built-in fault tolerance

### 3. Storage Layer — Medallion Architecture (Bronze / Silver / Gold)

| Layer  | Location        | Contents                          | Format   |
|--------|-----------------|-----------------------------------|----------|
| Bronze | S3 raw/         | Raw Kafka events, unmodified      | JSON     |
| Silver | S3 processed/   | Cleaned, validated, enriched data | Parquet  |
| Gold   | BigQuery        | Aggregated analytics tables       | Columnar |

- **Parquet** for Silver: columnar format, ~5x compression vs CSV, fast for analytics
- **BigQuery** for Gold: serverless, scales to petabytes, familiar to BI tools
- **PostgreSQL** for operational: real-time claim status lookups by analysts

### 4. Serving Layer
- **Power BI / Looker:** Connected to BigQuery Gold layer for dashboards
  (loss trends, processing efficiency — what Brian built at Penda Health)
- **FastAPI REST API:** Internal tool for analysts to query claim status,
  get high-value claim alerts, pull scheme breakdowns
- **Alerting:** Pub/Sub triggers email/Slack alert when claim > KES 100,000

---

## Key Design Decisions & Tradeoffs

### Batch vs Streaming
- **Decision:** Hybrid — streaming for fraud detection + alerting, batch for reporting
- **Tradeoff:** Streaming adds complexity (exactly-once semantics, state management)
  but business needs near-real-time fraud signals

### Idempotency
- Every load operation uses `INSERT OR IGNORE` on a unique `(claim_id, event_timestamp)` key
- Kafka consumer uses `enable.auto.commit=False` — only commits offset after successful DB write
- **Why it matters:** Pipelines fail and retry; without idempotency you get duplicate claims data

### Schema Evolution
- Use **Avro** schemas with Schema Registry for Kafka messages
- Allows adding new fields without breaking downstream consumers

### Partitioning Strategy
- BigQuery tables partitioned by `submission_date` and clustered by `scheme`, `region`
- Reduces query cost by 60-80% for date-range and scheme-specific queries

### Scalability
- Kafka: add partitions to scale throughput horizontally
- Spark: add worker nodes; auto-scaling on Kubernetes/EMR
- BigQuery: serverless, scales automatically

---

## Failure Scenarios & Mitigations

| Failure                        | Mitigation                                              |
|--------------------------------|---------------------------------------------------------|
| Kafka broker down              | Replication factor = 3; producers retry with backoff    |
| Spark job fails mid-batch      | Checkpointing; replay from Kafka offset                 |
| Duplicate claim submissions    | Dedup in Spark + UNIQUE constraint in DB                |
| Source system sends bad data   | Schema validation in Kafka consumer; DLQ for bad records|
| BigQuery cost overrun          | Partition pruning + column selection; slot reservations |

---

## What I'd Say in the Interview

**"At Penda Health I built Power BI dashboards on top of claims data — manually
reconciling Excel exports from Slade360. This system automates that entire workflow:
Kafka replaces the manual export, Spark replaces the Excel transformations,
BigQuery replaces the flat files, and the FastAPI layer replaces the ad-hoc analyst queries.
The core insight is separating ingestion, processing, and serving so each can scale independently."**

---

## Technologies Used (all on Brian's CV)
- **Apache Kafka** — event ingestion
- **Apache Spark** — distributed processing
- **Python / Pandas** — transformation logic
- **PostgreSQL** — operational store
- **FastAPI** — REST API serving layer
- **AWS (S3, EMR)** — cloud storage and compute
- **Docker** — containerize Spark workers and API
- **GitHub Actions** — CI/CD for pipeline deployments
