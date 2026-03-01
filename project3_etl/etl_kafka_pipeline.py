"""
ETL Pipeline: Kafka-Style Claims Events → PostgreSQL/SQLite
------------------------------------------------------------
Simulates a real streaming ETL pipeline Brian would build using Kafka.
Since we can't spin up a full Kafka broker locally, this uses a
KafkaSimulator class that mimics producer/consumer behavior —
same architecture, same concepts, demo-ready.

In production: replace KafkaSimulator with kafka-python consumer.

Run:
    pip install pandas requests
    python etl_kafka_pipeline.py
"""

import sqlite3
import logging
import random
import json
import time
import pandas as pd
from datetime import datetime, timedelta
from queue import Queue
from threading import Thread

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("kafka_pipeline.log")]
)
log = logging.getLogger(__name__)
random.seed(21)

DB_PATH = "pipeline.db"


# ══════════════════════════════════════════════════════════════════════════════
# KAFKA SIMULATOR
# (In production this would be: from kafka import KafkaConsumer, KafkaProducer)
# ══════════════════════════════════════════════════════════════════════════════
class KafkaSimulator:
    """
    Mimics a Kafka topic with a producer and consumer.
    Architecture is identical to real Kafka — just no broker needed locally.

    Production equivalent:
        producer = KafkaProducer(bootstrap_servers='localhost:9092',
                                 value_serializer=lambda v: json.dumps(v).encode())
        consumer = KafkaConsumer('claims-events',
                                 bootstrap_servers='localhost:9092',
                                 value_deserializer=lambda m: json.loads(m.decode()))
    """
    def __init__(self, topic: str):
        self.topic = topic
        self._queue = Queue()
        log.info(f"Kafka topic initialized: {self.topic}")

    def produce(self, message: dict):
        """Publish a message to the topic."""
        self._queue.put(message)

    def consume(self, batch_size: int = 10) -> list:
        """Poll for a batch of messages (non-blocking)."""
        batch = []
        while not self._queue.empty() and len(batch) < batch_size:
            batch.append(self._queue.get())
        return batch

    @property
    def pending(self):
        return self._queue.qsize()


# ══════════════════════════════════════════════════════════════════════════════
# EXTRACT — Kafka Producer (event source)
# ══════════════════════════════════════════════════════════════════════════════
def produce_claim_events(kafka: KafkaSimulator, num_events: int = 100) -> None:
    """
    Simulate a claims management system publishing events to Kafka.
    Each event = one claim submission or status update.
    """
    schemes   = ["NHIF", "AAR", "Jubilee", "Britam", "CIC"]
    c_types   = ["Outpatient", "Inpatient", "Pharmacy"]
    statuses  = ["submitted", "approved", "rejected", "pending"]
    regions   = ["Nairobi", "Mombasa", "Kisumu", "Nakuru", "Eldoret"]

    log.info(f"Producing {num_events} claim events to topic: {kafka.topic}")

    for i in range(1, num_events + 1):
        event = {
            "event_id":       f"EVT-{i:05d}",
            "claim_id":       random.randint(1000, 9999),
            "patient_id":     random.randint(1, 500),
            "provider_id":    random.randint(1, 50),
            "scheme":         random.choice(schemes),
            "claim_type":     random.choice(c_types),
            "status":         random.choice(statuses),
            "amount":         round(random.uniform(500, 200000), 2),
            "region":         random.choice(regions),
            "event_timestamp": (datetime.now() - timedelta(minutes=random.randint(0, 1440))).isoformat(),
            "source_system":  "slade360",   # the system Brian used at Penda Health
        }
        kafka.produce(event)

    log.info(f"✓ {num_events} events published to {kafka.topic}")


# ══════════════════════════════════════════════════════════════════════════════
# TRANSFORM — Consumer + Business Logic
# ══════════════════════════════════════════════════════════════════════════════
def transform_batch(batch: list) -> pd.DataFrame:
    """
    Transform a batch of raw Kafka messages into clean records.
    Applies: type casting, normalization, derived fields, validation.
    """
    df = pd.DataFrame(batch)

    # Parse timestamps
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
    df["event_date"]      = df["event_timestamp"].dt.date
    df["event_hour"]      = df["event_timestamp"].dt.hour

    # Normalize text
    df["scheme"]      = df["scheme"].str.strip().str.upper()
    df["claim_type"]  = df["claim_type"].str.strip().str.title()
    df["region"]      = df["region"].str.strip().str.title()
    df["status"]      = df["status"].str.strip().str.lower()

    # Business rules
    df["is_high_value"] = (df["amount"] > 50000).astype(int)   # flag high-value claims
    df["is_approved"]   = (df["status"] == "approved").astype(int)

    # Validate — drop records missing critical fields
    before = len(df)
    df = df.dropna(subset=["claim_id", "amount", "status"])
    df = df[df["amount"] > 0]
    if len(df) < before:
        log.warning(f"Dropped {before - len(df)} invalid records in batch")

    return df


# ══════════════════════════════════════════════════════════════════════════════
# LOAD — SQLite (swap for PostgreSQL with psycopg2 in production)
# ══════════════════════════════════════════════════════════════════════════════
def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS claim_events (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            event_id        TEXT UNIQUE,          -- idempotency key
            claim_id        INTEGER,
            patient_id      INTEGER,
            provider_id     INTEGER,
            scheme          TEXT,
            claim_type      TEXT,
            status          TEXT,
            amount          REAL,
            region          TEXT,
            event_timestamp TEXT,
            event_date      TEXT,
            event_hour      INTEGER,
            is_high_value   INTEGER,
            is_approved     INTEGER,
            source_system   TEXT,
            loaded_at       TEXT DEFAULT (datetime('now'))
        );

        CREATE TABLE IF NOT EXISTS pipeline_runs (
            run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_num   INTEGER,
            records_in  INTEGER,
            records_out INTEGER,
            started_at  TEXT,
            finished_at TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_events_date   ON claim_events(event_date);
        CREATE INDEX IF NOT EXISTS idx_events_scheme ON claim_events(scheme);
        CREATE INDEX IF NOT EXISTS idx_events_status ON claim_events(status);
    """)
    conn.commit()


def load_batch(conn: sqlite3.Connection, df: pd.DataFrame, batch_num: int) -> int:
    """
    Insert batch using INSERT OR IGNORE on event_id for idempotency.
    Returns count of actually inserted rows.
    """
    started = datetime.now().isoformat()
    inserted = 0

    for _, row in df.iterrows():
        cur = conn.execute("""
            INSERT OR IGNORE INTO claim_events
            (event_id, claim_id, patient_id, provider_id, scheme, claim_type,
             status, amount, region, event_timestamp, event_date, event_hour,
             is_high_value, is_approved, source_system)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            row["event_id"], row["claim_id"], row["patient_id"], row["provider_id"],
            row["scheme"], row["claim_type"], row["status"], row["amount"],
            row["region"], str(row["event_timestamp"]), str(row["event_date"]),
            int(row["event_hour"]), int(row["is_high_value"]), int(row["is_approved"]),
            row["source_system"]
        ))
        inserted += cur.rowcount

    conn.execute("""
        INSERT INTO pipeline_runs (batch_num, records_in, records_out, started_at, finished_at)
        VALUES (?,?,?,?,?)
    """, (batch_num, len(df), inserted, started, datetime.now().isoformat()))
    conn.commit()
    return inserted


# ══════════════════════════════════════════════════════════════════════════════
# ANALYTICS — Run after pipeline
# ══════════════════════════════════════════════════════════════════════════════
def run_analytics(conn: sqlite3.Connection) -> None:
    queries = {
        "📊 Claims by Status": """
            SELECT status, COUNT(*) AS count,
                   ROUND(SUM(amount),2) AS total_amount,
                   ROUND(AVG(amount),2) AS avg_amount
            FROM claim_events GROUP BY status ORDER BY count DESC
        """,
        "🏥 Claims by Scheme": """
            SELECT scheme, COUNT(*) AS claims,
                   ROUND(SUM(amount),2) AS total,
                   SUM(is_high_value) AS high_value_claims
            FROM claim_events GROUP BY scheme ORDER BY total DESC
        """,
        "🕐 Peak Hours for Claims Submission": """
            SELECT event_hour, COUNT(*) AS submissions
            FROM claim_events GROUP BY event_hour ORDER BY submissions DESC LIMIT 5
        """,
        "⚠️  High-Value Claims by Region": """
            SELECT region, COUNT(*) AS high_value_claims,
                   ROUND(SUM(amount),2) AS total_high_value
            FROM claim_events WHERE is_high_value=1
            GROUP BY region ORDER BY total_high_value DESC
        """,
        "📋 Pipeline Run Log": """
            SELECT batch_num, records_in, records_out, started_at FROM pipeline_runs
        """,
    }

    print("\n" + "="*60)
    print("  PIPELINE ANALYTICS")
    print("="*60)
    for title, sql in queries.items():
        print(f"\n{title}")
        df = pd.read_sql_query(sql, conn)
        print(df.to_string(index=False))


# ══════════════════════════════════════════════════════════════════════════════
# MAIN PIPELINE ORCHESTRATOR
# ══════════════════════════════════════════════════════════════════════════════
def run_pipeline():
    log.info("="*55)
    log.info("  KAFKA ETL PIPELINE STARTING")
    log.info("="*55)
    start = datetime.now()

    # Setup
    kafka = KafkaSimulator(topic="claims-events")
    conn  = sqlite3.connect(DB_PATH)
    init_db(conn)

    # EXTRACT: produce events to Kafka topic
    produce_claim_events(kafka, num_events=200)

    # ETL loop: consume in batches (like a real Kafka consumer)
    batch_num    = 0
    total_loaded = 0
    BATCH_SIZE   = 25

    log.info(f"Starting consumer loop — {kafka.pending} events pending")

    while kafka.pending > 0:
        batch = kafka.consume(batch_size=BATCH_SIZE)
        if not batch:
            break

        batch_num += 1
        log.info(f"Processing batch {batch_num} ({len(batch)} events)...")

        clean_df = transform_batch(batch)
        inserted = load_batch(conn, clean_df, batch_num)
        total_loaded += inserted
        log.info(f"  Batch {batch_num}: {len(batch)} in → {inserted} loaded")

    log.info(f"Consumer loop complete — {batch_num} batches, {total_loaded} total records loaded")

    # ANALYTICS
    run_analytics(conn)
    conn.close()

    elapsed = (datetime.now() - start).total_seconds()
    print(f"\n✅ Pipeline complete in {elapsed:.2f}s")
    print(f"   Batches processed: {batch_num}")
    print(f"   Records loaded:    {total_loaded}")
    print(f"   Output DB:         {DB_PATH}")
    print(f"   Log:               kafka_pipeline.log")


if __name__ == "__main__":
    run_pipeline()
