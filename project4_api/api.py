"""
FastAPI Claims Data Service
----------------------------
Exposes the ETL pipeline data via a REST API.
Ties together Brian's FastAPI + PostgreSQL + DE background.

Run:
    pip install fastapi uvicorn pandas
    python etl_kafka_pipeline.py   # populate pipeline.db first
    uvicorn api:app --reload

Endpoints:
    GET /                        → health check
    GET /claims/summary          → overall stats
    GET /claims/by-scheme        → breakdown by insurance scheme
    GET /claims/by-region        → breakdown by region
    GET /claims/high-value       → high-value claims list
    GET /claims/trend            → daily submission trend
    GET /claims/{claim_id}       → specific claim events
"""

import sqlite3
import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from typing import Optional

app = FastAPI(
    title="Claims Analytics API",
    description="Data Engineering Internship Project — Brian Kibet",
    version="1.0.0"
)

DB_PATH = "pipeline.db"


def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


# ── Health Check ──────────────────────────────────────────────────────────────
@app.get("/")
def health():
    conn = get_conn()
    count = conn.execute("SELECT COUNT(*) FROM claim_events").fetchone()[0]
    conn.close()
    return {
        "status": "healthy",
        "service": "Claims Analytics API",
        "total_events_in_db": count
    }


# ── Overall Summary ───────────────────────────────────────────────────────────
@app.get("/claims/summary")
def get_summary():
    conn = get_conn()
    df = pd.read_sql_query("""
        SELECT
            COUNT(*)                                        AS total_claims,
            ROUND(SUM(amount), 2)                          AS total_amount,
            ROUND(AVG(amount), 2)                          AS avg_amount,
            SUM(is_approved)                               AS approved_count,
            SUM(is_high_value)                             AS high_value_count,
            ROUND(SUM(is_approved)*100.0/COUNT(*), 1)      AS approval_rate_pct,
            COUNT(DISTINCT scheme)                         AS schemes,
            COUNT(DISTINCT region)                         AS regions
        FROM claim_events
    """, conn)
    conn.close()
    return df.to_dict(orient="records")[0]


# ── By Scheme ─────────────────────────────────────────────────────────────────
@app.get("/claims/by-scheme")
def get_by_scheme():
    conn = get_conn()
    df = pd.read_sql_query("""
        SELECT scheme,
               COUNT(*) AS total_claims,
               ROUND(SUM(amount), 2) AS total_amount,
               ROUND(AVG(amount), 2) AS avg_amount,
               SUM(is_approved) AS approved,
               SUM(is_high_value) AS high_value,
               ROUND(SUM(is_approved)*100.0/COUNT(*), 1) AS approval_rate_pct
        FROM claim_events
        GROUP BY scheme
        ORDER BY total_amount DESC
    """, conn)
    conn.close()
    return df.to_dict(orient="records")


# ── By Region ─────────────────────────────────────────────────────────────────
@app.get("/claims/by-region")
def get_by_region():
    conn = get_conn()
    df = pd.read_sql_query("""
        SELECT region,
               COUNT(*) AS total_claims,
               ROUND(SUM(amount), 2) AS total_amount,
               SUM(is_high_value) AS high_value_claims,
               ROUND(AVG(amount), 2) AS avg_amount
        FROM claim_events
        GROUP BY region
        ORDER BY total_claims DESC
    """, conn)
    conn.close()
    return df.to_dict(orient="records")


# ── High-Value Claims ─────────────────────────────────────────────────────────
@app.get("/claims/high-value")
def get_high_value(
    limit: int = Query(default=20, le=100),
    scheme: Optional[str] = None,
    region: Optional[str] = None
):
    filters = ["is_high_value = 1"]
    if scheme:
        filters.append(f"scheme = '{scheme.upper()}'")
    if region:
        filters.append(f"region = '{region.title()}'")

    where = "WHERE " + " AND ".join(filters)

    conn = get_conn()
    df = pd.read_sql_query(f"""
        SELECT event_id, claim_id, scheme, claim_type, status,
               amount, region, event_date, source_system
        FROM claim_events
        {where}
        ORDER BY amount DESC
        LIMIT {limit}
    """, conn)
    conn.close()
    return {"count": len(df), "results": df.to_dict(orient="records")}


# ── Daily Trend ───────────────────────────────────────────────────────────────
@app.get("/claims/trend")
def get_trend():
    conn = get_conn()
    df = pd.read_sql_query("""
        SELECT event_date,
               COUNT(*) AS submissions,
               ROUND(SUM(amount), 2) AS total_amount,
               SUM(is_approved) AS approved,
               SUM(is_high_value) AS high_value
        FROM claim_events
        GROUP BY event_date
        ORDER BY event_date
    """, conn)
    conn.close()
    return df.to_dict(orient="records")


# ── Claim by ID ───────────────────────────────────────────────────────────────
@app.get("/claims/{claim_id}")
def get_claim(claim_id: int):
    conn = get_conn()
    df = pd.read_sql_query(f"""
        SELECT * FROM claim_events WHERE claim_id = {claim_id}
        ORDER BY event_timestamp DESC
    """, conn)
    conn.close()

    if df.empty:
        raise HTTPException(status_code=404, detail=f"No events found for claim_id {claim_id}")

    return {"claim_id": claim_id, "events": df.to_dict(orient="records")}
