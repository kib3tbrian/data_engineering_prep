"""
Insurance Claims Database Setup
--------------------------------
Simulates the kind of claims data Brian worked with at Penda Health.
Schema: patients, providers, claims, claim_items

Run: python setup_db.py
"""
import sqlite3
import random
from datetime import datetime, timedelta

random.seed(42)
conn = sqlite3.connect("claims.db")
cur = conn.cursor()

cur.executescript("""
DROP TABLE IF EXISTS patients;
DROP TABLE IF EXISTS providers;
DROP TABLE IF EXISTS claims;
DROP TABLE IF EXISTS claim_items;

CREATE TABLE patients (
    patient_id    INTEGER PRIMARY KEY,
    name          TEXT,
    age           INTEGER,
    gender        TEXT,
    scheme        TEXT,       -- insurance scheme e.g. NHIF, AAR, Jubilee
    region        TEXT
);

CREATE TABLE providers (
    provider_id   INTEGER PRIMARY KEY,
    name          TEXT,
    type          TEXT,       -- clinic, hospital, pharmacy
    region        TEXT
);

CREATE TABLE claims (
    claim_id      INTEGER PRIMARY KEY,
    patient_id    INTEGER,
    provider_id   INTEGER,
    submission_date TEXT,
    approval_date   TEXT,     -- NULL if pending/rejected
    status        TEXT,       -- approved, rejected, pending
    claim_type    TEXT,       -- outpatient, inpatient, pharmacy
    total_amount  REAL,
    approved_amount REAL,     -- may differ from total (partial approvals)
    FOREIGN KEY (patient_id)  REFERENCES patients(patient_id),
    FOREIGN KEY (provider_id) REFERENCES providers(provider_id)
);

CREATE TABLE claim_items (
    item_id       INTEGER PRIMARY KEY,
    claim_id      INTEGER,
    description   TEXT,
    quantity      INTEGER,
    unit_cost     REAL,
    is_flagged    INTEGER DEFAULT 0,  -- 1 = flagged for review
    FOREIGN KEY (claim_id) REFERENCES claims(claim_id)
);
""")

# Seed data
schemes   = ["NHIF", "AAR", "Jubilee", "Britam", "CIC", "Madison"]
regions   = ["Nairobi", "Mombasa", "Kisumu", "Nakuru", "Eldoret"]
genders   = ["Male", "Female"]
p_types   = ["Clinic", "Hospital", "Pharmacy"]
c_types   = ["Outpatient", "Inpatient", "Pharmacy"]
statuses  = ["approved", "approved", "approved", "rejected", "pending"]
items_cat = [
    ("Consultation Fee", 500, 1500),
    ("Blood Test", 800, 3000),
    ("X-Ray", 2000, 6000),
    ("Medication - Antibiotics", 200, 800),
    ("Medication - Painkillers", 100, 400),
    ("Admission Fee", 5000, 20000),
    ("Surgery", 30000, 150000),
    ("Physiotherapy", 1500, 4000),
    ("Dental Checkup", 1000, 3000),
    ("Pharmacy Dispensing", 50, 500),
]

patients  = [(i, f"Patient_{i}", random.randint(18, 80),
              random.choice(genders), random.choice(schemes), random.choice(regions))
             for i in range(1, 301)]

providers = [(i, f"Provider_{i}", random.choice(p_types), random.choice(regions))
             for i in range(1, 51)]

claims     = []
claim_items = []
claim_id   = 1
item_id    = 1

for patient_id in range(1, 301):
    for _ in range(random.randint(1, 8)):
        provider_id     = random.randint(1, 50)
        submission_date = (datetime(2023, 1, 1) + timedelta(days=random.randint(0, 730))).strftime("%Y-%m-%d")
        status          = random.choice(statuses)
        claim_type      = random.choice(c_types)

        # Build items first to compute total
        items      = []
        total      = 0.0
        for _ in range(random.randint(1, 4)):
            desc, low, high = random.choice(items_cat)
            qty      = random.randint(1, 3)
            cost     = round(random.uniform(low, high), 2)
            flagged  = 1 if cost > high * 0.9 else 0  # flag suspiciously high costs
            total   += qty * cost
            items.append((item_id, claim_id, desc, qty, cost, flagged))
            item_id += 1

        total = round(total, 2)

        if status == "approved":
            approved_amount = round(total * random.uniform(0.7, 1.0), 2)  # partial approvals
            approval_date   = (datetime.strptime(submission_date, "%Y-%m-%d") + timedelta(days=random.randint(1, 30))).strftime("%Y-%m-%d")
        elif status == "rejected":
            approved_amount = 0.0
            approval_date   = (datetime.strptime(submission_date, "%Y-%m-%d") + timedelta(days=random.randint(1, 15))).strftime("%Y-%m-%d")
        else:
            approved_amount = None
            approval_date   = None

        claims.append((claim_id, patient_id, provider_id, submission_date,
                        approval_date, status, claim_type, total, approved_amount))
        claim_items.extend(items)
        claim_id += 1

cur.executemany("INSERT INTO patients VALUES (?,?,?,?,?,?)", patients)
cur.executemany("INSERT INTO providers VALUES (?,?,?,?)", providers)
cur.executemany("INSERT INTO claims VALUES (?,?,?,?,?,?,?,?,?)", claims)
cur.executemany("INSERT INTO claim_items VALUES (?,?,?,?,?,?)", claim_items)

conn.commit()
conn.close()
print(f"✅ claims.db created — {claim_id-1} claims, {item_id-1} items, 300 patients, 50 providers")
