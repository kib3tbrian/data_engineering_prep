-- ============================================================
-- INSURANCE CLAIMS ANALYTICS — Penda Health Style
-- Brian Kibet | Data Engineering Interview Project
-- ============================================================
-- Schema: patients, providers, claims, claim_items
-- Run: python run_queries.py
-- ============================================================


-- ============================================================
-- LEVEL 1: CORE BUSINESS METRICS
-- ============================================================

-- Q1: Overall claims summary by status
SELECT
    status,
    COUNT(*)                              AS claim_count,
    ROUND(SUM(total_amount), 2)           AS total_submitted,
    ROUND(SUM(approved_amount), 2)        AS total_approved,
    ROUND(AVG(total_amount), 2)           AS avg_claim_value
FROM claims
GROUP BY status
ORDER BY claim_count DESC;


-- Q2: Claims volume and value by scheme (insurance provider)
SELECT
    p.scheme,
    COUNT(c.claim_id)                     AS total_claims,
    ROUND(SUM(c.total_amount), 2)         AS total_submitted,
    ROUND(SUM(c.approved_amount), 2)      AS total_approved,
    ROUND(AVG(c.total_amount), 2)         AS avg_claim
FROM claims c
JOIN patients p ON c.patient_id = p.patient_id
GROUP BY p.scheme
ORDER BY total_submitted DESC;


-- Q3: Monthly claims trend (volume + value)
-- This is what Brian built in Power BI — now in SQL
SELECT
    STRFTIME('%Y-%m', submission_date)    AS month,
    COUNT(*)                              AS claims_submitted,
    COUNT(CASE WHEN status='approved' THEN 1 END) AS approved,
    COUNT(CASE WHEN status='rejected' THEN 1 END) AS rejected,
    COUNT(CASE WHEN status='pending'  THEN 1 END) AS pending,
    ROUND(SUM(total_amount), 2)           AS total_value
FROM claims
GROUP BY month
ORDER BY month;


-- ============================================================
-- LEVEL 2: WINDOW FUNCTIONS
-- ============================================================

-- Q4: Running total of approved claims value by month
WITH monthly AS (
    SELECT
        STRFTIME('%Y-%m', submission_date) AS month,
        ROUND(SUM(approved_amount), 2)     AS monthly_approved
    FROM claims
    WHERE status = 'approved'
    GROUP BY month
)
SELECT
    month,
    monthly_approved,
    ROUND(SUM(monthly_approved) OVER (ORDER BY month ROWS UNBOUNDED PRECEDING), 2) AS cumulative_approved
FROM monthly;


-- Q5: Approval rate by provider with rank
-- Key metric: which providers have highest rejection rates?
WITH provider_stats AS (
    SELECT
        pr.provider_id,
        pr.name                                           AS provider_name,
        pr.type,
        COUNT(c.claim_id)                                 AS total_claims,
        COUNT(CASE WHEN c.status='approved' THEN 1 END)   AS approved,
        COUNT(CASE WHEN c.status='rejected' THEN 1 END)   AS rejected,
        ROUND(
            COUNT(CASE WHEN c.status='approved' THEN 1 END) * 100.0 / COUNT(c.claim_id),
        1)                                                AS approval_rate_pct
    FROM providers pr
    JOIN claims c ON pr.provider_id = c.provider_id
    GROUP BY pr.provider_id, pr.name, pr.type
    HAVING total_claims >= 5
)
SELECT
    provider_name,
    type,
    total_claims,
    approved,
    rejected,
    approval_rate_pct,
    RANK() OVER (ORDER BY approval_rate_pct DESC) AS approval_rank
FROM provider_stats
ORDER BY approval_rate_pct DESC
LIMIT 15;


-- Q6: Average processing time (submission → approval) by claim type
-- Business insight: which claim types take longest to process?
SELECT
    claim_type,
    COUNT(*)                              AS total_approved,
    ROUND(AVG(
        JULIANDAY(approval_date) - JULIANDAY(submission_date)
    ), 1)                                 AS avg_processing_days,
    ROUND(MIN(
        JULIANDAY(approval_date) - JULIANDAY(submission_date)
    ), 1)                                 AS min_days,
    ROUND(MAX(
        JULIANDAY(approval_date) - JULIANDAY(submission_date)
    ), 1)                                 AS max_days
FROM claims
WHERE status = 'approved'
GROUP BY claim_type
ORDER BY avg_processing_days DESC;


-- Q7: Month-over-month change in rejection rate
-- Tracks if claims quality is improving over time
WITH monthly_rates AS (
    SELECT
        STRFTIME('%Y-%m', submission_date) AS month,
        COUNT(*)                           AS total,
        COUNT(CASE WHEN status='rejected' THEN 1 END) AS rejected,
        ROUND(COUNT(CASE WHEN status='rejected' THEN 1 END) * 100.0 / COUNT(*), 2) AS rejection_rate
    FROM claims
    GROUP BY month
)
SELECT
    month,
    total,
    rejected,
    rejection_rate,
    LAG(rejection_rate) OVER (ORDER BY month)  AS prev_month_rate,
    ROUND(rejection_rate - LAG(rejection_rate) OVER (ORDER BY month), 2) AS rate_change
FROM monthly_rates
ORDER BY month;


-- ============================================================
-- LEVEL 3: FRAUD / ANOMALY DETECTION
-- (This is what makes you stand out — real DE work)
-- ============================================================

-- Q8: Flagged high-cost items by provider — potential fraud signal
WITH flagged_summary AS (
    SELECT
        pr.name                            AS provider_name,
        pr.type,
        COUNT(ci.item_id)                  AS total_items,
        SUM(ci.is_flagged)                 AS flagged_items,
        ROUND(SUM(ci.is_flagged) * 100.0 / COUNT(ci.item_id), 1) AS flag_rate_pct,
        ROUND(SUM(ci.quantity * ci.unit_cost), 2) AS total_billed
    FROM claim_items ci
    JOIN claims c ON ci.claim_id = c.claim_id
    JOIN providers pr ON c.provider_id = pr.provider_id
    GROUP BY pr.provider_id, pr.name, pr.type
    HAVING total_items >= 10
)
SELECT * FROM flagged_summary
ORDER BY flag_rate_pct DESC
LIMIT 10;


-- Q9: Patients with unusually high claim frequency (outlier detection)
WITH patient_stats AS (
    SELECT
        p.patient_id,
        p.name,
        p.scheme,
        p.region,
        COUNT(c.claim_id)             AS total_claims,
        ROUND(SUM(c.total_amount), 2) AS total_claimed
    FROM patients p
    JOIN claims c ON p.patient_id = c.patient_id
    GROUP BY p.patient_id, p.name, p.scheme, p.region
),
stats AS (
    SELECT
        AVG(total_claims)                  AS avg_claims,
        AVG(total_claims) + 2 * (
            SELECT AVG((total_claims - sub.avg_c) * (total_claims - sub.avg_c))
            FROM patient_stats,
            (SELECT AVG(total_claims) AS avg_c FROM patient_stats) sub
        ) AS threshold  -- simple 2-sigma upper bound
    FROM patient_stats
)
SELECT
    ps.patient_id,
    ps.name,
    ps.scheme,
    ps.region,
    ps.total_claims,
    ps.total_claimed,
    ROUND(s.avg_claims, 1) AS avg_claims_overall
FROM patient_stats ps, stats s
WHERE ps.total_claims > s.avg_claims * 2   -- claiming 2x average
ORDER BY ps.total_claims DESC
LIMIT 10;


-- Q10: Partial approval ratio — how much of submitted value is actually paid out?
SELECT
    p.scheme,
    ROUND(SUM(c.total_amount), 2)                AS total_submitted,
    ROUND(SUM(c.approved_amount), 2)             AS total_approved,
    ROUND(SUM(c.approved_amount) / SUM(c.total_amount) * 100, 1) AS payout_ratio_pct,
    ROUND(SUM(c.total_amount) - SUM(c.approved_amount), 2)       AS total_deducted
FROM claims c
JOIN patients p ON c.patient_id = p.patient_id
WHERE c.status = 'approved'
GROUP BY p.scheme
ORDER BY payout_ratio_pct DESC;
