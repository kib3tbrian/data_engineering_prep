"""
Claims Analytics Runner
Run: python run_queries.py
"""
import sqlite3
import pandas as pd

conn = sqlite3.connect("claims.db")

def run(title, sql):
    print(f"\n{'='*65}")
    print(f"  {title}")
    print('='*65)
    df = pd.read_sql_query(sql, conn)
    print(df.to_string(index=False))

run("Q1: Claims Summary by Status", """
    SELECT status, COUNT(*) AS claim_count,
           ROUND(SUM(total_amount),2) AS total_submitted,
           ROUND(SUM(approved_amount),2) AS total_approved,
           ROUND(AVG(total_amount),2) AS avg_claim_value
    FROM claims GROUP BY status ORDER BY claim_count DESC
""")

run("Q2: Claims by Insurance Scheme", """
    SELECT p.scheme, COUNT(c.claim_id) AS total_claims,
           ROUND(SUM(c.total_amount),2) AS total_submitted,
           ROUND(SUM(c.approved_amount),2) AS total_approved,
           ROUND(AVG(c.total_amount),2) AS avg_claim
    FROM claims c JOIN patients p ON c.patient_id = p.patient_id
    GROUP BY p.scheme ORDER BY total_submitted DESC
""")

run("Q3: Monthly Claims Trend", """
    SELECT STRFTIME('%Y-%m', submission_date) AS month,
           COUNT(*) AS claims_submitted,
           COUNT(CASE WHEN status='approved' THEN 1 END) AS approved,
           COUNT(CASE WHEN status='rejected' THEN 1 END) AS rejected,
           ROUND(SUM(total_amount),2) AS total_value
    FROM claims GROUP BY month ORDER BY month
""")

run("Q4: Running Total of Approved Claims", """
    WITH monthly AS (
        SELECT STRFTIME('%Y-%m', submission_date) AS month,
               ROUND(SUM(approved_amount),2) AS monthly_approved
        FROM claims WHERE status='approved' GROUP BY month
    )
    SELECT month, monthly_approved,
           ROUND(SUM(monthly_approved) OVER (ORDER BY month ROWS UNBOUNDED PRECEDING),2) AS cumulative
    FROM monthly
""")

run("Q5: Provider Approval Rates (Ranked)", """
    WITH provider_stats AS (
        SELECT pr.name AS provider_name, pr.type,
               COUNT(c.claim_id) AS total_claims,
               COUNT(CASE WHEN c.status='approved' THEN 1 END) AS approved,
               COUNT(CASE WHEN c.status='rejected' THEN 1 END) AS rejected,
               ROUND(COUNT(CASE WHEN c.status='approved' THEN 1 END)*100.0/COUNT(c.claim_id),1) AS approval_rate_pct
        FROM providers pr JOIN claims c ON pr.provider_id = c.provider_id
        GROUP BY pr.provider_id, pr.name, pr.type HAVING total_claims >= 5
    )
    SELECT provider_name, type, total_claims, approved, rejected, approval_rate_pct,
           RANK() OVER (ORDER BY approval_rate_pct DESC) AS rank
    FROM provider_stats ORDER BY approval_rate_pct DESC LIMIT 10
""")

run("Q6: Average Processing Time by Claim Type", """
    SELECT claim_type, COUNT(*) AS total_approved,
           ROUND(AVG(JULIANDAY(approval_date)-JULIANDAY(submission_date)),1) AS avg_days,
           ROUND(MIN(JULIANDAY(approval_date)-JULIANDAY(submission_date)),1) AS min_days,
           ROUND(MAX(JULIANDAY(approval_date)-JULIANDAY(submission_date)),1) AS max_days
    FROM claims WHERE status='approved'
    GROUP BY claim_type ORDER BY avg_days DESC
""")

run("Q7: Month-over-Month Rejection Rate Change", """
    WITH monthly_rates AS (
        SELECT STRFTIME('%Y-%m', submission_date) AS month, COUNT(*) AS total,
               COUNT(CASE WHEN status='rejected' THEN 1 END) AS rejected,
               ROUND(COUNT(CASE WHEN status='rejected' THEN 1 END)*100.0/COUNT(*),2) AS rejection_rate
        FROM claims GROUP BY month
    )
    SELECT month, total, rejected, rejection_rate,
           LAG(rejection_rate) OVER (ORDER BY month) AS prev_month_rate,
           ROUND(rejection_rate - LAG(rejection_rate) OVER (ORDER BY month),2) AS rate_change
    FROM monthly_rates ORDER BY month
""")

run("Q8: High-Cost Flagged Items by Provider (Fraud Signal)", """
    WITH flagged AS (
        SELECT pr.name AS provider_name, pr.type,
               COUNT(ci.item_id) AS total_items,
               SUM(ci.is_flagged) AS flagged_items,
               ROUND(SUM(ci.is_flagged)*100.0/COUNT(ci.item_id),1) AS flag_rate_pct,
               ROUND(SUM(ci.quantity * ci.unit_cost),2) AS total_billed
        FROM claim_items ci
        JOIN claims c ON ci.claim_id = c.claim_id
        JOIN providers pr ON c.provider_id = pr.provider_id
        GROUP BY pr.provider_id, pr.name, pr.type HAVING total_items >= 10
    )
    SELECT * FROM flagged ORDER BY flag_rate_pct DESC LIMIT 10
""")

run("Q9: High-Frequency Claimants (Outlier Detection)", """
    WITH patient_stats AS (
        SELECT p.patient_id, p.name, p.scheme, p.region,
               COUNT(c.claim_id) AS total_claims,
               ROUND(SUM(c.total_amount),2) AS total_claimed
        FROM patients p JOIN claims c ON p.patient_id = c.patient_id
        GROUP BY p.patient_id
    )
    SELECT patient_id, name, scheme, region, total_claims, total_claimed
    FROM patient_stats
    WHERE total_claims > (SELECT AVG(total_claims)*2 FROM patient_stats)
    ORDER BY total_claims DESC LIMIT 10
""")

run("Q10: Payout Ratio by Scheme", """
    SELECT p.scheme,
           ROUND(SUM(c.total_amount),2) AS total_submitted,
           ROUND(SUM(c.approved_amount),2) AS total_approved,
           ROUND(SUM(c.approved_amount)/SUM(c.total_amount)*100,1) AS payout_ratio_pct,
           ROUND(SUM(c.total_amount)-SUM(c.approved_amount),2) AS total_deducted
    FROM claims c JOIN patients p ON c.patient_id = p.patient_id
    WHERE c.status='approved'
    GROUP BY p.scheme ORDER BY payout_ratio_pct DESC
""")

conn.close()
print("\n✅ All queries complete!")
