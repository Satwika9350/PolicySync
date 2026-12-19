-- PolicySync — Premium Analytics (Amazon Athena v3 / Trino SQL)
-- Uses table: policysync_db.policies_processed (validated positive GBP premiums only)

-- 1. Premium summary statistics by region (+ overall total)
SELECT
    region,
    currency,
    COUNT(*) AS valid_policies,
    CAST(SUM(premium_amount) AS DECIMAL(16,2)) AS total_premium,
    CAST(AVG(premium_amount) AS DECIMAL(12,2)) AS avg_premium,
    CAST(APPROX_PERCENTILE(CAST(premium_amount AS DOUBLE), 0.5) AS DECIMAL(12,2)) AS median_premium,
    MIN(premium_amount) AS min_premium,
    MAX(premium_amount) AS max_premium,
    ROUND(STDDEV_SAMP(CAST(premium_amount AS DOUBLE)), 2) AS stddev_premium
FROM policysync_db.policies_processed
GROUP BY region, currency
ORDER BY total_premium DESC;

-- 2. Total and average premium by policy type (overall)
SELECT
    policy_type,
    COUNT(*) AS policy_count,
    CAST(SUM(premium_amount) AS DECIMAL(16,2)) AS total_premium,
    CAST(AVG(premium_amount) AS DECIMAL(12,2)) AS avg_premium,
    ROUND(100.0 * CAST(SUM(premium_amount) AS DOUBLE) / NULLIF(SUM(CAST(SUM(premium_amount) AS DOUBLE)) OVER (), 0), 2) AS pct_of_total_premium
FROM policysync_db.policies_processed
GROUP BY policy_type
ORDER BY total_premium DESC;

-- 3. Premium by region and policy type
SELECT
    region,
    policy_type,
    COUNT(*) AS policy_count,
    CAST(SUM(premium_amount) AS DECIMAL(16,2)) AS total_premium,
    CAST(AVG(premium_amount) AS DECIMAL(12,2)) AS avg_premium,
    MIN(premium_amount) AS min_premium,
    MAX(premium_amount) AS max_premium
FROM policysync_db.policies_processed
GROUP BY region, policy_type
ORDER BY region, total_premium DESC;

-- 4. Premium by region and policy status
SELECT
    region,
    status,
    COUNT(*) AS policy_count,
    CAST(SUM(premium_amount) AS DECIMAL(16,2)) AS total_premium,
    CAST(AVG(premium_amount) AS DECIMAL(12,2)) AS avg_premium
FROM policysync_db.policies_processed
GROUP BY region, status
ORDER BY region, total_premium DESC;

-- 5. Monthly policy commencement trend (policy count & premium volume)
SELECT
    DATE_TRUNC('month', start_date) AS commencement_month,
    region,
    COUNT(*) AS policy_count,
    CAST(SUM(premium_amount) AS DECIMAL(16,2)) AS total_premium,
    CAST(AVG(premium_amount) AS DECIMAL(12,2)) AS avg_premium
FROM policysync_db.policies_processed
GROUP BY DATE_TRUNC('month', start_date), region
ORDER BY commencement_month, region;

-- 6. Top 10 highest-premium valid policies
SELECT
    policy_id,
    region,
    customer_name,
    policy_type,
    status,
    premium_amount,
    currency,
    start_date,
    end_date
FROM policysync_db.policies_processed
ORDER BY premium_amount DESC, policy_id
LIMIT 10;
