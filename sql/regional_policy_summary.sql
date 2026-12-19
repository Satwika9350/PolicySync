-- PolicySync — Regional Policy Summary (Amazon Athena v3 / Trino SQL)
-- Uses tables: policysync_db.policies_processed, policysync_db.policies_quarantine

-- 1. Policies per region: valid vs rejected counts and percentages (+ overall total)
WITH processed_counts AS (
    SELECT
        region,
        COUNT(*) AS valid_policies
    FROM policysync_db.policies_processed
    GROUP BY region
),
quarantine_counts AS (
    SELECT
        region,
        COUNT(*) AS rejected_policies
    FROM policysync_db.policies_quarantine
    GROUP BY region
),
regional AS (
    SELECT
        COALESCE(p.region, q.region) AS region,
        COALESCE(p.valid_policies, 0) AS valid_policies,
        COALESCE(q.rejected_policies, 0) AS rejected_policies
    FROM processed_counts p
    FULL OUTER JOIN quarantine_counts q
        ON p.region = q.region
)
combined AS (
    SELECT
        region,
        valid_policies,
        rejected_policies,
        valid_policies + rejected_policies AS total_records,
        ROUND(100.0 * valid_policies / NULLIF(valid_policies + rejected_policies, 0), 2) AS valid_pct,
        ROUND(100.0 * rejected_policies / NULLIF(valid_policies + rejected_policies, 0), 2) AS rejected_pct
    FROM regional
    UNION ALL
    SELECT
        'TOTAL' AS region,
        SUM(valid_policies) AS valid_policies,
        SUM(rejected_policies) AS rejected_policies,
        SUM(valid_policies + rejected_policies) AS total_records,
        ROUND(100.0 * SUM(valid_policies) / NULLIF(SUM(valid_policies + rejected_policies), 0), 2) AS valid_pct,
        ROUND(100.0 * SUM(rejected_policies) / NULLIF(SUM(valid_policies + rejected_policies), 0), 2) AS rejected_pct
    FROM regional
)
SELECT
    region,
    valid_policies,
    rejected_policies,
    total_records,
    valid_pct,
    rejected_pct
FROM combined
ORDER BY
    CASE WHEN region = 'TOTAL' THEN 1 ELSE 0 END,
    region;

-- 2. Valid policy status distribution by region
SELECT
    region,
    status,
    COUNT(*) AS policy_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY region), 2) AS pct_of_region
FROM policysync_db.policies_processed
GROUP BY region, status
ORDER BY region, policy_count DESC;

-- 3. Policy type distribution overall
SELECT
    policy_type,
    COUNT(*) AS policy_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_all_valid
FROM policysync_db.policies_processed
GROUP BY policy_type
ORDER BY policy_count DESC;

-- 4. Policy type distribution by region
SELECT
    region,
    policy_type,
    COUNT(*) AS policy_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY region), 2) AS pct_of_region
FROM policysync_db.policies_processed
GROUP BY region, policy_type
ORDER BY region, policy_type;

-- 5. Scotland-specific optional attributes summary (city and renewal_flag)
SELECT
    COALESCE(city, '(Unknown)') AS city,
    COUNT(*) AS policy_count,
    SUM(CASE WHEN renewal_flag = TRUE THEN 1 ELSE 0 END) AS renewal_true_count,
    SUM(CASE WHEN renewal_flag = FALSE THEN 1 ELSE 0 END) AS renewal_false_count,
    ROUND(100.0 * SUM(CASE WHEN renewal_flag = TRUE THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS renewal_rate_pct
FROM policysync_db.policies_processed
WHERE region = 'Scotland'
GROUP BY COALESCE(city, '(Unknown)')
ORDER BY policy_count DESC;
