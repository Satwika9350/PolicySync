-- PolicySync — Policy Validation & Quarantine Analysis (Amazon Athena v3 / Trino SQL)
-- Uses tables: policysync_db.policies_quarantine, policysync_db.policies_processed

-- 1. Validation failures by individual error code (UNNEST handles multi-error rows accurately)
SELECT
    err_code AS error_code,
    COUNT(*) AS failure_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_all_failures
FROM policysync_db.policies_quarantine
CROSS JOIN UNNEST(error_codes) AS t(err_code)
GROUP BY err_code
ORDER BY failure_count DESC, error_code;

-- 2. Validation failures by region and error code
SELECT
    q.region,
    err_code AS error_code,
    COUNT(*) AS failure_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY q.region), 2) AS pct_of_region_failures
FROM policysync_db.policies_quarantine q
CROSS JOIN UNNEST(q.error_codes) AS t(err_code)
GROUP BY q.region, err_code
ORDER BY q.region, failure_count DESC, error_code;

-- 3. Primary rejection reason summary and multi-error row count
SELECT
    region,
    error_code AS primary_error_code,
    COUNT(*) AS quarantined_rows,
    SUM(CASE WHEN CARDINALITY(error_codes) > 1 THEN 1 ELSE 0 END) AS multi_error_rows
FROM policysync_db.policies_quarantine
GROUP BY region, error_code
ORDER BY region, quarantined_rows DESC;

-- 4. Valid vs rejected percentage by region (data quality scorecard)
WITH totals AS (
    SELECT region, 'VALID' AS record_status, COUNT(*) AS row_count
    FROM policysync_db.policies_processed
    GROUP BY region
    UNION ALL
    SELECT region, 'REJECTED' AS record_status, COUNT(*) AS row_count
    FROM policysync_db.policies_quarantine
    GROUP BY region
)
SELECT
    region,
    SUM(CASE WHEN record_status = 'VALID' THEN row_count ELSE 0 END) AS valid_count,
    SUM(CASE WHEN record_status = 'REJECTED' THEN row_count ELSE 0 END) AS rejected_count,
    SUM(row_count) AS total_count,
    ROUND(100.0 * SUM(CASE WHEN record_status = 'VALID' THEN row_count ELSE 0 END) / NULLIF(SUM(row_count), 0), 2) AS valid_pct,
    ROUND(100.0 * SUM(CASE WHEN record_status = 'REJECTED' THEN row_count ELSE 0 END) / NULLIF(SUM(row_count), 0), 2) AS rejected_pct
FROM totals
GROUP BY region
ORDER BY region;

-- 5. Batch lineage reconciliation (source file & batch ID counts)
SELECT
    region,
    batch_id,
    source_filename,
    'PROCESSED' AS dataset_layer,
    COUNT(*) AS record_count,
    MIN(source_record_number) AS min_row_num,
    MAX(source_record_number) AS max_row_num
FROM policysync_db.policies_processed
GROUP BY region, batch_id, source_filename
UNION ALL
SELECT
    region,
    batch_id,
    source_filename,
    'QUARANTINE' AS dataset_layer,
    COUNT(*) AS record_count,
    MIN(source_record_number) AS min_row_num,
    MAX(source_record_number) AS max_row_num
FROM policysync_db.policies_quarantine
GROUP BY region, batch_id, source_filename
ORDER BY region, dataset_layer;

-- 6. Sample rejected records with error details and original JSON snapshot
SELECT
    region,
    source_filename,
    source_record_number,
    policy_id,
    error_code,
    error_codes,
    error_messages,
    warning_codes,
    original_record_json
FROM policysync_db.policies_quarantine
ORDER BY region, source_record_number
LIMIT 50;
