-- PolicySync — Amazon Athena External Table: Quarantined (Rejected) Policies
-- Source S3 Location: s3://policysync-hackathon-2026-satish/quarantine/
-- Partition Layout:   region=England|Scotland|Wales/part-00000.parquet
-- Compression:        Snappy (Parquet)
--
-- Schema verified directly against live S3 Parquet files (15 data columns + 1 partition column).
-- Athena compatibility note: processed_at and ingestion_timestamp are stored as
-- timestamp[us, tz=UTC] (Parquet INT64 UTC microseconds), supported natively in Athena Engine v3.

CREATE EXTERNAL TABLE IF NOT EXISTS policysync_db.policies_quarantine (
    policy_id            STRING         COMMENT 'Raw/trimmed policy ID if present, NULL when missing (R001)',
    error_code           STRING         COMMENT 'Primary validation rule ID that caused rejection',
    error_codes          ARRAY<STRING>  COMMENT 'All critical validation rule IDs failed by the row',
    quarantine_reason    STRING         COMMENT 'Alias of primary rejection rule ID',
    quarantine_reasons   ARRAY<STRING>  COMMENT 'Alias of all critical rejection rule IDs',
    error_messages       ARRAY<STRING>  COMMENT 'Human-readable validation failure messages',
    warning_codes        ARRAY<STRING>  COMMENT 'Non-blocking warning rule IDs triggered on the row',
    original_record_json STRING         COMMENT 'Lossless JSON snapshot of original raw CSV row',
    source_region        STRING         COMMENT 'Source region lineage column matching partition key',
    source_file          STRING         COMMENT 'Full source file URI/path at ETL execution time',
    source_filename      STRING         COMMENT 'Original CSV filename (e.g., England_Policies.csv)',
    source_record_number BIGINT         COMMENT '1-indexed data row number in original CSV (excl. header)',
    batch_id             STRING         COMMENT 'Deterministic regional batch ID from region + SHA-256',
    processed_at         TIMESTAMP      COMMENT 'UTC timestamp when ETL processed the record',
    ingestion_timestamp  TIMESTAMP      COMMENT 'UTC ingestion lineage timestamp'
)
COMMENT 'Quarantined PolicySync records with rejection reasons and original raw JSON'
PARTITIONED BY (
    region               STRING         COMMENT 'Hive partition key (England, Scotland, Wales)'
)
STORED AS PARQUET
LOCATION 's3://policysync-hackathon-2026-satish/quarantine/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'classification' = 'parquet',
    'projection.enabled' = 'true',
    'projection.region.type' = 'enum',
    'projection.region.values' = 'England,Scotland,Wales',
    'storage.location.template' = 's3://policysync-hackathon-2026-satish/quarantine/region=${region}/'
);

-- If Partition Projection is disabled in your environment, register partitions manually with:
-- MSCK REPAIR TABLE policysync_db.policies_quarantine;
