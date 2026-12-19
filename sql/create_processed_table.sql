-- PolicySync — Amazon Athena External Table: Processed (Valid) Policies
-- Source S3 Location: s3://policysync-hackathon-2026-satish/processed/
-- Partition Layout:   region=England|Scotland|Wales/part-00000.parquet
-- Compression:        Snappy (Parquet)
--
-- Schema verified directly against live S3 Parquet files (20 data columns + 1 partition column).
-- Athena compatibility note: processed_at and ingestion_timestamp are stored as
-- timestamp[us, tz=UTC] (Parquet INT64 UTC microseconds), supported natively in Athena Engine v3.

CREATE EXTERNAL TABLE IF NOT EXISTS policysync_db.policies_processed (
    policy_id            STRING         COMMENT 'Unique standardized regional policy ID (ENG-/SCO-/WAL-)',
    customer_id          STRING         COMMENT 'Customer ID (England only, NULL for Scotland/Wales)',
    customer_name        STRING         COMMENT 'Normalized policyholder name (Title Case)',
    policy_type          STRING         COMMENT 'Standardized policy category (10 allowed types)',
    premium_amount       DECIMAL(12,2)  COMMENT 'Validated positive premium amount in GBP',
    currency             STRING         COMMENT 'ISO 4217 currency code (GBP)',
    start_date           DATE           COMMENT 'Policy start/effective/commencement date (ISO YYYY-MM-DD)',
    end_date             DATE           COMMENT 'Policy end/expiry date (ISO YYYY-MM-DD, >= start_date)',
    status               STRING         COMMENT 'Standardized policy status (Active/Cancelled/Expired/Lapsed/Pending)',
    postcode             STRING         COMMENT 'Normalized UK postcode (England/Scotland only, NULL for Wales)',
    city                 STRING         COMMENT 'City (Scotland only, NULL for England/Wales)',
    broker_code          STRING         COMMENT 'Broker code (Scotland only, NULL for England/Wales)',
    renewal_flag         BOOLEAN        COMMENT 'Normalized auto-renewal flag (Scotland only, NULL for England/Wales)',
    source_region        STRING         COMMENT 'Source region lineage column matching partition key',
    source_file          STRING         COMMENT 'Full source file URI/path at ETL execution time',
    source_filename      STRING         COMMENT 'Original CSV filename (e.g., England_Policies.csv)',
    source_record_number BIGINT         COMMENT '1-indexed data row number in original CSV (excl. header)',
    batch_id             STRING         COMMENT 'Deterministic regional batch ID from region + SHA-256',
    processed_at         TIMESTAMP      COMMENT 'UTC timestamp when ETL processed the record',
    ingestion_timestamp  TIMESTAMP      COMMENT 'UTC ingestion lineage timestamp'
)
COMMENT 'Validated canonical PolicySync policies partitioned by region'
PARTITIONED BY (
    region               STRING         COMMENT 'Hive partition key (England, Scotland, Wales)'
)
STORED AS PARQUET
LOCATION 's3://policysync-hackathon-2026-satish/processed/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'classification' = 'parquet',
    'projection.enabled' = 'true',
    'projection.region.type' = 'enum',
    'projection.region.values' = 'England,Scotland,Wales',
    'storage.location.template' = 's3://policysync-hackathon-2026-satish/processed/region=${region}/'
);

-- If Partition Projection is disabled in your environment, register partitions manually with:
-- MSCK REPAIR TABLE policysync_db.policies_processed;
