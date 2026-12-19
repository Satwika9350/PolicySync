-- PolicySync — Amazon Athena Database Creation
-- Engine: Amazon Athena v3 (Trino-based) / AWS Glue Data Catalog
-- Region: ap-south-1
-- S3 Bucket: s3://policysync-hackathon-2026-satish/

CREATE DATABASE IF NOT EXISTS policysync_db
COMMENT 'PolicySync regional policy analytics database backed by Snappy Parquet files in Amazon S3'
LOCATION 's3://policysync-hackathon-2026-satish/';
