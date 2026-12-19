# PolicySync — AWS Glue Job Configuration Guide

This guide provides the exact configuration to create and run the PolicySync PySpark ETL job in AWS Glue without modifying raw datasets or hardcoding credentials.

> **Important:** This guide does not create any AWS resources automatically. Run these commands or Console steps only when you are ready to deploy.

---

## 1. Environment & S3 Paths

| Setting | Value |
| --- | --- |
| AWS Account Region | `ap-south-1` (Asia Pacific - Mumbai) |
| AWS CLI Profile | `policysync` |
| S3 Bucket | `policysync-hackathon-2026-satish` |
| Raw CSV Prefix (existing) | `s3://policysync-hackathon-2026-satish/raw/` |
| Metadata Config Prefix (existing) | `s3://policysync-hackathon-2026-satish/config/` |
| Script Upload Path | `s3://policysync-hackathon-2026-satish/scripts/policysync_etl.py` |
| Temp Dir | `s3://policysync-hackathon-2026-satish/temp/` |
| Processed Output (Parquet) | `s3://policysync-hackathon-2026-satish/processed/` (partitioned by `region=...`) |
| Quarantine Output (Parquet) | `s3://policysync-hackathon-2026-satish/quarantine/` (partitioned by `region=...`) |
| Audit Summary Output (JSON) | `s3://policysync-hackathon-2026-satish/audit/batch_id=<batch_id>/processing_summary.json` |

### Existing Uploaded Inputs (verified)
- `raw/England_Policies.csv`, `raw/Scotland_Policies.csv`, `raw/Wales_Policies.csv`
- `config/allowed_values.json`, `config/canonical_schema.json`, `config/date_formats.json`, `config/field_requirements.json`, `config/regional_mappings.json`, `config/validation_rules.json`

---

## 2. IAM Role Requirements (Least Privilege)

Create an IAM role (e.g., `PolicySyncGlueExecutionRole`) trusted by `glue.amazonaws.com` with:

1. Managed policy: `AWSGlueServiceRole`
2. Inline S3 policy scoped to `policysync-hackathon-2026-satish`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucket",
      "Effect": "Allow",
      "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::policysync-hackathon-2026-satish"
    },
    {
      "Sid": "ReadInputsAndScripts",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::policysync-hackathon-2026-satish/raw/*",
        "arn:aws:s3:::policysync-hackathon-2026-satish/config/*",
        "arn:aws:s3:::policysync-hackathon-2026-satish/scripts/*"
      ]
    },
    {
      "Sid": "WriteOutputsAndTemp",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::policysync-hackathon-2026-satish/processed/*",
        "arn:aws:s3:::policysync-hackathon-2026-satish/quarantine/*",
        "arn:aws:s3:::policysync-hackathon-2026-satish/audit/*",
        "arn:aws:s3:::policysync-hackathon-2026-satish/temp/*"
      ]
    }
  ]
}
```

---

## 3. Recommended AWS Glue Job Settings

| Parameter | Value | Notes |
| --- | --- | --- |
| **Job Name** | `policysync-regional-etl` | Standard name used by future Lambda trigger |
| **Type** | `Spark` (`glueetl`) | PySpark ETL job |
| **Glue Version** | `Glue 4.0` or `Glue 5.0` | Compatible with both (Spark 3.3 / 3.5); `4.0` is widely supported in `ap-south-1`, `5.0` is newer |
| **Language** | `Python 3` | Pure stdlib + PySpark + Glue + boto3 (no extra pip dependencies needed) |
| **Worker Type** | `G.1X` | 4 vCPU, 16 GB RAM per worker |
| **Number of Workers** | `2` | Minimum valid DPUs; more than sufficient for 30,000 CSV records (~2.8 MB) |
| **Max Concurrency** | `1` | Prevents overlapping writes to the same `region=` partitions |
| **Job Timeout** | `15` minutes | Typical run time is ~1–2 minutes including cluster startup |
| **Max Retries** | `0` (dev/hackathon) / `1` (prod) | Safe to retry because dynamic partition overwrite is idempotent |
| **Script Location** | `s3://policysync-hackathon-2026-satish/scripts/policysync_etl.py` | Single self-contained file; no `--extra-py-files` needed |
| **Temporary Path** | `s3://policysync-hackathon-2026-satish/temp/` | Required by Glue |
| **Continuous Logging** | Enabled | Logs appear in CloudWatch under `/aws-glue/jobs/output` |
| **Job Bookmarks** | Disabled | Script reads full regional CSVs and dynamically overwrites `region=` partitions |

---

## 4. Job Parameters (Default Arguments)

| Argument | Default Value | Required? | Purpose |
| --- | --- | --- | --- |
| `--JOB_NAME` | `policysync-regional-etl` | Auto-set by Glue | Glue job identifier |
| `--S3_BUCKET` | `policysync-hackathon-2026-satish` | Recommended | Target S3 bucket |
| `--AWS_REGION` | `ap-south-1` | Recommended | AWS region for `boto3` S3 client |
| `--RAW_PREFIX` | `raw/` | Optional | S3 prefix containing regional CSV files |
| `--CONFIG_PREFIX` | `config/` | Optional | S3 prefix containing the 6 JSON metadata files |
| `--PROCESSED_PREFIX` | `processed/` | Optional | S3 prefix for valid Parquet output |
| `--QUARANTINE_PREFIX` | `quarantine/` | Optional | S3 prefix for rejected Parquet output |
| `--AUDIT_PREFIX` | `audit/` | Optional | S3 prefix for JSON processing summary |
| `--BATCH_ID` | *(empty → auto-generated)* | Optional | Custom run ID (e.g., passed later by Lambda) |
| `--TARGET_REGIONS` | *(empty → all 3 regions)* | Optional | Comma-separated subset (e.g., `England` for single-file Lambda runs) |
| `--enable-metrics` | `true` | Recommended | CloudWatch Glue job metrics |
| `--enable-continuous-cloudwatch-log` | `true` | Recommended | Live stdout/stderr logging |
| `--job-language` | `python` | Required | Glue runtime language |
| `--TempDir` | `s3://policysync-hackathon-2026-satish/temp/` | Required | Glue scratch storage |

> **Note on duplicate detection:** When `--TARGET_REGIONS` is empty (default batch mode across all 3 regions), `R003_DUPLICATE_POLICY_ID` runs across all combined records. When `--TARGET_REGIONS` specifies a single region (e.g., from a Lambda S3-upload trigger), dynamic partition overwrite updates only that `region=` partition without touching other regions.

---

## 5. Step-by-Step Deployment & Execution Commands

### Step 1: Upload the ETL script to S3
```powershell
aws s3 cp glue/policysync_etl.py `
  s3://policysync-hackathon-2026-satish/scripts/policysync_etl.py `
  --profile policysync `
  --region ap-south-1
```

### Step 2: Create the Glue job (replace `<ACCOUNT_ID>` with your AWS account ID)
```powershell
aws glue create-job `
  --name policysync-regional-etl `
  --role arn:aws:iam::<ACCOUNT_ID>:role/PolicySyncGlueExecutionRole `
  --glue-version "4.0" `
  --worker-type "G.1X" `
  --number-of-workers 2 `
  --timeout 15 `
  --max-retries 0 `
  --execution-property MaxConcurrentRuns=1 `
  --command Name=glueetl,ScriptLocation=s3://policysync-hackathon-2026-satish/scripts/policysync_etl.py,PythonVersion=3 `
  --default-arguments '{
    "--job-language":"python",
    "--enable-metrics":"true",
    "--enable-continuous-cloudwatch-log":"true",
    "--TempDir":"s3://policysync-hackathon-2026-satish/temp/",
    "--S3_BUCKET":"policysync-hackathon-2026-satish",
    "--AWS_REGION":"ap-south-1",
    "--RAW_PREFIX":"raw/",
    "--CONFIG_PREFIX":"config/",
    "--PROCESSED_PREFIX":"processed/",
    "--QUARANTINE_PREFIX":"quarantine/",
    "--AUDIT_PREFIX":"audit/"
  }' `
  --profile policysync `
  --region ap-south-1
```
*(To use Glue 5.0 instead, set `--glue-version "5.0"`.)*

### Step 3: Run the Glue job (all 3 regions)
```powershell
aws glue start-job-run `
  --job-name policysync-regional-etl `
  --profile policysync `
  --region ap-south-1
```

Optional single-region run (useful for testing the future Lambda pattern):
```powershell
aws glue start-job-run `
  --job-name policysync-regional-etl `
  --arguments '{"--TARGET_REGIONS":"England","--BATCH_ID":"test_england_001"}' `
  --profile policysync `
  --region ap-south-1
```

### Step 4: Monitor status and inspect outputs
```powershell
# Replace <RUN_ID> with the JobRunId returned by start-job-run
aws glue get-job-run `
  --job-name policysync-regional-etl `
  --run-id <RUN_ID> `
  --profile policysync `
  --region ap-south-1

# Verify processed, quarantine, and audit outputs in S3
aws s3 ls s3://policysync-hackathon-2026-satish/processed/ --recursive --profile policysync
aws s3 ls s3://policysync-hackathon-2026-satish/quarantine/ --recursive --profile policysync
aws s3 ls s3://policysync-hackathon-2026-satish/audit/ --recursive --profile policysync
```

---

## 6. Expected Output Schemas

### `processed/` (Parquet, Snappy, partitioned by `region`)
`policy_id`, `customer_id`, `customer_name`, `policy_type`, `premium_amount` (`decimal(12,2)`), `currency`, `start_date` (`date`), `end_date` (`date`), `status`, `postcode`, `city`, `broker_code`, `renewal_flag` (`boolean`), `source_file`, `source_filename`, `source_record_number` (`bigint`), `batch_id`, `ingestion_timestamp` (`timestamp`), plus partition column `region`.

### `quarantine/` (Parquet, Snappy, partitioned by `region`)
`policy_id`, `error_code`, `error_codes` (`array<string>`), `quarantine_reason`, `quarantine_reasons` (`array<string>`), `error_messages` (`array<string>`), `warning_codes` (`array<string>`), `original_record_json` (`string`, preserving null/empty fields), `source_file`, `source_filename`, `source_record_number` (`bigint`), `batch_id`, `ingestion_timestamp` (`timestamp`), plus partition column `region`.

### `audit/batch_id=<batch_id>/processing_summary.json`
Contains `batch_id`, `job_name`, `status`, timestamps/duration, S3 paths, config versions, global `totals`, per-region `by_region` metrics, `quarantine_reason_counts`, and `warning_counts`.
