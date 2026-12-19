# PolicySync – Insurance Data Intelligence Platform

**PolicySync** is an intelligent regional policy data standardization, validation, and analytics platform for UK insurance datasets (**England**, **Scotland**, and **Wales** — 30,000 total policy records).

Because AWS Glue `CreateJob` is restricted on the current AWS account (`283391397703`), the active pipeline runs via a **Python + Pandas + PyArrow + Boto3 ETL** that reuses the metadata-driven pure-Python transformation and validation rules (`R001`–`R017`) originally written for AWS Glue, writes Snappy Parquet outputs partitioned by `region`, uploads outputs to Amazon S3, computes business analytics, and serves an interactive Streamlit dashboard.

---

## Project Structure

```text
PolicySync_Hackathon/
├── data/                       # Original read-only regional CSV datasets (30,000 rows)
├── config/                     # 6 JSON metadata configuration files (schema, mappings, rules)
├── etl/
│   └── policysync_pandas_etl.py  # Active ETL runner (--mode local | s3 | upload)
├── glue/
│   ├── policysync_etl.py       # Shared pure-Python rules (R001-R017) + Glue PySpark script
│   └── job_config.md           # AWS Glue configuration documentation
├── analytics/
│   └── business_analysis.py    # Business analytics & audit reconciliation script
├── dashboard/
│   └── app.py                  # Streamlit dashboard (PolicySync – Insurance Data Intelligence Platform)
├── sql/                        # Amazon Athena v3 DDL & analytics SQL queries
├── tests/                      # 23 unit & integration tests (unittest)
├── output/
│   ├── processed/              # Snappy Parquet valid records partitioned by region=
│   ├── quarantine/             # Snappy Parquet rejected records partitioned by region=
│   ├── audit/                  # batch_id=<id>/processing_summary.json
│   └── analytics/              # Structured CSV/JSON outputs + business_insights_report.md
├── requirements.txt
└── data_inspection_report.md
```

---

## Prerequisites & Setup

1. Python 3.10+ (verified on Python `3.14.11`)
2. Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```
3. *(Optional, for S3 commands)* Configure the AWS CLI profile `policysync` targeting `ap-south-1`.

---

## Execution Guide

### 1. Run Unit & Integration Tests
```powershell
python -m unittest discover -s tests -v
```

### 2. Run the ETL Pipeline (Local Mode)
```powershell
python etl/policysync_pandas_etl.py --mode local
```
Outputs Snappy-compressed Parquet to `output/processed/` and `output/quarantine/` (partitioned by `region=England|Scotland|Wales`) plus `output/audit/batch_id=<batch_id>/processing_summary.json`.

### 3. Upload Local Outputs to S3 (Non-Destructive)
```powershell
python etl/policysync_pandas_etl.py --mode upload --bucket policysync-hackathon-2026-satish --aws-region ap-south-1 --profile policysync
```

### 4. Generate Business Analytics & Insights Report
```powershell
python analytics/business_analysis.py
```
Outputs CSV/JSON metrics and `output/analytics/business_insights_report.md`.

### 5. Launch the Streamlit Dashboard
```powershell
streamlit run dashboard/app.py
```
Then open the local URL printed by Streamlit (typically `http://localhost:8501`).

---

## Dashboard Capabilities
- **Executive KPI Cards:** Total input records, valid policies, quarantined policies, validation pass rate, total premium volume (GBP), and average premium.
- **Regional Analytics:** Policy counts, valid vs quarantined breakdown, and interactive total/average/median premium comparison.
- **Policy Analytics:** Policy type bar chart, status donut chart, premium by policy type, Policy Type × Region heatmap, and Scotland city & auto-renewal insights.
- **Data Quality:** Validation failures by rule ID (`R001`–`R017`), rejection reason table, regional error comparison, and Parquet-vs-audit reconciliation check.
- **Trend Analytics:** Monthly policy commencement volume and premium trends (Combined or By Region) with CSV download.
- **Data Explorer:** Search/filter standardized policies and quarantined records (with raw JSON snapshot), CSV export, and Batch Lineage / Audit JSON viewer.

---

## Notes
- Original CSV datasets in `data/` and S3 `raw/` / `config/` are never modified or deleted.
- Amazon Athena SQL scripts are ready in `sql/` for execution once `athena:*` and `glue:*` Catalog permissions are available.
