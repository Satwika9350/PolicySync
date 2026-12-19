# PolicySync — Business Insights & Data Quality Report

**Batch ID:** `batch_eng_sco_wal_03cdaa9d2896`  
**Generated At (UTC):** `2026-12-19T09:49:15.064130+00:00`  
**Audit Reconciliation:** **PASS** — All Parquet totals match the audit summary exactly.

---

## 1. Executive Data Quality KPIs

| KPI | Value |
| --- | ---: |
| Total Input Records (Valid + Quarantined) | 30,000 |
| Valid Records (`processed/`) | 27,000 |
| Quarantined Records (`quarantine/`) | 3,000 |
| Validation Pass Rate | 90.00% |
| Rejection Rate | 10.00% |
| Multi-Error Quarantined Rows | 0 |
| Distinct Valid Policy IDs | 27,000 |
| Total Valid Premium Volume (GBP) | £42,557,393.03 |
| Average Valid Premium (GBP) | £1,576.20 |

### Key Findings
- **Highest premium region:** **Wales** (£14,310,714.18 total valid premium).
- **Most common valid policy type:** **Landlord** (2,772 policies).
- **Top validation failure rule:** `R008_NUMERIC_PREMIUM` (600 failures, 20.00%).
- **Commencement timeline:** `2021-01` to `2026-06` (66 months); peak month `2025-07` (456 policies, £843,230.81).
- **Scotland auto-renewal rate:** **55.67%** (5,010 true / 3,990 false across 9,000 valid policies).

---

## 2. Regional Policy Distribution

| region | valid_policies | quarantined_policies | total_records | valid_pct | rejected_pct | share_of_valid_pct | share_of_total_pct |
| --- | --- | --- | --- | --- | --- | --- | --- |
| England | 9,000 | 1,000 | 10,000 | 90.00 | 10.00 | 33.33 | 33.33 |
| Scotland | 9,000 | 1,000 | 10,000 | 90.00 | 10.00 | 33.33 | 33.33 |
| Wales | 9,000 | 1,000 | 10,000 | 90.00 | 10.00 | 33.33 | 33.33 |

---

## 3. Premium Summary by Region (GBP)

| region | valid_policies | total_premium | avg_premium | median_premium | min_premium | max_premium | stddev_premium | share_of_total_premium_pct |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Wales | 9,000 | 14,310,714.18 | 1,590.08 | 919.86 | 45.06 | 12,481.54 | 2,127.06 | 33.63 |
| Scotland | 9,000 | 14,245,411.36 | 1,582.82 | 921.98 | 45.14 | 12,475.11 | 2,143.31 | 33.47 |
| England | 9,000 | 14,001,267.49 | 1,555.70 | 917.46 | 45.30 | 12,490.01 | 2,101.68 | 32.90 |
| TOTAL | 27,000 | 42,557,393.03 | 1,576.20 | 919.54 | 45.06 | 12,490.01 | 2,124.06 | 100.00 |

---

## 4. Policy Type Distribution (Overall)

| policy_type | policy_count | pct_of_valid | total_premium | avg_premium |
| --- | --- | --- | --- | --- |
| Landlord | 2,772 | 10.27 | 3,771,485.23 | 1,360.56 |
| Pet | 2,757 | 10.21 | 1,501,895.05 | 544.76 |
| Travel | 2,727 | 10.10 | 644,658.32 | 236.40 |
| Home | 2,718 | 10.07 | 2,782,569.68 | 1,023.76 |
| Contents | 2,714 | 10.05 | 1,064,798.45 | 392.34 |
| Life | 2,707 | 10.03 | 2,495,533.89 | 921.88 |
| Motor | 2,686 | 9.95 | 4,399,073.49 | 1,637.78 |
| Commercial | 2,648 | 9.81 | 17,961,681.04 | 6,783.11 |
| Health | 2,637 | 9.77 | 5,330,554.94 | 2,021.45 |
| Building | 2,634 | 9.76 | 2,605,142.94 | 989.04 |

---

## 5. Policy Status Distribution (Overall)

| status | policy_count | pct_of_valid | total_premium | avg_premium |
| --- | --- | --- | --- | --- |
| Active | 16,078 | 59.55 | 25,095,110.12 | 1,560.84 |
| Expired | 4,921 | 18.23 | 7,855,095.59 | 1,596.24 |
| Cancelled | 2,779 | 10.29 | 4,392,889.29 | 1,580.74 |
| Pending | 1,872 | 6.93 | 3,034,501.34 | 1,620.99 |
| Lapsed | 1,350 | 5.00 | 2,179,796.69 | 1,614.66 |

---

## 6. Validation Error Frequency (Quarantine)

| error_code | failure_count | pct_of_failures | pct_of_input_records |
| --- | --- | --- | --- |
| R008_NUMERIC_PREMIUM | 600 | 20.00 | 2.00 |
| R009_POSITIVE_PREMIUM | 600 | 20.00 | 2.00 |
| R001_REQUIRED_POLICY_ID | 450 | 15.00 | 1.50 |
| R011_VALID_START_DATE | 330 | 11.00 | 1.10 |
| R003_DUPLICATE_POLICY_ID | 300 | 10.00 | 1.00 |
| R004_REQUIRED_CUSTOMER_NAME | 300 | 10.00 | 1.00 |
| R007_REQUIRED_PREMIUM | 300 | 10.00 | 1.00 |
| R013_DATE_ORDER | 120 | 4.00 | 0.40 |

---

## 7. Monthly Policy Commencement Trends (Top 10 by Volume)

| commencement_month | policy_count | total_premium | avg_premium |
| --- | --- | --- | --- |
| 2025-07 | 456 | 843,230.81 | 1,849.19 |
| 2025-03 | 452 | 696,256.78 | 1,540.39 |
| 2024-03 | 449 | 622,294.82 | 1,385.96 |
| 2021-08 | 447 | 706,398.40 | 1,580.31 |
| 2025-08 | 445 | 671,670.37 | 1,509.37 |
| 2021-02 | 444 | 744,062.10 | 1,675.82 |
| 2023-05 | 437 | 650,123.25 | 1,487.70 |
| 2025-10 | 437 | 707,766.56 | 1,619.60 |
| 2023-07 | 436 | 634,216.85 | 1,454.63 |
| 2024-10 | 436 | 704,553.38 | 1,615.95 |

_Full monthly series (overall and by region) is saved in `monthly_commencement_trends.csv` and `monthly_trends_by_region.csv`._

---

## 8. Reconciliation Check vs Audit Summary

| Region | Parquet Valid | Parquet Quarantined | Parquet Total | Audit Total | Matches |
| --- | ---: | ---: | ---: | ---: | --- |
| England | 9,000 | 1,000 | 10,000 | 10,000 | Yes |
| Scotland | 9,000 | 1,000 | 10,000 | 10,000 | Yes |
| Wales | 9,000 | 1,000 | 10,000 | 10,000 | Yes |
| **TOTAL** | **27,000** | **3,000** | **30,000** | **30,000** | **Yes** |

No discrepancies found between Parquet outputs and the audit summary.

---

## 9. Generated Analytics Files

- `regional_policy_distribution.csv`
- `premium_by_region.csv`
- `policy_type_distribution.csv`
- `policy_type_by_region.csv`
- `policy_status_distribution.csv`
- `policy_status_by_region.csv`
- `validation_error_frequency.csv`
- `validation_errors_by_region.csv`
- `monthly_commencement_trends.csv`
- `monthly_trends_by_region.csv`
- `business_analytics_summary.json`
- `business_insights_report.md`
