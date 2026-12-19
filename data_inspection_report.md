# PolicySync — Dataset Inspection Report

**Project:** PolicySync (Intelligent Regional Policy Data Processing System)  
**Target Architecture:** Amazon S3 → AWS Lambda → AWS Glue ETL → S3 Processed/Quarantine → Glue Data Catalog → Amazon Athena → Streamlit Dashboard  
**Source Folder:** `data/` (original files inspected read-only; none modified)

---

## 1. Executive Summary & Row Counts

| Region | Source File | File Size (bytes) | Encoding / Line Endings | Columns | Row Count (excl. header) | Clean Rows (Strict) | Flagged Rows (Strict) | SHA-256 |
| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| England | `England_Policies.csv` | 989,884 | UTF-8 (no BOM) / LF | 10 | 10,000 | 9,000 (90.0%) | 1,000 (10.0%) | `5bd14d5db7df870a250fbfef6a8279f1e30217ad5d7edb0ca1ca58169c8b9990` |
| Scotland | `Scotland_Policies.csv` | 1,048,320 | UTF-8 (no BOM) / LF | 12 | 10,000 | 9,000 (90.0%) | 1,000 (10.0%) | `3b589c7f23e122a538f88f852f1f33fd930e5fd226e42606444f0eee7ca385f1` |
| Wales | `Wales_Policies.csv` | 792,023 | UTF-8 (no BOM) / LF | 8 | 10,000 | 9,000 (90.0%) | 1,000 (10.0%) | `b906bc7776f5a57ad29f6f95c74a5ccaa5a2841ad9705e62836726c64e1b0fb3` |
| **Total** | **3 CSV files** | **2,830,227** | **UTF-8 / LF** | **8–12** | **30,000** | **27,000 (90.0%)** | **3,000 (10.0%)** | — |

Every row across all three files has the exact expected column count matching its header (zero malformed CSV row widths).

---

## 2. Original Column Names & Inferred Types

All columns are stored as raw text in CSV; below are the original column names, inferred raw types, and canonical target mappings.

### England (`England_Policies.csv` — 10 columns)
| # | Original Column | Raw Inferred Type | Canonical Field | Target Type |
| ---: | --- | --- | --- | --- |
| 1 | `PolicyID` | string | `policy_id` | `string` |
| 2 | `CustomerID` | string | `customer_id` | `string` |
| 3 | `CustomerName` | string | `customer_name` | `string` |
| 4 | `PolicyType` | string | `policy_type` | `string` |
| 5 | `Premium` | numeric/currency (string) | `premium_amount` | `decimal(12,2)` |
| 6 | `StartDate` | date-like (string, `DD/MM/YYYY`) | `start_date` | `date` |
| 7 | `EndDate` | date-like (string, `DD/MM/YYYY`) | `end_date` | `date` |
| 8 | `Currency` | string | `currency` | `string` |
| 9 | `Status` | string | `status` | `string` |
| 10 | `Postcode` | string | `postcode` | `string` |

### Scotland (`Scotland_Policies.csv` — 12 columns)
| # | Original Column | Raw Inferred Type | Canonical Field | Target Type |
| ---: | --- | --- | --- | --- |
| 1 | `Customer_Name` | string | `customer_name` | `string` |
| 2 | `Policy_Number` | string | `policy_id` | `string` |
| 3 | `Premium_Amount` | numeric/currency (string) | `premium_amount` | `decimal(12,2)` |
| 4 | `Insurance_Type` | string | `policy_type` | `string` |
| 5 | `Effective_Date` | date-like (string, `YYYY-MM-DD`) | `start_date` | `date` |
| 6 | `City` | string | `city` | `string` |
| 7 | `Expiry_Date` | date-like (string, `YYYY-MM-DD`) | `end_date` | `date` |
| 8 | `Currency_Code` | string | `currency` | `string` |
| 9 | `Policy_Status` | string | `status` | `string` |
| 10 | `Post_Code` | string | `postcode` | `string` |
| 11 | `Broker_Code` | string | `broker_code` | `string` |
| 12 | `Renewal_Flag` | boolean-like (string) | `renewal_flag` | `boolean` |

### Wales (`Wales_Policies.csv` — 8 columns)
| # | Original Column | Raw Inferred Type | Canonical Field | Target Type |
| ---: | --- | --- | --- | --- |
| 1 | `PolicyNo` | string | `policy_id` | `string` |
| 2 | `InsuredName` | string | `customer_name` | `string` |
| 3 | `PolicyCategory` | string | `policy_type` | `string` |
| 4 | `AnnualPremium` | numeric/currency (string) | `premium_amount` | `decimal(12,2)` |
| 5 | `CommencementDate` | date-like (string, `DD-Mon-YYYY`) | `start_date` | `date` |
| 6 | `EndDate` | date-like (string, `DD-Mon-YYYY`) | `end_date` | `date` |
| 7 | `Currency` | string | `currency` | `string` |
| 8 | `PolicyStatus` | string | `status` | `string` |

---

## 3. Regional Schema Differences

| Canonical Field | England | Scotland | Wales | Notes |
| --- | --- | --- | --- | --- |
| `policy_id` | `PolicyID` | `Policy_Number` | `PolicyNo` | Different naming; prefixes `ENG-`, `SCO-`, `WAL-` |
| `customer_id` | `CustomerID` | *(missing)* | *(missing)* | England only |
| `customer_name` | `CustomerName` | `Customer_Name` | `InsuredName` | Different naming |
| `policy_type` | `PolicyType` | `Insurance_Type` | `PolicyCategory` | Different naming |
| `premium_amount` | `Premium` | `Premium_Amount` | `AnnualPremium` | Different naming & currency formatting |
| `start_date` | `StartDate` | `Effective_Date` | `CommencementDate` | Different naming & date format |
| `end_date` | `EndDate` | `Expiry_Date` | `EndDate` | Different naming in Scotland & date format |
| `currency` | `Currency` | `Currency_Code` | `Currency` | Different naming in Scotland |
| `status` | `Status` | `Policy_Status` | `PolicyStatus` | Different naming |
| `postcode` | `Postcode` | `Post_Code` | *(missing)* | England & Scotland only |
| `city` | *(missing)* | `City` | *(missing)* | Scotland only |
| `broker_code` | *(missing)* | `Broker_Code` | *(missing)* | Scotland only |
| `renewal_flag` | *(missing)* | `Renewal_Flag` | *(missing)* | Scotland only |

Key structural differences:
- **Column naming:** England uses PascalCase (`PolicyID`), Scotland uses snake_case with Title words (`Policy_Number`), and Wales uses mixed PascalCase synonyms (`PolicyNo`, `InsuredName`, `PolicyCategory`, `CommencementDate`).
- **Column ordering:** Scotland does not start with the policy ID (`Customer_Name` is first) and places `City` between `Effective_Date` and `Expiry_Date`.
- **Region-specific optional columns:** `CustomerID` exists only in England; `Postcode`/`Post_Code` exists in England and Scotland but not Wales; `City`, `Broker_Code`, and `Renewal_Flag` exist only in Scotland.

---

## 4. Missing Value Counts (Blank/Empty Cells)

Placeholder tokens such as `N/A` and `UNKNOWN` appear inside `Premium` and `StartDate`/`Effective_Date`/`CommencementDate` and are itemized separately in Sections 6–7.

| Canonical Field | England | Scotland | Wales | Total Missing |
| --- | ---: | ---: | ---: | ---: |
| `policy_id` (mandatory) | 150 | 150 | 150 | 450 |
| `customer_name` (mandatory) | 100 | 100 | 100 | 300 |
| `premium_amount` (mandatory) | 100 | 100 | 100 | 300 |
| `policy_type` (mandatory) | 0 | 0 | 0 | 0 |
| `start_date` (mandatory) | 0 | 0 | 0 | 0 |
| `end_date` (mandatory) | 0 | 0 | 0 | 0 |
| `currency` (mandatory) | 0 | 0 | 0 | 0 |
| `status` (mandatory) | 0 | 0 | 0 | 0 |
| `customer_id` (optional, ENG only) | 807 | N/A | N/A | 807 |
| `postcode` (optional, ENG/SCO) | 314 | 306 | N/A | 620 |
| `city` (optional, SCO only) | N/A | 760 | N/A | 760 |
| `broker_code` (optional, SCO only) | N/A | 479 | N/A | 479 |
| `renewal_flag` (optional, SCO only) | N/A | 0 | N/A | 0 |

Zero whitespace-only cells were found in any column across all three files.

---

## 5. Duplicate Records

| Region | Exact Full-Row Duplicates (excess) | Duplicate `policy_id` Keys | Conflicting Duplicates (same ID, diff data) | Unique Non-Empty `policy_id` | Cross-Region ID Overlap |
| --- | ---: | ---: | ---: | ---: | ---: |
| England | 100 | 100 | 0 | 9,750 | 0 |
| Scotland | 100 | 100 | 0 | 9,750 | 0 |
| Wales | 100 | 100 | 0 | 9,750 | 0 |
| **Total** | **300** | **300** | **0** | **29,250** | **0** |

Notes:
- Every duplicate `policy_id` in all three regions is an **exact full-row duplicate** (no conflicting field values), and no blank-`policy_id` rows are duplicated.
- All non-empty `policy_id` values match `^(ENG|SCO|WAL)-\d{7}$` with zero cross-region overlap (`ENG & SCO = 0`, `ENG & WAL = 0`, `SCO & WAL = 0`).
- In England, after removing the 100 exact duplicate rows (9,900 rows, 799 empty `CustomerID`), 48 distinct `CustomerID` values appear twice, representing repeat customers rather than duplicate policies.

---

## 6. Date Formats & Date Quality Observations

| Region | Start / End Columns | Primary Format | Invalid Start Dates | Invalid End Dates | `EndDate < StartDate` | Start Date Range (Valid) | End Date Range (All Parsed) | Duration Range (Days) |
| --- | --- | --- | ---: | ---: | ---: | --- | --- | --- |
| England | `StartDate` / `EndDate` | `DD/MM/YYYY` (`%d/%m/%Y`) | 110 | 0 | 40 | `2021-01-01` to `2026-06-30` | `2020-09-25` to `2028-06-28` | `-362` to `730` |
| Scotland | `Effective_Date` / `Expiry_Date` | `YYYY-MM-DD` (`%Y-%m-%d`) | 110 | 0 | 40 | `2021-01-01` to `2026-06-30` | `2020-07-31` to `2028-06-29` | `-360` to `730` |
| Wales | `CommencementDate` / `EndDate` | `DD-Mon-YYYY` (`%d-%b-%Y`) | 110 | 0 | 40 | `2021-01-01` to `2026-06-30` | `2020-08-28` to `2028-06-26` | `-362` to `730` |

Observations:
- **Strict day/month ordering in England:** Among valid slash-separated dates, 6,064 `StartDate` values and 6,091 `EndDate` values have the first component > 12, and 0 have the second component > 12, confirming `DD/MM/YYYY` unambiguously.
- **Mixed month casing in Wales:** 2,635 `CommencementDate` values and 2,598 `EndDate` values use non-title-case month abbreviations (e.g., `20-MAY-2026`, `08-jun-2026`, `13-mar-2024`, `14-SEP-2025`). ETL parsing must be case-insensitive.
- **Padded whitespace in date strings:**
  - England: 768 `StartDate`, 811 `EndDate`
  - Scotland: 733 `Effective_Date`, 827 `Expiry_Date`
  - Wales: 812 `CommencementDate`, 812 `EndDate`
- **Invalid start date examples (110 per region, 330 total):**
  - England: `32-13-2024` (12), `32/01/2024` (8), `99/99/9999` (8), `29/02/2025` (8), `00/05/2024` (7), `12/00/2024` (7), `31/09/2023` (6), `UNKNOWN` (6), `29/02/2023` (5), `30/02/2024` (5), `31/11/2024` (5), `15/13/2024` (5), `2024/99/99` (5), `15-15-2024` (4), `INVALID_DATE` (4), `DATE_TBD` (3), `2024-XX-01` (3), `NOT-A-DATE` (3), `31/06/2025` (2), `00/00/0000` (2), `31/04/2024` (2).
  - Scotland: `32-13-2024` (11), `2025-02-29` (8), `UNKNOWN` (8), `2024-01-32` (7), `15-15-2024` (7), `2024-04-31` (7), `2024-02-30` (7), `2024-05-00` (6), `2024-11-31` (5), `2024-00-12` (5), `2024/99/99` (5), `INVALID_DATE` (4), `2024-13-15` (4), `00/00/0000` (4), `2023-09-31` (4), `2025-06-31` (4), `2024-XX-01` (4), `2023-02-29` (3), `NOT-A-DATE` (3), `99/99/9999` (3), `DATE_TBD` (1).
  - Wales: `UNKNOWN` (9), `32-Jan-2024` (8), `2024-XX-01` (8), `29-Feb-2023` (8), `29-Feb-2025` (7), `30-Feb-2024` (7), `2024/99/99` (6), `32-13-2024` (6), `00/00/0000` (6), `31-Sep-2023` (6), `99/99/9999` (5), `31-Jun-2025` (5), `15-Foo-2024` (5), `12-Foo-2024` (4), `31-Nov-2024` (4), `NOT-A-DATE` (3), `00-May-2024` (3), `INVALID_DATE` (3), `DATE_TBD` (3), `31-Apr-2024` (3), `15-15-2024` (1).
- **Inverted date ranges (`EndDate < StartDate`):** 40 rows per region (120 total), producing negative durations down to `-362` days. Most valid policies have durations of `365` or `730` days (plus short-term policies such as 7, 14, 30, or 90 days).

---

## 7. Inconsistent Premium Representations

Each region contains **9,500 positive**, **200 negative**, **0 zero**, **200 non-numeric**, and **100 empty** premium values.

### Format Breakdown (all 10,000 rows per region)

| Raw Representation | England | Scotland | Wales | Example |
| --- | ---: | ---: | ---: | --- |
| Plain decimal (no symbol, no comma) | 4,292 | 4,657 | 3,017 | `306.32`, `1039.01`, `-2134.71` |
| `£` symbol, no comma, no space | 2,223 | 797 | 1,738 | `£360.64` |
| Comma-separated (no symbol) | 1,385 | 1,020 | 756 | `1,904.55`, `-1,798.90` |
| `£` symbol, comma, no space | 980 | 708 | 1,560 | `£1,021.05`, `£12,259.91` |
| `GBP` code prefix | 777 | 1,741 | 904 | `GBP 481.46`, `GBP 2,664.62`, `GBP -148.91` |
| `£ ` symbol + space, no comma | 0 | 377 | 887 | `£ 344.71` |
| `£ ` symbol + space, with comma | 0 | 359 | 803 | `£ 2,051.62` |
| Negative `-£` symbol | 43 | 41 | 35 | `-£2,161.05`, `-£218.20` |
| Non-numeric text tokens | 200 | 200 | 200 | `UNKNOWN`, `TBD`, `NOT_SET`, `ERROR`, etc. |
| Empty / missing | 100 | 100 | 100 | `""` |
| **Rows with leading/trailing whitespace** | **813** | **726** | **607** | `" £808.20 "` |

### Non-Numeric Tokens (200 per region, 600 total)
All three regions share the exact same 10 invalid string tokens: `ABC`, `CALL_US`, `ERROR`, `FREE`, `INVALID`, `N/A`, `NOT_SET`, `PENDING`, `TBD`, `UNKNOWN`.
- **England:** `UNKNOWN` (26), `TBD` (25), `NOT_SET` (24), `CALL_US` (22), `FREE` (22), `ERROR` (20), `N/A` (18), `INVALID` (17), `PENDING` (14), `ABC` (12)
- **Scotland:** `NOT_SET` (25), `TBD` (24), `PENDING` (24), `N/A` (23), `FREE` (21), `UNKNOWN` (21), `ABC` (20), `ERROR` (16), `CALL_US` (15), `INVALID` (11)
- **Wales:** `ERROR` (25), `FREE` (24), `NOT_SET` (22), `UNKNOWN` (22), `N/A` (21), `PENDING` (19), `ABC` (18), `INVALID` (17), `CALL_US` (16), `TBD` (16)

### Numeric Ranges
| Region | Positive Min | Positive Max | Positive Mean | Positive Median | Negative Min | Negative Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| England | `45.30` | `12,490.01` | `1,549.97` | `911.44` | `-2,484.10` | `-19.56` |
| Scotland | `45.14` | `12,475.11` | `1,579.54` | `923.48` | `-2,497.05` | `-16.17` |
| Wales | `45.06` | `12,481.54` | `1,594.21` | `928.94` | `-2,471.94` | `-11.55` |

---

## 8. Other Data Quality Observations

- **Policy Type (`policy_type`):** 60 raw variants per region caused by casing (`Title`, `UPPER`, `lower`) and padded whitespace (England: 1,617 padded; Scotland: 1,601; Wales: 1,596). After normalization (`trim` + `title_case`), all 30,000 rows map cleanly to **10 canonical types**: `Building`, `Commercial`, `Contents`, `Health`, `Home`, `Landlord`, `Life`, `Motor`, `Pet`, `Travel`.
- **Policy Status (`status`):** 30 raw variants per region caused by casing and padded whitespace (England: 1,551 padded; Scotland: 1,582; Wales: 1,582). After normalization, all 30,000 rows map cleanly to **5 canonical statuses**: `Active`, `Cancelled`, `Expired`, `Lapsed`, `Pending`.
- **Currency (`currency`):** 5 raw variants per region (`GBP`, `gbp`, `Gbp`, ` GBP `, `GBP `). All 30,000 rows normalize cleanly to `GBP` (England: 1,062 padded; Scotland: 1,106; Wales: 1,087).
- **Customer Name (`customer_name`):** 100 empty per region; heavy casing inconsistency (`Title`, `UPPER`, `lower`) and padded whitespace (England: 1,567; Scotland: 1,614; Wales: 1,579). Zero names contain numeric digits.
- **Postcode (`postcode`, England & Scotland only):** All non-empty postcodes match valid UK postcode formats, but exhibit:
  - England: 314 empty, 923 padded whitespace, 922 missing inner space, 1,220 lowercase.
  - Scotland: 306 empty, 991 padded whitespace, 939 missing inner space, 1,148 lowercase.
- **Scotland `City`:** 760 empty, 1,479 padded whitespace, 42 raw variants mapping to **7 canonical cities**: `Aberdeen`, `Dundee`, `Edinburgh`, `Glasgow`, `Inverness`, `Perth`, `Stirling`.
- **Scotland `Broker_Code`:** 479 empty, 2,452 padded whitespace, 0 lowercase, **12 canonical codes** matching `^BRK-\d{3}$` (`BRK-101`, `BRK-104`, `BRK-112`, `BRK-118`, `BRK-205`, `BRK-214`, `BRK-229`, `BRK-307`, `BRK-319`, `BRK-402`, `BRK-415`, `BRK-508`).
- **Scotland `Renewal_Flag`:** 0 empty, 14 raw variants across 10,000 rows (1,485 padded whitespace) mapping cleanly to boolean:
  - Truthy (`5,564` rows): `True`, `true`, `Y`, ` Y `, `YES`, `Yes`, `1`
  - Falsy (`4,436` rows): `False`, `false`, `N`, ` N `, `NO`, `No`, `0`
- **England `CustomerID`:** 807 empty; all 9,193 non-empty values match `^CUST-ENG-\d{6}$`.

---

## 9. Expected Quarantine Breakdown (Baseline)

Each region has **1,000 strictly non-overlapping critical-issue rows** (zero multi-issue rows observed in the baseline datasets), resulting in an expected **27,000 processed** and **3,000 quarantined** records:

| Quarantine Rule | England | Scotland | Wales | Total |
| --- | ---: | ---: | ---: | ---: |
| `R008_NUMERIC_PREMIUM` (non-numeric text) | 200 | 200 | 200 | 600 |
| `R009_POSITIVE_PREMIUM` (negative premium) | 200 | 200 | 200 | 600 |
| `R001_REQUIRED_POLICY_ID` (missing ID) | 150 | 150 | 150 | 450 |
| `R011_VALID_START_DATE` (invalid date) | 110 | 110 | 110 | 330 |
| `R007_REQUIRED_PREMIUM` (missing premium) | 100 | 100 | 100 | 300 |
| `R004_REQUIRED_CUSTOMER_NAME` (missing name) | 100 | 100 | 100 | 300 |
| `R003_DUPLICATE_POLICY_ID` (duplicate row) | 100 | 100 | 100 | 300 |
| `R013_DATE_ORDER` (`end_date < start_date`) | 40 | 40 | 40 | 120 |
| **Total Quarantined** | **1,000** | **1,000** | **1,000** | **3,000** |
| **Total Processed (Clean)** | **9,000** | **9,000** | **9,000** | **27,000** |

---

## 10. Artifacts Created in This Step

- Project directories: `data/`, `config/`, `glue/`, `lambda/`, `dashboard/`, `sql/`, `tests/`
- Metadata configs:
  - `config/canonical_schema.json`
  - `config/regional_mappings.json`
  - `config/date_formats.json`
  - `config/field_requirements.json`
  - `config/allowed_values.json`
  - `config/validation_rules.json`
- Inspection report: `data_inspection_report.md`
