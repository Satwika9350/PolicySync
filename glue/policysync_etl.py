"""PolicySync AWS Glue PySpark ETL Job.

Architecture:
    S3 Raw -> Lambda -> AWS Glue -> S3 Processed & Quarantine -> Glue Data Catalog -> Athena -> Streamlit

Compatible with AWS Glue 4.0 (Spark 3.3 / Python 3.10) and AWS Glue 5.0 (Spark 3.5 / Python 3.11).
Does not depend on local-only file paths or hardcoded AWS credentials.

All core normalization, validation, and audit helpers are pure Python (stdlib only) so they
can be unit-tested directly without requiring a local PySpark runtime.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import re
import sys
import uuid
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Dict, List, Optional, Sequence, Tuple

LOGGER = logging.getLogger("policysync.etl")
if not LOGGER.handlers:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
    LOGGER.addHandler(handler)
LOGGER.setLevel(logging.INFO)

DEFAULT_S3_BUCKET = "policysync-hackathon-2026-satish"
DEFAULT_AWS_REGION = "ap-south-1"
DEFAULT_RAW_PREFIX = "raw/"
DEFAULT_CONFIG_PREFIX = "config/"
DEFAULT_PROCESSED_PREFIX = "processed/"
DEFAULT_QUARANTINE_PREFIX = "quarantine/"
DEFAULT_AUDIT_PREFIX = "audit/"

REQUIRED_CONFIG_FILES = {
    "canonical_schema": "canonical_schema.json",
    "regional_mappings": "regional_mappings.json",
    "date_formats": "date_formats.json",
    "field_requirements": "field_requirements.json",
    "allowed_values": "allowed_values.json",
    "validation_rules": "validation_rules.json",
}

MONTH_ABBR_MAP = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}

# Strict numeric pattern after removing currency symbol, GBP code prefix, and whitespace.
_VALID_NUMBER_RE = re.compile(r"^[+-]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?$")
_MAX_DECIMAL_12_2_ABS = Decimal("9999999999.99")
_GBP_PREFIX_RE = re.compile(r"(?i)^GBP\s*")
_LEADING_SIGN_GBP_RE = re.compile(r"^([+-])\s*£\s*")
_GBP_SYMBOL_SIGN_RE = re.compile(r"^£\s*([+-])\s*")
_UK_POSTCODE_FORMAT_DEFAULT = r"^[A-Z]{1,2}\d[A-Z\d]?\s\d[A-Z]{2}$"


# ---------------------------------------------------------------------------
# Path & S3 metadata helpers (pure Python)
# ---------------------------------------------------------------------------


def normalize_prefix(prefix: str) -> str:
    """Normalize an S3 key prefix to have no leading slash and a single trailing slash."""
    cleaned = (prefix or "").strip().strip("/")
    return f"{cleaned}/" if cleaned else ""


def build_s3_uri(bucket: str, key_or_prefix: str) -> str:
    """Build an s3:// URI from a bucket name and key/prefix."""
    clean_bucket = bucket.strip().strip("/")
    clean_key = key_or_prefix.lstrip("/")
    return f"s3://{clean_bucket}/{clean_key}"


def generate_batch_id(now_utc: Optional[dt.datetime] = None) -> str:
    """Generate a unique UTC-based batch identifier."""
    ts = now_utc or dt.datetime.now(dt.timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    return f"batch_{ts.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"


def load_configs_from_s3(
    bucket: str,
    config_prefix: str,
    aws_region: Optional[str] = None,
    s3_client: Any = None,
) -> Dict[str, Dict[str, Any]]:
    """Load all six PolicySync JSON metadata configuration files from S3."""
    if s3_client is None:
        import boto3  # Imported lazily so pure-Python unit tests run without boto3

        s3_client = boto3.client("s3", region_name=aws_region) if aws_region else boto3.client("s3")

    prefix = normalize_prefix(config_prefix)
    configs: Dict[str, Dict[str, Any]] = {}
    for key_name, filename in REQUIRED_CONFIG_FILES.items():
        s3_key = f"{prefix}{filename}"
        LOGGER.info("Loading configuration from %s", build_s3_uri(bucket, s3_key))
        response = s3_client.get_object(Bucket=bucket, Key=s3_key)
        raw_bytes = response["Body"].read()
        configs[key_name] = json.loads(raw_bytes.decode("utf-8"))

    validate_loaded_configs(configs)
    return configs


def validate_loaded_configs(configs: Dict[str, Dict[str, Any]]) -> None:
    """Fail fast if required metadata config keys are missing or inconsistent."""
    missing_files = [k for k in REQUIRED_CONFIG_FILES if k not in configs]
    if missing_files:
        raise ValueError(f"Missing required configuration objects: {missing_files}")

    regions_map = configs["regional_mappings"].get("regions", {})
    date_regions = configs["date_formats"].get("regions", {})
    if not regions_map:
        raise ValueError("regional_mappings.json must define at least one region.")

    for region_name in regions_map:
        if region_name not in date_regions:
            raise ValueError(f"Region '{region_name}' is missing from date_formats.json.")


def write_json_to_s3(
    bucket: str,
    key: str,
    payload: Dict[str, Any],
    aws_region: Optional[str] = None,
    s3_client: Any = None,
) -> str:
    """Serialize a dictionary as pretty JSON and upload to S3."""
    if s3_client is None:
        import boto3

        s3_client = boto3.client("s3", region_name=aws_region) if aws_region else boto3.client("s3")

    body = json.dumps(payload, indent=2, sort_keys=False).encode("utf-8")
    s3_client.put_object(
        Bucket=bucket,
        Key=key.lstrip("/"),
        Body=body,
        ContentType="application/json",
    )
    return build_s3_uri(bucket, key)


def resolve_target_regions(
    regional_mappings: Dict[str, Any],
    target_regions_arg: Optional[str],
) -> List[str]:
    """Resolve the list of regions to process (all configured regions or explicit subset)."""
    configured = list(regional_mappings.get("regions", {}).keys())
    if not target_regions_arg or not target_regions_arg.strip():
        return configured

    requested = [r.strip() for r in target_regions_arg.split(",") if r.strip()]
    lookup = {r.lower(): r for r in configured}
    resolved: List[str] = []
    for item in requested:
        canonical = lookup.get(item.lower())
        if canonical is None:
            raise ValueError(
                f"Unknown region '{item}' in --TARGET_REGIONS. Allowed regions: {configured}"
            )
        if canonical not in resolved:
            resolved.append(canonical)
    return resolved


# ---------------------------------------------------------------------------
# Field normalization & parsing helpers (pure Python, locale-independent)
# ---------------------------------------------------------------------------


def clean_string(value: Any) -> Optional[str]:
    """Trim whitespace and collapse internal whitespace; return None if blank."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    return " ".join(text.split())


def normalize_upper(value: Any) -> Optional[str]:
    cleaned = clean_string(value)
    return cleaned.upper() if cleaned is not None else None


def normalize_title(value: Any) -> Optional[str]:
    cleaned = clean_string(value)
    return cleaned.title() if cleaned is not None else None


def normalize_uk_postcode(value: Any) -> Optional[str]:
    """Normalize a UK postcode to uppercase with a single space before the inward code."""
    cleaned = clean_string(value)
    if cleaned is None:
        return None
    compact = re.sub(r"\s+", "", cleaned).upper()
    if len(compact) >= 5:
        return f"{compact[:-3]} {compact[-3:]}"
    return compact


def parse_premium_value(
    value: Any,
    known_invalid_tokens: Optional[Sequence[str]] = None,
) -> Tuple[Optional[str], str]:
    """Parse raw regional premium string into a canonical decimal(12,2) string.

    Returns:
        (normalized_decimal_str_or_none, status)
        where status is one of:
            - "OK"
            - "EMPTY"
            - "INVALID"
    """
    if value is None:
        return None, "EMPTY"
    raw = str(value).strip()
    if not raw:
        return None, "EMPTY"

    if known_invalid_tokens:
        if raw.upper() in {t.strip().upper() for t in known_invalid_tokens}:
            return None, "INVALID"

    s = raw
    # Handle leading "GBP" code prefix (case-insensitive)
    s = _GBP_PREFIX_RE.sub("", s).strip()

    # Handle pound symbol before or after an explicit sign (e.g., "-£2,161.05", "£-200.00")
    m_sign_gbp = _LEADING_SIGN_GBP_RE.match(s)
    m_gbp_sign = _GBP_SYMBOL_SIGN_RE.match(s)
    if m_sign_gbp:
        s = m_sign_gbp.group(1) + s[m_sign_gbp.end() :]
    elif m_gbp_sign:
        s = m_gbp_sign.group(1) + s[m_gbp_sign.end() :]
    elif s.startswith("£"):
        s = s[1:].strip()

    # After stripping currency markers, reject any remaining symbols or letters
    if not _VALID_NUMBER_RE.match(s):
        return None, "INVALID"

    numeric_str = s.replace(",", "")
    try:
        dec = Decimal(numeric_str)
    except InvalidOperation:
        return None, "INVALID"

    if not dec.is_finite():
        return None, "INVALID"
    if abs(dec) > _MAX_DECIMAL_12_2_ABS:
        return None, "INVALID"

    # Reject unexpected precision beyond 2 decimal places only if rounding would change value
    quantized = dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if dec != quantized:
        return None, "INVALID"

    return format(quantized, "f"), "OK"


def parse_regional_date(
    value: Any,
    strftime_format: str,
    case_insensitive_month: bool = False,
) -> Tuple[Optional[str], str]:
    """Strictly parse a date string using a configured regional format (locale-independent).

    Supported formats:
        - "%d/%m/%Y" (England)
        - "%Y-%m-%d" (Scotland)
        - "%d-%b-%Y" (Wales)

    Returns:
        (iso_date_str_YYYY_MM_DD_or_none, status)
        where status is one of: "OK", "EMPTY", "INVALID".
    """
    if value is None:
        return None, "EMPTY"
    raw = str(value).strip()
    if not raw:
        return None, "EMPTY"

    year: int
    month: int
    day: int

    if strftime_format == "%d/%m/%Y":
        m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", raw)
        if not m:
            return None, "INVALID"
        day, month, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    elif strftime_format == "%Y-%m-%d":
        m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", raw)
        if not m:
            return None, "INVALID"
        year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
    elif strftime_format == "%d-%b-%Y":
        m = re.fullmatch(r"(\d{2})-([A-Za-z]{3})-(\d{4})", raw)
        if not m:
            return None, "INVALID"
        mon_token = m.group(2)
        if not case_insensitive_month and mon_token != mon_token.title():
            return None, "INVALID"
        mapped_month = MONTH_ABBR_MAP.get(mon_token.lower())
        if mapped_month is None:
            return None, "INVALID"
        day, month, year = int(m.group(1)), mapped_month, int(m.group(3))
    else:
        # Generic fallback for any future configured format
        try:
            parsed = dt.datetime.strptime(raw, strftime_format).date()
            return parsed.isoformat(), "OK"
        except ValueError:
            return None, "INVALID"

    try:
        parsed_date = dt.date(year, month, day)
    except ValueError:
        return None, "INVALID"

    return parsed_date.isoformat(), "OK"


def parse_renewal_flag(
    value: Any,
    true_values: Sequence[str],
    false_values: Sequence[str],
) -> Tuple[Optional[bool], str]:
    """Parse renewal_flag token into a Boolean.

    Returns:
        (bool_or_none, status) where status is "OK", "EMPTY", or "INVALID".
    """
    if value is None:
        return None, "EMPTY"
    cleaned = str(value).strip().lower()
    if not cleaned:
        return None, "EMPTY"

    true_set = {t.strip().lower() for t in true_values}
    false_set = {f.strip().lower() for f in false_values}
    if cleaned in true_set:
        return True, "OK"
    if cleaned in false_set:
        return False, "OK"
    return None, "INVALID"


# ---------------------------------------------------------------------------
# Record-level mapping, validation, and rule evaluation (pure Python)
# ---------------------------------------------------------------------------


def _build_rules_index(validation_rules_cfg: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    return {rule["rule_id"]: rule for rule in validation_rules_cfg.get("rules", [])}


def map_and_validate_record(
    raw_row: Dict[str, Any],
    region: str,
    source_filename: str,
    source_record_number: int,
    batch_id: str,
    configs: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    """Map one raw regional row into the canonical schema and run row-level validation rules.

    Note: Duplicate policy_id detection (R003_DUPLICATE_POLICY_ID) is a dataset-level check
    applied after row-level mapping (via deduplicate_records in pure Python or a Spark Window
    in Glue).
    """
    region_cfg = configs["regional_mappings"]["regions"][region]
    date_cfg = configs["date_formats"]["regions"][region]
    allowed_cfg = configs["allowed_values"]
    rules_index = _build_rules_index(configs["validation_rules"])

    col_mapping = region_cfg["column_mapping"]
    expected_prefix = region_cfg["policy_id_prefix"]
    date_fmt = date_cfg["primary_strftime"]
    case_insensitive_month = bool(date_cfg.get("case_insensitive_month", False))

    canonical_raw: Dict[str, Any] = {col: None for col in region_cfg.get("default_null_columns", [])}
    for src_col, tgt_col in col_mapping.items():
        canonical_raw[tgt_col] = raw_row.get(src_col)

    allowed_policy_types = set(allowed_cfg.get("policy_types", []))
    allowed_statuses = set(allowed_cfg.get("statuses", []))
    allowed_currencies = {c.upper() for c in allowed_cfg.get("currencies", [])}
    renewal_cfg = allowed_cfg.get("boolean_mappings", {}).get("renewal_flag", {})
    true_vals = renewal_cfg.get("true_values", ["true", "y", "yes", "1"])
    false_vals = renewal_cfg.get("false_values", ["false", "n", "no", "0"])

    r002_pattern = rules_index.get("R002_POLICY_ID_FORMAT", {}).get(
        "pattern", r"^(ENG|SCO|WAL)-\d{7}$"
    )
    r005_pattern = rules_index.get("R005_CUSTOMER_ID_FORMAT", {}).get(
        "pattern", r"^CUST-ENG-\d{6}$"
    )
    r008_invalid_tokens = rules_index.get("R008_NUMERIC_PREMIUM", {}).get("known_invalid_tokens", [])
    r009_threshold = Decimal(str(rules_index.get("R009_POSITIVE_PREMIUM", {}).get("threshold", 0)))
    r015_pattern = rules_index.get("R015_POSTCODE_FORMAT", {}).get(
        "pattern", _UK_POSTCODE_FORMAT_DEFAULT
    )
    r016_pattern = rules_index.get("R016_BROKER_CODE_FORMAT", {}).get("pattern", r"^BRK-\d{3}$")

    error_codes: List[str] = []
    error_messages: List[str] = []
    warning_codes: List[str] = []

    def add_error(rule_id: str, message: str) -> None:
        if rule_id not in error_codes:
            error_codes.append(rule_id)
            error_messages.append(message)

    def add_warning(rule_id: str) -> None:
        if rule_id not in warning_codes:
            warning_codes.append(rule_id)

    # Normalize fields
    policy_id = normalize_upper(canonical_raw.get("policy_id"))
    customer_id = normalize_upper(canonical_raw.get("customer_id"))
    customer_name = normalize_title(canonical_raw.get("customer_name"))
    policy_type = normalize_title(canonical_raw.get("policy_type"))
    currency = normalize_upper(canonical_raw.get("currency"))
    status = normalize_title(canonical_raw.get("status"))
    postcode = normalize_uk_postcode(canonical_raw.get("postcode"))
    city = normalize_title(canonical_raw.get("city"))
    broker_code = normalize_upper(canonical_raw.get("broker_code"))

    premium_str, premium_state = parse_premium_value(
        canonical_raw.get("premium_amount"), r008_invalid_tokens
    )
    start_date_iso, start_date_state = parse_regional_date(
        canonical_raw.get("start_date"), date_fmt, case_insensitive_month
    )
    end_date_iso, end_date_state = parse_regional_date(
        canonical_raw.get("end_date"), date_fmt, case_insensitive_month
    )

    renewal_flag_val: Optional[bool] = None
    renewal_state = "ABSENT"
    if "renewal_flag" in col_mapping.values():
        renewal_flag_val, renewal_state = parse_renewal_flag(
            canonical_raw.get("renewal_flag"), true_vals, false_vals
        )

    # R001 / R002: policy_id
    if policy_id is None:
        add_error("R001_REQUIRED_POLICY_ID", "policy_id is missing or blank.")
    else:
        prefix_ok = (
            True
            if not rules_index.get("R002_POLICY_ID_FORMAT", {}).get("regional_prefix_check", True)
            else policy_id.startswith(expected_prefix)
        )
        if not re.fullmatch(r002_pattern, policy_id) or not prefix_ok:
            add_error(
                "R002_POLICY_ID_FORMAT",
                f"policy_id '{policy_id}' does not match expected format/prefix '{expected_prefix}'.",
            )

    # R004: customer_name
    if customer_name is None:
        add_error("R004_REQUIRED_CUSTOMER_NAME", "customer_name is missing or blank.")

    # R005: customer_id format warning (England optional)
    if region == "England" and customer_id is not None:
        if not re.fullmatch(r005_pattern, customer_id):
            add_warning("R005_CUSTOMER_ID_FORMAT")

    # R006: policy_type
    if policy_type is None or policy_type not in allowed_policy_types:
        add_error(
            "R006_REQUIRED_POLICY_TYPE",
            f"policy_type '{canonical_raw.get('policy_type')}' is missing or not allowed.",
        )

    # R007 / R008 / R009: premium_amount
    if premium_state == "EMPTY":
        add_error("R007_REQUIRED_PREMIUM", "premium_amount is missing or blank.")
    elif premium_state == "INVALID" or premium_str is None:
        add_error(
            "R008_NUMERIC_PREMIUM",
            f"premium_amount '{canonical_raw.get('premium_amount')}' is not a valid numeric value.",
        )
    else:
        if Decimal(premium_str) <= r009_threshold:
            add_error(
                "R009_POSITIVE_PREMIUM",
                f"premium_amount '{premium_str}' must be greater than {r009_threshold}.",
            )

    # R010: currency
    if currency is None or currency not in allowed_currencies:
        add_error(
            "R010_ALLOWED_CURRENCY",
            f"currency '{canonical_raw.get('currency')}' is missing or not allowed.",
        )

    # R011: start_date
    if start_date_state != "OK" or start_date_iso is None:
        add_error(
            "R011_VALID_START_DATE",
            f"start_date '{canonical_raw.get('start_date')}' is invalid for region '{region}' ({date_fmt}).",
        )

    # R012: end_date
    if end_date_state != "OK" or end_date_iso is None:
        add_error(
            "R012_VALID_END_DATE",
            f"end_date '{canonical_raw.get('end_date')}' is invalid for region '{region}' ({date_fmt}).",
        )

    # R013: end_date >= start_date
    if start_date_iso is not None and end_date_iso is not None and end_date_iso < start_date_iso:
        add_error(
            "R013_DATE_ORDER",
            f"end_date '{end_date_iso}' is earlier than start_date '{start_date_iso}'.",
        )

    # R014: status
    if status is None or status not in allowed_statuses:
        add_error(
            "R014_ALLOWED_STATUS",
            f"status '{canonical_raw.get('status')}' is missing or not allowed.",
        )

    # R015: postcode warning (England & Scotland optional)
    if region in ("England", "Scotland") and postcode is not None:
        if not re.fullmatch(r015_pattern, postcode):
            add_warning("R015_POSTCODE_FORMAT")

    # R016: broker_code warning (Scotland optional)
    if region == "Scotland" and broker_code is not None:
        if not re.fullmatch(r016_pattern, broker_code):
            add_warning("R016_BROKER_CODE_FORMAT")

    # R017: renewal_flag (Scotland only, required to be valid boolean token when present)
    if region == "Scotland" and renewal_state == "INVALID":
        add_error(
            "R017_RENEWAL_FLAG_BOOLEAN",
            f"renewal_flag '{canonical_raw.get('renewal_flag')}' is not a valid boolean token.",
        )

    return {
        "policy_id": policy_id,
        "customer_id": customer_id,
        "customer_name": customer_name,
        "policy_type": policy_type,
        "premium_amount": premium_str,
        "currency": currency,
        "start_date": start_date_iso,
        "end_date": end_date_iso,
        "status": status,
        "postcode": postcode,
        "city": city,
        "broker_code": broker_code,
        "renewal_flag": renewal_flag_val,
        "region": region,
        "batch_id": batch_id,
        "source_filename": source_filename,
        "source_record_number": int(source_record_number),
        "error_codes": error_codes,
        "error_messages": error_messages,
        "warning_codes": warning_codes,
        "original_record_json": json.dumps(raw_row, ensure_ascii=False),
    }


def apply_duplicate_policy_id_check(
    records: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Apply R003_DUPLICATE_POLICY_ID deterministically across a list of mapped records.

    Preserves the first occurrence ordered by (region, source_record_number) for every
    non-empty policy_id and appends R003_DUPLICATE_POLICY_ID to subsequent occurrences.
    """
    ordered = sorted(records, key=lambda r: (r["region"], r["source_record_number"]))
    seen: set[str] = set()
    for rec in ordered:
        pid = rec.get("policy_id")
        if pid is None or pid == "":
            continue
        if pid in seen:
            if "R003_DUPLICATE_POLICY_ID" not in rec["error_codes"]:
                rec["error_codes"].append("R003_DUPLICATE_POLICY_ID")
                rec["error_messages"].append(
                    f"Duplicate policy_id '{pid}' detected; first occurrence retained."
                )
        else:
            seen.add(pid)
    return ordered


def build_audit_summary(
    *,
    batch_id: str,
    job_name: str,
    bucket: str,
    raw_prefix: str,
    config_prefix: str,
    processed_path: str,
    quarantine_path: str,
    audit_path: str,
    started_at: dt.datetime,
    completed_at: dt.datetime,
    configs: Dict[str, Dict[str, Any]],
    region_stats: Dict[str, Dict[str, Any]],
    global_error_counts: Dict[str, int],
    global_warning_counts: Dict[str, int],
) -> Dict[str, Any]:
    """Build the structured JSON audit summary written to S3 audit/."""
    total_input = sum(s["input_records"] for s in region_stats.values())
    total_valid = sum(s["valid_records"] for s in region_stats.values())
    total_quarantined = sum(s["quarantined_records"] for s in region_stats.values())
    total_warnings = sum(s["warning_records"] for s in region_stats.values())
    pass_rate = round((total_valid / total_input) * 100.0, 2) if total_input > 0 else 0.0
    duration_sec = round((completed_at - started_at).total_seconds(), 3)

    return {
        "batch_id": batch_id,
        "job_name": job_name,
        "status": "SUCCEEDED",
        "started_at": started_at.isoformat(),
        "completed_at": completed_at.isoformat(),
        "duration_seconds": duration_sec,
        "storage": {
            "bucket": bucket,
            "raw_prefix": normalize_prefix(raw_prefix),
            "config_prefix": normalize_prefix(config_prefix),
            "processed_path": processed_path,
            "quarantine_path": quarantine_path,
            "audit_path": audit_path,
        },
        "config_versions": {k: v.get("version", "unknown") for k, v in configs.items()},
        "totals": {
            "input_records": total_input,
            "valid_records": total_valid,
            "quarantined_records": total_quarantined,
            "validation_pass_rate_pct": pass_rate,
            "warning_records": total_warnings,
            "duplicate_policy_id_count": global_error_counts.get("R003_DUPLICATE_POLICY_ID", 0),
        },
        "by_region": region_stats,
        "quarantine_reason_counts": dict(sorted(global_error_counts.items())),
        "warning_counts": dict(sorted(global_warning_counts.items())),
    }


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------


def parse_job_args(argv: Sequence[str]) -> argparse.Namespace:
    """Parse AWS Glue job arguments safely (works for both Glue Console and CLI triggers)."""
    parser = argparse.ArgumentParser(description="PolicySync AWS Glue PySpark ETL Job")
    parser.add_argument("--JOB_NAME", default="policysync-regional-etl")
    parser.add_argument("--S3_BUCKET", default=DEFAULT_S3_BUCKET)
    parser.add_argument("--AWS_REGION", default=DEFAULT_AWS_REGION)
    parser.add_argument("--RAW_PREFIX", default=DEFAULT_RAW_PREFIX)
    parser.add_argument("--CONFIG_PREFIX", default=DEFAULT_CONFIG_PREFIX)
    parser.add_argument("--PROCESSED_PREFIX", default=DEFAULT_PROCESSED_PREFIX)
    parser.add_argument("--QUARANTINE_PREFIX", default=DEFAULT_QUARANTINE_PREFIX)
    parser.add_argument("--AUDIT_PREFIX", default=DEFAULT_AUDIT_PREFIX)
    parser.add_argument("--BATCH_ID", default="")
    parser.add_argument("--TARGET_REGIONS", default="")
    args, _unknown = parser.parse_known_args(list(argv))
    return args


# ---------------------------------------------------------------------------
# AWS Glue PySpark execution
# ---------------------------------------------------------------------------


def run_glue_job(argv: Optional[Sequence[str]] = None) -> Dict[str, Any]:
    """Execute the end-to-end PolicySync ETL job on AWS Glue 4.0 / 5.0."""
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from pyspark.context import SparkContext
    from pyspark.sql import DataFrame, Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    args = parse_job_args(argv if argv is not None else sys.argv[1:])
    started_at = dt.datetime.now(dt.timezone.utc)
    batch_id = args.BATCH_ID.strip() if args.BATCH_ID and args.BATCH_ID.strip() else generate_batch_id(started_at)

    bucket = args.S3_BUCKET.strip().strip("/")
    aws_region = args.AWS_REGION.strip()
    raw_prefix = normalize_prefix(args.RAW_PREFIX)
    config_prefix = normalize_prefix(args.CONFIG_PREFIX)
    processed_prefix = normalize_prefix(args.PROCESSED_PREFIX)
    quarantine_prefix = normalize_prefix(args.QUARANTINE_PREFIX)
    audit_prefix = normalize_prefix(args.AUDIT_PREFIX)

    processed_path = build_s3_uri(bucket, processed_prefix)
    quarantine_path = build_s3_uri(bucket, quarantine_prefix)
    audit_key = f"{audit_prefix}batch_id={batch_id}/processing_summary.json"
    audit_path = build_s3_uri(bucket, audit_key)

    LOGGER.info("Starting PolicySync Glue job '%s' | batch_id=%s | bucket=%s", args.JOB_NAME, batch_id, bucket)

    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    # Dynamic partition overwrite lets re-runs or single-region Lambda triggers
    # replace only the affected region partitions without deleting other regions.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    job = Job(glue_context)
    job.init(args.JOB_NAME, vars(args))

    # 1. Load metadata configuration JSON files from S3
    configs = load_configs_from_s3(bucket, config_prefix, aws_region=aws_region)
    target_regions = resolve_target_regions(configs["regional_mappings"], args.TARGET_REGIONS)
    LOGGER.info("Processing target regions: %s", target_regions)

    result_schema = T.StructType(
        [
            T.StructField("policy_id", T.StringType(), True),
            T.StructField("customer_id", T.StringType(), True),
            T.StructField("customer_name", T.StringType(), True),
            T.StructField("policy_type", T.StringType(), True),
            T.StructField("premium_amount", T.StringType(), True),
            T.StructField("currency", T.StringType(), True),
            T.StructField("start_date", T.StringType(), True),
            T.StructField("end_date", T.StringType(), True),
            T.StructField("status", T.StringType(), True),
            T.StructField("postcode", T.StringType(), True),
            T.StructField("city", T.StringType(), True),
            T.StructField("broker_code", T.StringType(), True),
            T.StructField("renewal_flag", T.BooleanType(), True),
            T.StructField("region", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
            T.StructField("source_filename", T.StringType(), False),
            T.StructField("source_record_number", T.LongType(), False),
            T.StructField("error_codes", T.ArrayType(T.StringType()), False),
            T.StructField("error_messages", T.ArrayType(T.StringType()), False),
            T.StructField("warning_codes", T.ArrayType(T.StringType()), False),
            T.StructField("original_record_json", T.StringType(), False),
        ]
    )

    configs_bc = sc.broadcast(configs)
    ingestion_ts = F.current_timestamp()

    region_dfs: List[DataFrame] = []
    source_paths_by_region: Dict[str, str] = {}
    source_files_by_region: Dict[str, str] = {}

    for region in target_regions:
        region_cfg = configs["regional_mappings"]["regions"][region]
        source_filename = region_cfg["source_file"]
        source_path = build_s3_uri(bucket, f"{raw_prefix}{source_filename}")
        expected_cols = list(region_cfg["expected_source_columns"])

        source_paths_by_region[region] = source_path
        source_files_by_region[region] = source_filename
        LOGGER.info("Reading %s dataset from %s", region, source_path)

        raw_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .option("mode", "PERMISSIVE")
            .option("encoding", "UTF-8")
            .csv(source_path)
        )

        # Ensure expected columns are present (fail fast if source CSV schema drifted)
        missing_cols = [c for c in expected_cols if c not in raw_df.columns]
        if missing_cols:
            raise ValueError(
                f"Source file {source_path} is missing expected columns: {missing_cols}"
            )

        # Assign deterministic 1-indexed row number within each single-file region read
        raw_df = raw_df.withColumn("_mono_id", F.monotonically_increasing_id())
        row_win = Window.orderBy(F.col("_mono_id").asc())
        raw_df = raw_df.withColumn("source_record_number", F.row_number().over(row_win).cast("bigint"))

        # Package raw expected columns as JSON string (keeping null fields for auditability)
        raw_json_col = F.to_json(
            F.struct(*[F.col(c) for c in expected_cols]),
            {"ignoreNullFields": "false"},
        )

        def _make_mapper_udf(reg_name: str, src_name: str, b_id: str):
            def _map_row(row_json: str, row_num: int):
                raw_dict = json.loads(row_json) if row_json else {}
                mapped = map_and_validate_record(
                    raw_row=raw_dict,
                    region=reg_name,
                    source_filename=src_name,
                    source_record_number=int(row_num),
                    batch_id=b_id,
                    configs=configs_bc.value,
                )
                return (
                    mapped["policy_id"],
                    mapped["customer_id"],
                    mapped["customer_name"],
                    mapped["policy_type"],
                    mapped["premium_amount"],
                    mapped["currency"],
                    mapped["start_date"],
                    mapped["end_date"],
                    mapped["status"],
                    mapped["postcode"],
                    mapped["city"],
                    mapped["broker_code"],
                    mapped["renewal_flag"],
                    mapped["region"],
                    mapped["batch_id"],
                    mapped["source_filename"],
                    mapped["source_record_number"],
                    mapped["error_codes"],
                    mapped["error_messages"],
                    mapped["warning_codes"],
                    mapped["original_record_json"],
                )

            return F.udf(_map_row, result_schema)

        mapper_udf = _make_mapper_udf(region, source_filename, batch_id)
        mapped_df = (
            raw_df.withColumn("_mapped", mapper_udf(raw_json_col, F.col("source_record_number")))
            .select("_mapped.*")
            .withColumn("source_file", F.lit(source_path))
            .withColumn("ingestion_timestamp", ingestion_ts)
        )
        region_dfs.append(mapped_df)

    # Combine all target regions for dataset-wide duplicate detection (R003_DUPLICATE_POLICY_ID)
    combined_df = region_dfs[0]
    for extra_df in region_dfs[1:]:
        combined_df = combined_df.unionByName(extra_df)

    # Detect duplicates only for non-empty policy_id; retain first row by (region, source_record_number)
    dup_window = Window.partitionBy("policy_id").orderBy(
        F.col("region").asc(), F.col("source_record_number").asc()
    )
    flagged_df = (
        combined_df.withColumn(
            "_dup_rank",
            F.when(
                F.col("policy_id").isNotNull() & (F.col("policy_id") != ""),
                F.row_number().over(dup_window),
            ).otherwise(F.lit(1)),
        )
        .withColumn(
            "error_codes",
            F.when(
                F.col("_dup_rank") > 1,
                F.array_union(F.col("error_codes"), F.array(F.lit("R003_DUPLICATE_POLICY_ID"))),
            ).otherwise(F.col("error_codes")),
        )
        .withColumn(
            "error_messages",
            F.when(
                F.col("_dup_rank") > 1,
                F.concat(
                    F.col("error_messages"),
                    F.array(
                        F.concat(
                            F.lit("Duplicate policy_id '"),
                            F.col("policy_id"),
                            F.lit("' detected; first occurrence retained."),
                        )
                    ),
                ),
            ).otherwise(F.col("error_messages")),
        )
        .drop("_dup_rank")
        .cache()
    )

    # Separate valid vs quarantined records
    valid_df = flagged_df.filter(F.size("error_codes") == 0).select(
        F.col("policy_id"),
        F.col("customer_id"),
        F.col("customer_name"),
        F.col("policy_type"),
        F.col("premium_amount").cast(T.DecimalType(12, 2)).alias("premium_amount"),
        F.col("currency"),
        F.to_date(F.col("start_date"), "yyyy-MM-dd").alias("start_date"),
        F.to_date(F.col("end_date"), "yyyy-MM-dd").alias("end_date"),
        F.col("status"),
        F.col("postcode"),
        F.col("city"),
        F.col("broker_code"),
        F.col("renewal_flag"),
        F.col("source_file"),
        F.col("source_filename"),
        F.col("source_record_number"),
        F.col("batch_id"),
        F.col("ingestion_timestamp"),
        F.col("region"),
    )

    quarantine_df = flagged_df.filter(F.size("error_codes") > 0).select(
        F.col("policy_id"),
        F.element_at(F.col("error_codes"), 1).alias("error_code"),
        F.col("error_codes"),
        F.element_at(F.col("error_codes"), 1).alias("quarantine_reason"),
        F.col("error_codes").alias("quarantine_reasons"),
        F.col("error_messages"),
        F.col("warning_codes"),
        F.col("original_record_json"),
        F.col("source_file"),
        F.col("source_filename"),
        F.col("source_record_number"),
        F.col("batch_id"),
        F.col("ingestion_timestamp"),
        F.col("region"),
    )

    # Write processed and quarantine datasets as Snappy-compressed Parquet partitioned by region
    LOGGER.info("Writing valid records to %s", processed_path)
    (
        valid_df.write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("region")
        .parquet(processed_path)
    )

    LOGGER.info("Writing quarantined records to %s", quarantine_path)
    (
        quarantine_df.write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("region")
        .parquet(quarantine_path)
    )

    # Compute audit statistics
    region_stats: Dict[str, Dict[str, Any]] = {}
    global_error_counts: Dict[str, int] = {}
    global_warning_counts: Dict[str, int] = {}

    base_counts = (
        flagged_df.groupBy("region")
        .agg(
            F.count(F.lit(1)).alias("input_records"),
            F.sum(F.when(F.size("error_codes") == 0, 1).otherwise(0)).alias("valid_records"),
            F.sum(F.when(F.size("error_codes") > 0, 1).otherwise(0)).alias("quarantined_records"),
            F.sum(F.when(F.size("warning_codes") > 0, 1).otherwise(0)).alias("warning_records"),
        )
        .collect()
    )

    err_rows = (
        flagged_df.filter(F.size("error_codes") > 0)
        .select("region", F.explode("error_codes").alias("code"))
        .groupBy("region", "code")
        .count()
        .collect()
    )
    warn_rows = (
        flagged_df.filter(F.size("warning_codes") > 0)
        .select("region", F.explode("warning_codes").alias("code"))
        .groupBy("region", "code")
        .count()
        .collect()
    )

    errs_by_region: Dict[str, Dict[str, int]] = {r: {} for r in target_regions}
    for row in err_rows:
        rname, code, cnt = row["region"], row["code"], int(row["count"])
        errs_by_region.setdefault(rname, {})[code] = cnt
        global_error_counts[code] = global_error_counts.get(code, 0) + cnt

    warns_by_region: Dict[str, Dict[str, int]] = {r: {} for r in target_regions}
    for row in warn_rows:
        rname, code, cnt = row["region"], row["code"], int(row["count"])
        warns_by_region.setdefault(rname, {})[code] = cnt
        global_warning_counts[code] = global_warning_counts.get(code, 0) + cnt

    for row in base_counts:
        rname = row["region"]
        inp = int(row["input_records"])
        val = int(row["valid_records"])
        qua = int(row["quarantined_records"])
        wrn = int(row["warning_records"])
        region_stats[rname] = {
            "source_filename": source_files_by_region.get(rname, ""),
            "source_path": source_paths_by_region.get(rname, ""),
            "input_records": inp,
            "valid_records": val,
            "quarantined_records": qua,
            "validation_pass_rate_pct": round((val / inp) * 100.0, 2) if inp > 0 else 0.0,
            "warning_records": wrn,
            "quarantine_reason_counts": dict(sorted(errs_by_region.get(rname, {}).items())),
            "warning_counts": dict(sorted(warns_by_region.get(rname, {}).items())),
        }

    flagged_df.unpersist()

    completed_at = dt.datetime.now(dt.timezone.utc)
    summary = build_audit_summary(
        batch_id=batch_id,
        job_name=args.JOB_NAME,
        bucket=bucket,
        raw_prefix=raw_prefix,
        config_prefix=config_prefix,
        processed_path=processed_path,
        quarantine_path=quarantine_path,
        audit_path=audit_path,
        started_at=started_at,
        completed_at=completed_at,
        configs=configs,
        region_stats=region_stats,
        global_error_counts=global_error_counts,
        global_warning_counts=global_warning_counts,
    )

    write_json_to_s3(bucket, audit_key, summary, aws_region=aws_region)
    LOGGER.info("Audit summary written to %s", audit_path)
    LOGGER.info(
        "Batch %s completed: input=%d valid=%d quarantined=%d pass_rate=%.2f%%",
        batch_id,
        summary["totals"]["input_records"],
        summary["totals"]["valid_records"],
        summary["totals"]["quarantined_records"],
        summary["totals"]["validation_pass_rate_pct"],
    )

    job.commit()
    return summary


if __name__ == "__main__":
    run_glue_job()
