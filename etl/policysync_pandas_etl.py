"""PolicySync Local Python + Pandas ETL Runner.

Architecture:
    S3 Raw (or local data/) -> Pandas + PyArrow ETL -> Processed & Quarantine Parquet
    -> Audit JSON -> (Future: Athena / DuckDB -> Streamlit)

Reuses the pure-Python normalization, validation (R001-R017), duplicate-detection,
and audit-summary functions directly from glue/policysync_etl.py without importing
awsglue or pyspark.

Supports two execution modes:
    - local: reads CSVs from data/ and configs from config/, writes Parquet/JSON to output/
    - s3:    reads CSVs from s3://<bucket>/raw/ and configs from s3://<bucket>/config/,
             writes Parquet/JSON to s3://<bucket>/processed/, quarantine/, and audit/
             using boto3 with the configured AWS CLI profile (never hardcoded credentials).
"""

from __future__ import annotations

import argparse
import datetime as dt
import fnmatch
import hashlib
import io
import json
import logging
import shutil
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError, ProfileNotFound

ROOT_DIR = Path(__file__).resolve().parent.parent
GLUE_DIR = ROOT_DIR / "glue"
if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import policysync_etl as core  # noqa: E402

LOGGER = logging.getLogger("policysync.pandas_etl")
if not LOGGER.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
    LOGGER.addHandler(_handler)
LOGGER.setLevel(logging.INFO)

DEFAULT_AWS_PROFILE = "policysync"
DEFAULT_S3_BUCKET = core.DEFAULT_S3_BUCKET
DEFAULT_AWS_REGION = core.DEFAULT_AWS_REGION
DEFAULT_LOCAL_DATA_DIR = ROOT_DIR / "data"
DEFAULT_LOCAL_CONFIG_DIR = ROOT_DIR / "config"
DEFAULT_LOCAL_OUTPUT_DIR = ROOT_DIR / "output"

# Explicit PyArrow schemas (region is stored as Hive partition directory: region=<Region>/)
PROCESSED_ARROW_SCHEMA = pa.schema(
    [
        pa.field("policy_id", pa.string(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=True),
        pa.field("customer_name", pa.string(), nullable=False),
        pa.field("policy_type", pa.string(), nullable=False),
        pa.field("premium_amount", pa.decimal128(12, 2), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("start_date", pa.date32(), nullable=False),
        pa.field("end_date", pa.date32(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("postcode", pa.string(), nullable=True),
        pa.field("city", pa.string(), nullable=True),
        pa.field("broker_code", pa.string(), nullable=True),
        pa.field("renewal_flag", pa.bool_(), nullable=True),
        pa.field("source_region", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_filename", pa.string(), nullable=False),
        pa.field("source_record_number", pa.int64(), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("processed_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingestion_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

QUARANTINE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("policy_id", pa.string(), nullable=True),
        pa.field("error_code", pa.string(), nullable=False),
        pa.field("error_codes", pa.list_(pa.string()), nullable=False),
        pa.field("quarantine_reason", pa.string(), nullable=False),
        pa.field("quarantine_reasons", pa.list_(pa.string()), nullable=False),
        pa.field("error_messages", pa.list_(pa.string()), nullable=False),
        pa.field("warning_codes", pa.list_(pa.string()), nullable=False),
        pa.field("original_record_json", pa.string(), nullable=False),
        pa.field("source_region", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("source_filename", pa.string(), nullable=False),
        pa.field("source_record_number", pa.int64(), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("processed_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingestion_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


# ---------------------------------------------------------------------------
# Deterministic hashing, region identification, and Boto3 session helpers
# ---------------------------------------------------------------------------


def compute_sha256_bytes(data: bytes) -> str:
    """Return lowercase hexadecimal SHA-256 digest of raw file bytes."""
    return hashlib.sha256(data).hexdigest()


def build_region_batch_id(region: str, content_sha256: str) -> str:
    """Generate a deterministic batch ID from source region and file content SHA-256."""
    region_slug = region.strip().lower().replace(" ", "_")
    return f"batch_{region_slug}_{content_sha256[:12]}"


def build_run_batch_id(region_hashes: Mapping[str, str]) -> str:
    """Generate a deterministic run-level batch ID from sorted (region, sha256) pairs."""
    if not region_hashes:
        raise ValueError("Cannot build a run batch ID without at least one source region.")
    if len(region_hashes) == 1:
        only_region, only_hash = next(iter(region_hashes.items()))
        return build_region_batch_id(only_region, only_hash)

    ordered_pairs = sorted((r.strip().lower(), h) for r, h in region_hashes.items())
    material = "|".join(f"{r}:{h}" for r, h in ordered_pairs).encode("utf-8")
    digest = hashlib.sha256(material).hexdigest()[:12]
    tags = "_".join(r[:3] for r, _ in ordered_pairs)
    return f"batch_{tags}_{digest}"


def identify_region_from_filename(
    filename: str,
    regional_mappings: Dict[str, Any],
) -> str:
    """Identify canonical region name from a CSV filename using regional_mappings.json."""
    base_name = Path(filename).name
    regions = regional_mappings.get("regions", {})

    # 1. Exact match on configured source_file (case-insensitive)
    for region_name, cfg in regions.items():
        if base_name.lower() == str(cfg.get("source_file", "")).lower():
            return region_name

    # 2. Fallback match on configured file_pattern (case-insensitive)
    for region_name, cfg in regions.items():
        pattern = str(cfg.get("file_pattern", ""))
        if pattern and fnmatch.fnmatch(base_name.lower(), pattern.lower()):
            return region_name

    raise ValueError(
        f"Unable to identify region for filename '{base_name}'. "
        f"Configured regions: {list(regions.keys())}"
    )


def create_s3_client(
    aws_profile: Optional[str] = DEFAULT_AWS_PROFILE,
    aws_region: Optional[str] = DEFAULT_AWS_REGION,
) -> Any:
    """Create a boto3 S3 client using an AWS CLI profile (no hardcoded credentials)."""
    try:
        session_kwargs: Dict[str, Any] = {}
        if aws_profile and aws_profile.strip():
            session_kwargs["profile_name"] = aws_profile.strip()
        if aws_region and aws_region.strip():
            session_kwargs["region_name"] = aws_region.strip()
        session = boto3.Session(**session_kwargs)
        return session.client("s3")
    except ProfileNotFound as exc:
        raise RuntimeError(
            f"AWS CLI profile '{aws_profile}' was not found. Configure it with `aws configure --profile {aws_profile}`."
        ) from exc
    except (NoCredentialsError, BotoCoreError) as exc:
        raise RuntimeError(
            f"Failed to initialize AWS S3 client for profile '{aws_profile}' in region '{aws_region}': {exc}"
        ) from exc


# ---------------------------------------------------------------------------
# Config & CSV loading helpers (local & S3)
# ---------------------------------------------------------------------------


def load_configs_local(config_dir: Path) -> Dict[str, Dict[str, Any]]:
    """Load and validate all six PolicySync JSON metadata files from a local directory."""
    if not config_dir.exists():
        raise FileNotFoundError(f"Local configuration directory not found: {config_dir}")

    configs: Dict[str, Dict[str, Any]] = {}
    missing: List[str] = []
    for key_name, filename in core.REQUIRED_CONFIG_FILES.items():
        cfg_path = config_dir / filename
        if not cfg_path.is_file():
            missing.append(str(cfg_path))
            continue
        try:
            configs[key_name] = json.loads(cfg_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in configuration file '{cfg_path}': {exc}") from exc

    if missing:
        raise FileNotFoundError(f"Missing required configuration file(s): {missing}")

    core.validate_loaded_configs(configs)
    return configs


def load_configs_s3(
    bucket: str,
    config_prefix: str,
    s3_client: Any,
) -> Dict[str, Dict[str, Any]]:
    """Load and validate all six JSON configs from S3 with clear error reporting."""
    prefix = core.normalize_prefix(config_prefix)
    configs: Dict[str, Dict[str, Any]] = {}
    for key_name, filename in core.REQUIRED_CONFIG_FILES.items():
        s3_key = f"{prefix}{filename}"
        uri = core.build_s3_uri(bucket, s3_key)
        LOGGER.info("Loading configuration from %s", uri)
        try:
            response = s3_client.get_object(Bucket=bucket, Key=s3_key)
            raw_bytes = response["Body"].read()
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "Unknown")
            if code in ("NoSuchKey", "404"):
                raise FileNotFoundError(f"Missing required S3 configuration file: {uri}") from exc
            raise RuntimeError(f"S3 error ({code}) reading configuration {uri}: {exc}") from exc
        except (NoCredentialsError, BotoCoreError) as exc:
            raise RuntimeError(f"AWS error reading configuration {uri}: {exc}") from exc

        try:
            configs[key_name] = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Invalid UTF-8 JSON in S3 configuration file {uri}: {exc}") from exc

    core.validate_loaded_configs(configs)
    return configs


def read_csv_bytes_to_dataframe(raw_bytes: bytes, source_label: str) -> pd.DataFrame:
    """Read CSV bytes into a string-typed Pandas DataFrame without NA token coercion.

    keep_default_na=False ensures tokens like 'N/A', 'NA', 'NULL', and '' remain raw strings
    so validation rules R007 (empty) vs R008 (non-numeric) behave identically to raw CSV input.
    """
    try:
        return pd.read_csv(
            io.BytesIO(raw_bytes),
            dtype=str,
            keep_default_na=False,
            na_filter=False,
            encoding="utf-8",
        )
    except Exception as exc:
        raise ValueError(f"Failed to parse CSV '{source_label}': {exc}") from exc


def load_regional_csvs_local(
    data_dir: Path,
    configs: Dict[str, Dict[str, Any]],
    target_regions: Sequence[str],
) -> List[Dict[str, Any]]:
    """Read target regional CSV files from local data/ folder."""
    if not data_dir.exists():
        raise FileNotFoundError(f"Local data directory not found: {data_dir}")

    inputs: List[Dict[str, Any]] = []
    regions_cfg = configs["regional_mappings"]["regions"]
    for region in target_regions:
        filename = regions_cfg[region]["source_file"]
        csv_path = data_dir / filename
        if not csv_path.is_file():
            raise FileNotFoundError(f"Missing regional CSV dataset for '{region}': {csv_path}")
        raw_bytes = csv_path.read_bytes()
        detected_region = identify_region_from_filename(filename, configs["regional_mappings"])
        inputs.append(
            {
                "region": detected_region,
                "source_filename": filename,
                "source_file": str(csv_path),
                "raw_bytes": raw_bytes,
                "content_sha256": compute_sha256_bytes(raw_bytes),
            }
        )
    return inputs


def load_regional_csvs_s3(
    bucket: str,
    raw_prefix: str,
    configs: Dict[str, Dict[str, Any]],
    target_regions: Sequence[str],
    s3_client: Any,
) -> List[Dict[str, Any]]:
    """Read target regional CSV files from S3 raw/ prefix."""
    prefix = core.normalize_prefix(raw_prefix)
    inputs: List[Dict[str, Any]] = []
    regions_cfg = configs["regional_mappings"]["regions"]
    for region in target_regions:
        filename = regions_cfg[region]["source_file"]
        s3_key = f"{prefix}{filename}"
        uri = core.build_s3_uri(bucket, s3_key)
        LOGGER.info("Reading %s dataset from %s", region, uri)
        try:
            response = s3_client.get_object(Bucket=bucket, Key=s3_key)
            raw_bytes = response["Body"].read()
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "Unknown")
            if code in ("NoSuchKey", "404"):
                raise FileNotFoundError(f"Missing regional CSV dataset in S3: {uri}") from exc
            raise RuntimeError(f"S3 error ({code}) reading dataset {uri}: {exc}") from exc
        except (NoCredentialsError, BotoCoreError) as exc:
            raise RuntimeError(f"AWS error reading dataset {uri}: {exc}") from exc

        detected_region = identify_region_from_filename(filename, configs["regional_mappings"])
        inputs.append(
            {
                "region": detected_region,
                "source_filename": filename,
                "source_file": uri,
                "raw_bytes": raw_bytes,
                "content_sha256": compute_sha256_bytes(raw_bytes),
            }
        )
    return inputs


# ---------------------------------------------------------------------------
# Transformation & validation pipeline (reuses glue/policysync_etl.py)
### performing etl
# ---------------------------------------------------------------------------


def transform_and_validate_inputs(
    regional_inputs: Sequence[Dict[str, Any]],
    configs: Dict[str, Dict[str, Any]],
    processed_at: Optional[dt.datetime] = None,
) -> Dict[str, Any]:
    """Run mapping, normalization, R001-R017 validation, and deduplication across inputs."""
    ts = processed_at or dt.datetime.now(dt.timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)

    region_hashes = {item["region"]: item["content_sha256"] for item in regional_inputs}
    run_batch_id = build_run_batch_id(region_hashes)

    all_mapped: List[Dict[str, Any]] = []
    region_meta: Dict[str, Dict[str, Any]] = {}

    for item in regional_inputs:
        region = item["region"]
        source_filename = item["source_filename"]
        source_file = item["source_file"]
        content_sha256 = item["content_sha256"]
        region_batch_id = build_region_batch_id(region, content_sha256)

        region_cfg = configs["regional_mappings"]["regions"][region]
        expected_cols = list(region_cfg["expected_source_columns"])

        df = read_csv_bytes_to_dataframe(item["raw_bytes"], source_file)
        missing_cols = [c for c in expected_cols if c not in df.columns]
        if missing_cols:
            raise ValueError(
                f"Source dataset '{source_file}' is missing expected column(s): {missing_cols}"
            )

        # Restrict JSON raw snapshot to expected columns (preserves column order and nulls)
        records_iter = df[expected_cols].to_dict(orient="records")
        for row_num, raw_row in enumerate(records_iter, start=1):
            mapped = core.map_and_validate_record(
                raw_row=raw_row,
                region=region,
                source_filename=source_filename,
                source_record_number=row_num,
                batch_id=region_batch_id,
                configs=configs,
            )
            mapped["source_region"] = region
            mapped["source_file"] = source_file
            mapped["processed_at"] = ts
            mapped["ingestion_timestamp"] = ts
            all_mapped.append(mapped)

        region_meta[region] = {
            "source_filename": source_filename,
            "source_path": source_file,
            "content_sha256": content_sha256,
            "region_batch_id": region_batch_id,
            "input_records": len(records_iter),
        }

    # Dataset-wide duplicate detection (R003_DUPLICATE_POLICY_ID) via shared helper
    checked_records = core.apply_duplicate_policy_id_check(all_mapped)

    valid_records = [r for r in checked_records if not r["error_codes"]]
    quarantined_records = [r for r in checked_records if r["error_codes"]]

    # Verify strict accounting invariant
    total_input = sum(m["input_records"] for m in region_meta.values())
    if total_input != len(checked_records) or total_input != len(valid_records) + len(quarantined_records):
        raise AssertionError(
            f"Record accounting mismatch: input={total_input}, "
            f"mapped={len(checked_records)}, valid={len(valid_records)}, "
            f"quarantined={len(quarantined_records)}"
        )

    # Aggregate actual per-region and global counts
    global_errors: Counter[str] = Counter()
    global_warnings: Counter[str] = Counter()
    region_stats: Dict[str, Dict[str, Any]] = {}

    for region, meta in region_meta.items():
        r_recs = [r for r in checked_records if r["region"] == region]
        r_valid = [r for r in r_recs if not r["error_codes"]]
        r_quar = [r for r in r_recs if r["error_codes"]]
        r_warn_rows = [r for r in r_recs if r["warning_codes"]]

        if len(r_recs) != len(r_valid) + len(r_quar):
            raise AssertionError(f"Per-region accounting mismatch for '{region}'")

        r_err_counts: Counter[str] = Counter()
        r_warn_counts: Counter[str] = Counter()
        for r in r_quar:
            r_err_counts.update(r["error_codes"])
        for r in r_warn_rows:
            r_warn_counts.update(r["warning_codes"])

        global_errors.update(r_err_counts)
        global_warnings.update(r_warn_counts)

        inp = len(r_recs)
        val = len(r_valid)
        region_stats[region] = {
            "region_batch_id": meta["region_batch_id"],
            "content_sha256": meta["content_sha256"],
            "source_filename": meta["source_filename"],
            "source_path": meta["source_path"],
            "input_records": inp,
            "valid_records": val,
            "quarantined_records": len(r_quar),
            "validation_pass_rate_pct": round((val / inp) * 100.0, 2) if inp > 0 else 0.0,
            "warning_records": len(r_warn_rows),
            "quarantine_reason_counts": dict(sorted(r_err_counts.items())),
            "warning_counts": dict(sorted(r_warn_counts.items())),
        }

    # Build Pandas DataFrames for downstream inspection/testing as well
    valid_df = pd.DataFrame(valid_records) if valid_records else pd.DataFrame()
    quarantine_df = pd.DataFrame(quarantined_records) if quarantined_records else pd.DataFrame()

    return {
        "run_batch_id": run_batch_id,
        "processed_at": ts,
        "valid_records": valid_records,
        "quarantined_records": quarantined_records,
        "valid_df": valid_df,
        "quarantine_df": quarantine_df,
        "region_stats": region_stats,
        "global_error_counts": dict(sorted(global_errors.items())),
        "global_warning_counts": dict(sorted(global_warnings.items())),
    }


# ---------------------------------------------------------------------------
# PyArrow conversion & idempotent Parquet/JSON writers
# ---------------------------------------------------------------------------


def _records_to_processed_table(records: Sequence[Dict[str, Any]]) -> pa.Table:
    columns: Dict[str, List[Any]] = {field.name: [] for field in PROCESSED_ARROW_SCHEMA}
    for r in records:
        columns["policy_id"].append(r["policy_id"])
        columns["customer_id"].append(r["customer_id"])
        columns["customer_name"].append(r["customer_name"])
        columns["policy_type"].append(r["policy_type"])
        columns["premium_amount"].append(Decimal(r["premium_amount"]))
        columns["currency"].append(r["currency"])
        columns["start_date"].append(dt.date.fromisoformat(r["start_date"]))
        columns["end_date"].append(dt.date.fromisoformat(r["end_date"]))
        columns["status"].append(r["status"])
        columns["postcode"].append(r["postcode"])
        columns["city"].append(r["city"])
        columns["broker_code"].append(r["broker_code"])
        columns["renewal_flag"].append(r["renewal_flag"])
        columns["source_region"].append(r["source_region"])
        columns["source_file"].append(r["source_file"])
        columns["source_filename"].append(r["source_filename"])
        columns["source_record_number"].append(int(r["source_record_number"]))
        columns["batch_id"].append(r["batch_id"])
        columns["processed_at"].append(r["processed_at"])
        columns["ingestion_timestamp"].append(r["ingestion_timestamp"])
    return pa.Table.from_pydict(columns, schema=PROCESSED_ARROW_SCHEMA)


def _records_to_quarantine_table(records: Sequence[Dict[str, Any]]) -> pa.Table:
    columns: Dict[str, List[Any]] = {field.name: [] for field in QUARANTINE_ARROW_SCHEMA}
    for r in records:
        codes = list(r["error_codes"])
        primary = codes[0]
        columns["policy_id"].append(r["policy_id"])
        columns["error_code"].append(primary)
        columns["error_codes"].append(codes)
        columns["quarantine_reason"].append(primary)
        columns["quarantine_reasons"].append(codes)
        columns["error_messages"].append(list(r["error_messages"]))
        columns["warning_codes"].append(list(r["warning_codes"]))
        columns["original_record_json"].append(r["original_record_json"])
        columns["source_region"].append(r["source_region"])
        columns["source_file"].append(r["source_file"])
        columns["source_filename"].append(r["source_filename"])
        columns["source_record_number"].append(int(r["source_record_number"]))
        columns["batch_id"].append(r["batch_id"])
        columns["processed_at"].append(r["processed_at"])
        columns["ingestion_timestamp"].append(r["ingestion_timestamp"])
    return pa.Table.from_pydict(columns, schema=QUARANTINE_ARROW_SCHEMA)


def _table_to_snappy_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy", use_dictionary=True)
    return buf.getvalue()


def _replace_local_partition(base_dir: Path, region: str, table: Optional[pa.Table]) -> Optional[str]:
    """Idempotently replace a local region=<Region>/ Parquet partition."""
    part_dir = base_dir / f"region={region}"
    if part_dir.exists():
        shutil.rmtree(part_dir)
    if table is None or table.num_rows == 0:
        return None
    part_dir.mkdir(parents=True, exist_ok=True)
    out_file = part_dir / "part-00000.parquet"
    out_file.write_bytes(_table_to_snappy_parquet_bytes(table))
    return str(out_file)


def _delete_s3_prefix_objects(s3_client: Any, bucket: str, prefix: str) -> None:
    """Delete all existing objects under a partition prefix before rewriting (idempotency)."""
    continuation_token: Optional[str] = None
    while True:
        list_kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            list_kwargs["ContinuationToken"] = continuation_token
        resp = s3_client.list_objects_v2(**list_kwargs)
        contents = resp.get("Contents", [])
        if contents:
            delete_keys = [{"Key": obj["Key"]} for obj in contents]
            s3_client.delete_objects(Bucket=bucket, Delete={"Objects": delete_keys, "Quiet": True})
        if not resp.get("IsTruncated"):
            break
        continuation_token = resp.get("NextContinuationToken")


def _replace_s3_partition(
    s3_client: Any,
    bucket: str,
    base_prefix: str,
    region: str,
    table: Optional[pa.Table],
) -> Optional[str]:
    """Idempotently replace an S3 region=<Region>/ Parquet partition."""
    norm_base = core.normalize_prefix(base_prefix)
    part_prefix = f"{norm_base}region={region}/"
    try:
        _delete_s3_prefix_objects(s3_client, bucket, part_prefix)
        if table is None or table.num_rows == 0:
            return None
        key = f"{part_prefix}part-00000.parquet"
        body = _table_to_snappy_parquet_bytes(table)
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType="application/octet-stream",
        )
        return core.build_s3_uri(bucket, key)
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        raise RuntimeError(
            f"Failed writing Parquet partition to {core.build_s3_uri(bucket, part_prefix)}: {exc}"
        ) from exc


# ---------------------------------------------------------------------------
# End-to-end orchestration
# ---------------------------------------------------------------------------


def run_pandas_etl(
    *,
    mode: str = "local",
    bucket: str = DEFAULT_S3_BUCKET,
    aws_region: str = DEFAULT_AWS_REGION,
    aws_profile: Optional[str] = DEFAULT_AWS_PROFILE,
    raw_prefix: str = core.DEFAULT_RAW_PREFIX,
    config_prefix: str = core.DEFAULT_CONFIG_PREFIX,
    processed_prefix: str = core.DEFAULT_PROCESSED_PREFIX,
    quarantine_prefix: str = core.DEFAULT_QUARANTINE_PREFIX,
    audit_prefix: str = core.DEFAULT_AUDIT_PREFIX,
    data_dir: Path = DEFAULT_LOCAL_DATA_DIR,
    config_dir: Path = DEFAULT_LOCAL_CONFIG_DIR,
    output_dir: Path = DEFAULT_LOCAL_OUTPUT_DIR,
    target_regions_arg: str = "",
    s3_client: Any = None,
) -> Dict[str, Any]:
    """Run the PolicySync Python + Pandas ETL pipeline in 'local' or 's3' mode."""
    mode_norm = mode.strip().lower()
    if mode_norm not in ("local", "s3"):
        raise ValueError(f"Unsupported mode '{mode}'. Choose 'local' or 's3'.")

    started_at = dt.datetime.now(dt.timezone.utc)

    if mode_norm == "s3":
        client = s3_client if s3_client is not None else create_s3_client(aws_profile, aws_region)
        configs = load_configs_s3(bucket, config_prefix, client)
        target_regions = core.resolve_target_regions(configs["regional_mappings"], target_regions_arg)
        regional_inputs = load_regional_csvs_s3(bucket, raw_prefix, configs, target_regions, client)
        processed_path = core.build_s3_uri(bucket, core.normalize_prefix(processed_prefix))
        quarantine_path = core.build_s3_uri(bucket, core.normalize_prefix(quarantine_prefix))
        raw_loc = core.normalize_prefix(raw_prefix)
        cfg_loc = core.normalize_prefix(config_prefix)
    else:
        client = None
        configs = load_configs_local(config_dir)
        target_regions = core.resolve_target_regions(configs["regional_mappings"], target_regions_arg)
        regional_inputs = load_regional_csvs_local(data_dir, configs, target_regions)
        processed_dir = output_dir / "processed"
        quarantine_dir = output_dir / "quarantine"
        processed_path = str(processed_dir)
        quarantine_path = str(quarantine_dir)
        raw_loc = str(data_dir)
        cfg_loc = str(config_dir)

    result = transform_and_validate_inputs(regional_inputs, configs, processed_at=started_at)
    run_batch_id = result["run_batch_id"]
    valid_records = result["valid_records"]
    quarantined_records = result["quarantined_records"]

    # Partition & write Snappy Parquet idempotently per region
    processed_files: List[str] = []
    quarantine_files: List[str] = []
    for region in target_regions:
        r_valid = [r for r in valid_records if r["region"] == region]
        r_quar = [r for r in quarantined_records if r["region"] == region]

        valid_table = _records_to_processed_table(r_valid) if r_valid else None
        quar_table = _records_to_quarantine_table(r_quar) if r_quar else None

        if mode_norm == "s3":
            pf = _replace_s3_partition(client, bucket, processed_prefix, region, valid_table)
            qf = _replace_s3_partition(client, bucket, quarantine_prefix, region, quar_table)
        else:
            pf = _replace_local_partition(output_dir / "processed", region, valid_table)
            qf = _replace_local_partition(output_dir / "quarantine", region, quar_table)

        if pf:
            processed_files.append(pf)
        if qf:
            quarantine_files.append(qf)

    audit_key = f"{core.normalize_prefix(audit_prefix)}batch_id={run_batch_id}/processing_summary.json"
    if mode_norm == "s3":
        audit_path = core.build_s3_uri(bucket, audit_key)
    else:
        audit_file = output_dir / "audit" / f"batch_id={run_batch_id}" / "processing_summary.json"
        audit_path = str(audit_file)

    completed_at = dt.datetime.now(dt.timezone.utc)
    summary = core.build_audit_summary(
        batch_id=run_batch_id,
        job_name="policysync-pandas-etl",
        bucket=bucket if mode_norm == "s3" else str(output_dir),
        raw_prefix=raw_loc,
        config_prefix=cfg_loc,
        processed_path=processed_path,
        quarantine_path=quarantine_path,
        audit_path=audit_path,
        started_at=started_at,
        completed_at=completed_at,
        configs=configs,
        region_stats=result["region_stats"],
        global_error_counts=result["global_error_counts"],
        global_warning_counts=result["global_warning_counts"],
    )
    summary["execution_mode"] = mode_norm
    if mode_norm == "local":
        summary["storage"] = {
            "local_output_directory": str(output_dir),
            "raw_prefix": raw_loc,
            "config_prefix": cfg_loc,
            "processed_path": processed_path,
            "quarantine_path": quarantine_path,
            "audit_path": audit_path,
        }
    summary["processed_files"] = processed_files
    summary["quarantine_files"] = quarantine_files

    if mode_norm == "s3":
        try:
            core.write_json_to_s3(bucket, audit_key, summary, aws_region=aws_region, s3_client=client)
        except (ClientError, NoCredentialsError, BotoCoreError) as exc:
            raise RuntimeError(f"Failed writing audit summary to {audit_path}: {exc}") from exc
    else:
        audit_file.parent.mkdir(parents=True, exist_ok=True)
        audit_file.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    LOGGER.info(
        "Batch %s (%s) completed: input=%d valid=%d quarantined=%d pass_rate=%.2f%%",
        run_batch_id,
        mode_norm,
        summary["totals"]["input_records"],
        summary["totals"]["valid_records"],
        summary["totals"]["quarantined_records"],
        summary["totals"]["validation_pass_rate_pct"],
    )
    return summary


def _list_s3_prefix_sizes(s3_client: Any, bucket: str, prefix: str) -> Dict[str, int]:
    """List object keys and sizes under an S3 prefix."""
    found: Dict[str, int] = {}
    continuation_token: Optional[str] = None
    while True:
        list_kwargs: Dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            list_kwargs["ContinuationToken"] = continuation_token
        resp = s3_client.list_objects_v2(**list_kwargs)
        for obj in resp.get("Contents", []):
            found[obj["Key"]] = int(obj["Size"])
        if not resp.get("IsTruncated"):
            break
        continuation_token = resp.get("NextContinuationToken")
    return found


def upload_local_outputs_to_s3(
    *,
    output_dir: Path = DEFAULT_LOCAL_OUTPUT_DIR,
    bucket: str = DEFAULT_S3_BUCKET,
    aws_region: str = DEFAULT_AWS_REGION,
    aws_profile: Optional[str] = DEFAULT_AWS_PROFILE,
    processed_prefix: str = core.DEFAULT_PROCESSED_PREFIX,
    quarantine_prefix: str = core.DEFAULT_QUARANTINE_PREFIX,
    audit_prefix: str = core.DEFAULT_AUDIT_PREFIX,
    s3_client: Any = None,
) -> Dict[str, Any]:
    """Upload local output/{processed,quarantine,audit}/ folders to S3 without deleting data.

    Only uploads files inside the three approved output directories. Never uploads or deletes
    raw/ or config/ objects, and verifies every uploaded key and byte size via S3 listing.
    """
    if not output_dir.exists():
        raise FileNotFoundError(f"Local output directory not found: {output_dir}")

    client = s3_client if s3_client is not None else create_s3_client(aws_profile, aws_region)
    targets = [
        ("processed", output_dir / "processed", core.normalize_prefix(processed_prefix)),
        ("quarantine", output_dir / "quarantine", core.normalize_prefix(quarantine_prefix)),
        ("audit", output_dir / "audit", core.normalize_prefix(audit_prefix)),
    ]

    uploaded_objects: List[Dict[str, Any]] = []
    failures: List[Dict[str, str]] = []
    counts_by_prefix: Dict[str, int] = {}

    for label, local_root, s3_prefix in targets:
        if not local_root.is_dir():
            raise FileNotFoundError(f"Required local output subfolder not found: {local_root}")
        files = sorted(p for p in local_root.rglob("*") if p.is_file())
        counts_by_prefix[label] = 0
        for local_file in files:
            rel_posix = local_file.relative_to(local_root).as_posix()
            s3_key = f"{s3_prefix}{rel_posix}"
            uri = core.build_s3_uri(bucket, s3_key)
            content_type = (
                "application/json"
                if local_file.suffix.lower() == ".json"
                else "application/octet-stream"
            )
            data = local_file.read_bytes()
            try:
                client.put_object(
                    Bucket=bucket,
                    Key=s3_key,
                    Body=data,
                    ContentType=content_type,
                )
                uploaded_objects.append(
                    {
                        "category": label,
                        "local_path": str(local_file),
                        "s3_key": s3_key,
                        "s3_uri": uri,
                        "size_bytes": len(data),
                    }
                )
                counts_by_prefix[label] += 1
                LOGGER.info("Uploaded %s (%d bytes)", uri, len(data))
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                failures.append({"s3_uri": uri, "error": str(exc)})
                LOGGER.error("Failed uploading %s: %s", uri, exc)

    # Verify every uploaded object via S3 list_objects_v2
    remote_sizes: Dict[str, int] = {}
    for _, _, s3_prefix in targets:
        try:
            remote_sizes.update(_list_s3_prefix_sizes(client, bucket, s3_prefix))
        except (ClientError, NoCredentialsError, BotoCoreError) as exc:
            failures.append(
                {
                    "s3_uri": core.build_s3_uri(bucket, s3_prefix),
                    "error": f"Verification listing failed: {exc}",
                }
            )

    verified_count = 0
    for item in uploaded_objects:
        remote_size = remote_sizes.get(item["s3_key"])
        is_ok = remote_size == item["size_bytes"]
        item["verified"] = is_ok
        item["remote_size_bytes"] = remote_size
        if is_ok:
            verified_count += 1
        else:
            failures.append(
                {
                    "s3_uri": item["s3_uri"],
                    "error": f"Verification mismatch: local={item['size_bytes']} remote={remote_size}",
                }
            )

    report = {
        "bucket": bucket,
        "aws_region": aws_region,
        "uploaded_count": len(uploaded_objects),
        "verified_count": verified_count,
        "failed_count": len(failures),
        "counts_by_prefix": counts_by_prefix,
        "total_bytes": sum(i["size_bytes"] for i in uploaded_objects),
        "uploaded_objects": uploaded_objects,
        "failures": failures,
    }
    LOGGER.info(
        "Upload summary: uploaded=%d verified=%d failed=%d total_bytes=%d",
        report["uploaded_count"],
        report["verified_count"],
        report["failed_count"],
        report["total_bytes"],
    )
    return report


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PolicySync Python + Pandas ETL Runner")
    parser.add_argument("--mode", choices=["local", "s3", "upload"], default="local")
    parser.add_argument("--bucket", default=DEFAULT_S3_BUCKET)
    parser.add_argument("--aws-region", default=DEFAULT_AWS_REGION)
    parser.add_argument("--profile", default=DEFAULT_AWS_PROFILE)
    parser.add_argument("--raw-prefix", default=core.DEFAULT_RAW_PREFIX)
    parser.add_argument("--config-prefix", default=core.DEFAULT_CONFIG_PREFIX)
    parser.add_argument("--processed-prefix", default=core.DEFAULT_PROCESSED_PREFIX)
    parser.add_argument("--quarantine-prefix", default=core.DEFAULT_QUARANTINE_PREFIX)
    parser.add_argument("--audit-prefix", default=core.DEFAULT_AUDIT_PREFIX)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_LOCAL_DATA_DIR)
    parser.add_argument("--config-dir", type=Path, default=DEFAULT_LOCAL_CONFIG_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_LOCAL_OUTPUT_DIR)
    parser.add_argument("--target-regions", default="")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    if args.mode == "upload":
        report = upload_local_outputs_to_s3(
            output_dir=args.output_dir,
            bucket=args.bucket,
            aws_region=args.aws_region,
            aws_profile=args.profile,
            processed_prefix=args.processed_prefix,
            quarantine_prefix=args.quarantine_prefix,
            audit_prefix=args.audit_prefix,
        )
        return 0 if report["failed_count"] == 0 else 1
    run_pandas_etl(
        mode=args.mode,
        bucket=args.bucket,
        aws_region=args.aws_region,
        aws_profile=args.profile,
        raw_prefix=args.raw_prefix,
        config_prefix=args.config_prefix,
        processed_prefix=args.processed_prefix,
        quarantine_prefix=args.quarantine_prefix,
        audit_prefix=args.audit_prefix,
        data_dir=args.data_dir,
        config_dir=args.config_dir,
        output_dir=args.output_dir,
        target_regions_arg=args.target_regions,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
