"""PolicySync Business Analytics Layer.

Reads validated (processed) and rejected (quarantined) Parquet outputs alongside the
batch processing summary JSON from local output/ directories, performs business and
data quality analyses strictly from actual data, verifies reconciliation against the
audit summary, and writes structured JSON, CSV, and Markdown deliverables to
output/analytics/.

Does NOT modify existing ETL scripts, configs, datasets, Parquet files, or AWS/S3.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd
import pyarrow.parquet as pq

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT_DIR = ROOT_DIR / "output"
DEFAULT_ANALYTICS_DIR = DEFAULT_OUTPUT_DIR / "analytics"

LOGGER = logging.getLogger("policysync.analytics")
if not LOGGER.handlers:
    _handler = logging.StreamHandler(sys.stdout)
    _handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s"))
    LOGGER.addHandler(_handler)
LOGGER.setLevel(logging.INFO)


# ---------------------------------------------------------------------------
# Readers (safe, read-only)
###
# ---------------------------------------------------------------------------


def _extract_region_from_path(parquet_path: Path) -> Optional[str]:
    for part in parquet_path.parts:
        if part.startswith("region="):
            return part.split("=", 1)[1]
    return None


def read_partitioned_parquet(base_dir: Path, label: str) -> pd.DataFrame:
    """Read all Parquet files beneath a Hive-partitioned directory into one DataFrame."""
    if not base_dir.exists():
        raise FileNotFoundError(f"{label} directory not found: {base_dir}")

    files = sorted(p for p in base_dir.rglob("*.parquet") if p.is_file())
    if not files:
        raise FileNotFoundError(f"No Parquet files found under {label} directory: {base_dir}")

    frames: List[pd.DataFrame] = []
    for pf_path in files:
        with pq.ParquetFile(pf_path) as pf:
            df = pf.read().to_pandas()
        part_region = _extract_region_from_path(pf_path)
        if "region" not in df.columns:
            if part_region is not None:
                df["region"] = part_region
            elif "source_region" in df.columns:
                df["region"] = df["source_region"]
            else:
                df["region"] = "UNKNOWN"
        frames.append(df)

    combined = pd.concat(frames, ignore_index=True)
    LOGGER.info("Loaded %d row(s) from %d %s Parquet file(s)", len(combined), len(files), label)
    return combined


def read_latest_audit_summary(audit_dir: Path) -> Tuple[Dict[str, Any], Path]:
    """Read the latest processing_summary.json from output/audit/."""
    if not audit_dir.exists():
        raise FileNotFoundError(f"Audit directory not found: {audit_dir}")

    candidates = sorted(
        (p for p in audit_dir.rglob("processing_summary.json") if p.is_file()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not candidates:
        raise FileNotFoundError(f"No processing_summary.json found under: {audit_dir}")

    summary_path = candidates[0]
    try:
        data = json.loads(summary_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in audit summary '{summary_path}': {exc}") from exc

    LOGGER.info("Loaded audit summary from %s (batch_id=%s)", summary_path, data.get("batch_id"))
    return data, summary_path


# ---------------------------------------------------------------------------
# Safe numeric / date / list helpers
### 
# ---------------------------------------------------------------------------


def _to_decimal_safe(val: Any) -> Optional[Decimal]:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    if isinstance(val, Decimal):
        return val
    try:
        if pd.isna(val):
            return None
        return Decimal(str(val))
    except Exception:
        return None


def _safe_premium_series(df: pd.DataFrame) -> pd.Series:
    if df.empty or "premium_amount" not in df.columns:
        return pd.Series(dtype="float64")
    return pd.to_numeric(df["premium_amount"], errors="coerce")


def _safe_pct(num: float, denom: float) -> float:
    return round((num / denom) * 100.0, 2) if denom > 0 else 0.0


def _round2(val: Any) -> Optional[float]:
    if val is None or pd.isna(val):
        return None
    return round(float(val), 2)


# ---------------------------------------------------------------------------
# Core analytical computations
# ---------------------------------------------------------------------------


def compute_regional_distribution(
    processed_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
) -> pd.DataFrame:
    p_counts = (
        processed_df.groupby("region", dropna=False).size().rename("valid_policies")
        if not processed_df.empty
        else pd.Series(dtype="int64", name="valid_policies")
    )
    q_counts = (
        quarantine_df.groupby("region", dropna=False).size().rename("quarantined_policies")
        if not quarantine_df.empty
        else pd.Series(dtype="int64", name="quarantined_policies")
    )
    merged = pd.concat([p_counts, q_counts], axis=1).fillna(0).astype(int).reset_index()
    merged = merged.rename(columns={"index": "region"})
    merged["total_records"] = merged["valid_policies"] + merged["quarantined_policies"]

    total_valid = int(merged["valid_policies"].sum())
    total_all = int(merged["total_records"].sum())

    merged["valid_pct"] = merged.apply(
        lambda r: _safe_pct(r["valid_policies"], r["total_records"]), axis=1
    )
    merged["rejected_pct"] = merged.apply(
        lambda r: _safe_pct(r["quarantined_policies"], r["total_records"]), axis=1
    )
    merged["share_of_valid_pct"] = merged["valid_policies"].apply(
        lambda v: _safe_pct(v, total_valid)
    )
    merged["share_of_total_pct"] = merged["total_records"].apply(
        lambda v: _safe_pct(v, total_all)
    )
    merged = merged.sort_values("region").reset_index(drop=True)
    return merged


def compute_premium_by_region(processed_df: pd.DataFrame) -> pd.DataFrame:
    if processed_df.empty:
        return pd.DataFrame(
            columns=[
                "region",
                "currency",
                "valid_policies",
                "non_null_premium_count",
                "missing_premium_count",
                "total_premium",
                "avg_premium",
                "median_premium",
                "min_premium",
                "max_premium",
                "stddev_premium",
                "share_of_total_premium_pct",
            ]
        )

    work = processed_df.copy()
    work["_prem_float"] = _safe_premium_series(work)
    work["_prem_dec"] = work["premium_amount"].apply(_to_decimal_safe)
    work["_currency"] = work["currency"].fillna("UNKNOWN") if "currency" in work.columns else "UNKNOWN"

    rows: List[Dict[str, Any]] = []
    grand_total_dec = sum((d for d in work["_prem_dec"] if d is not None), Decimal("0.00"))
    grand_total_float = float(grand_total_dec)

    for region, grp in work.groupby("region", dropna=False):
        decs = [d for d in grp["_prem_dec"] if d is not None]
        valid_floats = grp["_prem_float"].dropna()
        tot_dec = sum(decs, Decimal("0.00"))
        currencies = sorted(set(str(c) for c in grp["_currency"].dropna().unique()))
        rows.append(
            {
                "region": str(region),
                "currency": ",".join(currencies) if currencies else "UNKNOWN",
                "valid_policies": int(len(grp)),
                "non_null_premium_count": int(len(valid_floats)),
                "missing_premium_count": int(grp["_prem_float"].isna().sum()),
                "total_premium": float(tot_dec.quantize(Decimal("0.01"))),
                "avg_premium": _round2(valid_floats.mean()) if len(valid_floats) else None,
                "median_premium": _round2(valid_floats.median()) if len(valid_floats) else None,
                "min_premium": float(min(decs)) if decs else None,
                "max_premium": float(max(decs)) if decs else None,
                "stddev_premium": _round2(valid_floats.std(ddof=1)) if len(valid_floats) > 1 else None,
                "share_of_total_premium_pct": _safe_pct(float(tot_dec), grand_total_float),
            }
        )

    all_floats = work["_prem_float"].dropna()
    all_decs = [d for d in work["_prem_dec"] if d is not None]
    all_currencies = sorted(set(str(c) for c in work["_currency"].dropna().unique()))
    rows.sort(key=lambda r: r["total_premium"], reverse=True)
    rows.append(
        {
            "region": "TOTAL",
            "currency": ",".join(all_currencies) if all_currencies else "UNKNOWN",
            "valid_policies": int(len(work)),
            "non_null_premium_count": int(len(all_floats)),
            "missing_premium_count": int(work["_prem_float"].isna().sum()),
            "total_premium": float(grand_total_dec.quantize(Decimal("0.01"))),
            "avg_premium": _round2(all_floats.mean()) if len(all_floats) else None,
            "median_premium": _round2(all_floats.median()) if len(all_floats) else None,
            "min_premium": float(min(all_decs)) if all_decs else None,
            "max_premium": float(max(all_decs)) if all_decs else None,
            "stddev_premium": _round2(all_floats.std(ddof=1)) if len(all_floats) > 1 else None,
            "share_of_total_premium_pct": 100.0 if grand_total_float > 0 else 0.0,
        }
    )
    return pd.DataFrame(rows)


def compute_category_distribution(
    processed_df: pd.DataFrame,
    column: str,
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """Compute overall and per-region count & premium distribution for a categorical column."""
    if processed_df.empty or column not in processed_df.columns:
        empty_overall = pd.DataFrame(
            columns=[column, "policy_count", "pct_of_valid", "total_premium", "avg_premium"]
        )
        empty_regional = pd.DataFrame(
            columns=["region", column, "policy_count", "pct_of_region", "total_premium", "avg_premium"]
        )
        return empty_overall, empty_regional

    work = processed_df.copy()
    work["_prem_float"] = _safe_premium_series(work)
    work[column] = work[column].fillna("(Missing)").astype(str)

    overall = (
        work.groupby(column, dropna=False)
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("_prem_float", "sum"),
            avg_premium=("_prem_float", "mean"),
        )
        .reset_index()
    )
    total_count = int(overall["policy_count"].sum())
    overall["pct_of_valid"] = overall["policy_count"].apply(lambda c: _safe_pct(c, total_count))
    overall["total_premium"] = overall["total_premium"].round(2)
    overall["avg_premium"] = overall["avg_premium"].round(2)
    overall = overall[[column, "policy_count", "pct_of_valid", "total_premium", "avg_premium"]]
    overall = overall.sort_values(["policy_count", column], ascending=[False, True]).reset_index(drop=True)

    regional = (
        work.groupby(["region", column], dropna=False)
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("_prem_float", "sum"),
            avg_premium=("_prem_float", "mean"),
        )
        .reset_index()
    )
    reg_totals = regional.groupby("region")["policy_count"].transform("sum")
    regional["pct_of_region"] = [
        _safe_pct(c, t) for c, t in zip(regional["policy_count"], reg_totals)
    ]
    regional["total_premium"] = regional["total_premium"].round(2)
    regional["avg_premium"] = regional["avg_premium"].round(2)
    regional = regional[["region", column, "policy_count", "pct_of_region", "total_premium", "avg_premium"]]
    regional = regional.sort_values(["region", "policy_count", column], ascending=[True, False, True]).reset_index(drop=True)
    return overall, regional


def compute_validation_errors(
    quarantine_df: pd.DataFrame,
    total_input_records: int,
) -> Tuple[pd.DataFrame, pd.DataFrame, int]:
    """Explode error_codes arrays to count every validation rule failure accurately."""
    if quarantine_df.empty:
        return (
            pd.DataFrame(columns=["error_code", "failure_count", "pct_of_failures", "pct_of_input_records"]),
            pd.DataFrame(columns=["region", "error_code", "failure_count", "pct_of_region_failures"]),
            0,
        )

    exploded_rows: List[Tuple[str, str]] = []
    multi_error_rows = 0

    for _, row in quarantine_df.iterrows():
        region = str(row.get("region", "UNKNOWN"))
        codes = row.get("error_codes")
        if codes is None or (isinstance(codes, float) and pd.isna(codes)):
            fallback = row.get("error_code")
            code_list = [str(fallback)] if fallback is not None and not pd.isna(fallback) else ["UNKNOWN"]
        else:
            code_list = [str(c) for c in list(codes)]
            if not code_list:
                code_list = ["UNKNOWN"]

        if len(code_list) > 1:
            multi_error_rows += 1
        for code in code_list:
            exploded_rows.append((region, code))

    exp_df = pd.DataFrame(exploded_rows, columns=["region", "error_code"])
    total_failures = int(len(exp_df))

    overall = (
        exp_df.groupby("error_code")
        .size()
        .reset_index(name="failure_count")
        .sort_values(["failure_count", "error_code"], ascending=[False, True])
        .reset_index(drop=True)
    )
    overall["pct_of_failures"] = overall["failure_count"].apply(lambda c: _safe_pct(c, total_failures))
    overall["pct_of_input_records"] = overall["failure_count"].apply(
        lambda c: _safe_pct(c, total_input_records)
    )

    regional = (
        exp_df.groupby(["region", "error_code"])
        .size()
        .reset_index(name="failure_count")
        .sort_values(["region", "failure_count", "error_code"], ascending=[True, False, True])
        .reset_index(drop=True)
    )
    reg_totals = regional.groupby("region")["failure_count"].transform("sum")
    regional["pct_of_region_failures"] = [
        _safe_pct(c, t) for c, t in zip(regional["failure_count"], reg_totals)
    ]
    return overall, regional, multi_error_rows


def compute_monthly_trends(
    processed_df: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame, int]:
    """Compute monthly policy commencement trends (overall and by region)."""
    if processed_df.empty or "start_date" not in processed_df.columns:
        empty_o = pd.DataFrame(columns=["commencement_month", "policy_count", "total_premium", "avg_premium"])
        empty_r = pd.DataFrame(columns=["commencement_month", "region", "policy_count", "total_premium", "avg_premium"])
        return empty_o, empty_r, 0

    work = processed_df.copy()
    parsed_dates = pd.to_datetime(work["start_date"], errors="coerce")
    invalid_date_count = int(parsed_dates.isna().sum())
    work = work[parsed_dates.notna()].copy()
    work["commencement_month"] = parsed_dates[parsed_dates.notna()].dt.strftime("%Y-%m")
    work["_prem_float"] = _safe_premium_series(work)

    overall = (
        work.groupby("commencement_month")
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("_prem_float", "sum"),
            avg_premium=("_prem_float", "mean"),
        )
        .reset_index()
        .sort_values("commencement_month")
        .reset_index(drop=True)
    )
    overall["total_premium"] = overall["total_premium"].round(2)
    overall["avg_premium"] = overall["avg_premium"].round(2)

    regional = (
        work.groupby(["commencement_month", "region"])
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("_prem_float", "sum"),
            avg_premium=("_prem_float", "mean"),
        )
        .reset_index()
        .sort_values(["commencement_month", "region"])
        .reset_index(drop=True)
    )
    regional["total_premium"] = regional["total_premium"].round(2)
    regional["avg_premium"] = regional["avg_premium"].round(2)
    return overall, regional, invalid_date_count


def compute_scotland_optional_summary(processed_df: pd.DataFrame) -> Dict[str, Any]:
    """Summarize Scotland-only optional attributes (city, renewal_flag) from valid rows."""
    sco = processed_df[processed_df["region"] == "Scotland"].copy() if not processed_df.empty else pd.DataFrame()
    if sco.empty:
        return {}

    city_counts = (
        sco["city"].fillna("(Missing)").value_counts().sort_index().to_dict()
        if "city" in sco.columns
        else {}
    )
    renewal_true = int((sco["renewal_flag"] == True).sum()) if "renewal_flag" in sco.columns else 0  # noqa: E712
    renewal_false = int((sco["renewal_flag"] == False).sum()) if "renewal_flag" in sco.columns else 0  # noqa: E712
    renewal_missing = int(sco["renewal_flag"].isna().sum()) if "renewal_flag" in sco.columns else len(sco)
    renewal_denom = renewal_true + renewal_false

    return {
        "valid_scotland_policies": int(len(sco)),
        "city_distribution": {str(k): int(v) for k, v in city_counts.items()},
        "renewal_flag": {
            "true_count": renewal_true,
            "false_count": renewal_false,
            "missing_count": renewal_missing,
            "renewal_rate_pct": _safe_pct(renewal_true, renewal_denom),
        },
    }


def reconcile_with_audit(
    processed_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
    audit_summary: Dict[str, Any],
    regional_dist_df: pd.DataFrame,
) -> Dict[str, Any]:
    """Verify actual Parquet row counts reconcile against the audit summary JSON."""
    discrepancies: List[str] = []

    actual_valid = int(len(processed_df))
    actual_quar = int(len(quarantine_df))
    actual_total = actual_valid + actual_quar

    audit_totals = audit_summary.get("totals", {})
    audit_input = int(audit_totals.get("input_records", 0))
    audit_valid = int(audit_totals.get("valid_records", 0))
    audit_quar = int(audit_totals.get("quarantined_records", 0))

    if actual_valid != audit_valid:
        discrepancies.append(f"Global valid mismatch: parquet={actual_valid} vs audit={audit_valid}")
    if actual_quar != audit_quar:
        discrepancies.append(f"Global quarantine mismatch: parquet={actual_quar} vs audit={audit_quar}")
    if actual_total != audit_input:
        discrepancies.append(f"Global total mismatch: parquet={actual_total} vs audit={audit_input}")

    # Per-region check
    audit_by_region = audit_summary.get("by_region", {})
    parquet_regions = set(regional_dist_df["region"].astype(str).tolist()) if not regional_dist_df.empty else set()
    all_regions = sorted(parquet_regions | set(audit_by_region.keys()))

    per_region_checks: Dict[str, Dict[str, Any]] = {}
    for region in all_regions:
        match = regional_dist_df[regional_dist_df["region"] == region]
        p_val = int(match["valid_policies"].iloc[0]) if not match.empty else 0
        p_qua = int(match["quarantined_policies"].iloc[0]) if not match.empty else 0
        p_tot = p_val + p_qua

        a_reg = audit_by_region.get(region, {})
        a_val = int(a_reg.get("valid_records", 0))
        a_qua = int(a_reg.get("quarantined_records", 0))
        a_tot = int(a_reg.get("input_records", 0))

        ok = (p_val == a_val) and (p_qua == a_qua) and (p_tot == a_tot)
        if not ok:
            discrepancies.append(
                f"Region '{region}' mismatch: parquet=({p_val}/{p_qua}/{p_tot}) vs audit=({a_val}/{a_qua}/{a_tot})"
            )
        per_region_checks[region] = {
            "parquet_valid": p_val,
            "parquet_quarantined": p_qua,
            "parquet_total": p_tot,
            "audit_valid": a_val,
            "audit_quarantined": a_qua,
            "audit_total": a_tot,
            "matches": ok,
        }

    return {
        "reconciles_with_audit": len(discrepancies) == 0,
        "global": {
            "parquet_valid": actual_valid,
            "parquet_quarantined": actual_quar,
            "parquet_total": actual_total,
            "audit_valid": audit_valid,
            "audit_quarantined": audit_quar,
            "audit_input": audit_input,
        },
        "by_region": per_region_checks,
        "discrepancies": discrepancies,
    }


# ---------------------------------------------------------------------------
# Markdown report renderer
# ---------------------------------------------------------------------------


def _df_to_markdown_table(df: pd.DataFrame, columns: Optional[Sequence[str]] = None) -> str:
    if df.empty:
        return "_No records available._"
    cols = list(columns) if columns else list(df.columns)
    header = "| " + " | ".join(cols) + " |"
    sep = "| " + " | ".join("---" for _ in cols) + " |"
    lines = [header, sep]
    for _, row in df[cols].iterrows():
        formatted: List[str] = []
        for col in cols:
            val = row[col]
            if isinstance(val, float):
                formatted.append(f"{val:,.2f}")
            elif isinstance(val, int):
                formatted.append(f"{val:,}")
            else:
                formatted.append(str(val))
        lines.append("| " + " | ".join(formatted) + " |")
    return "\n".join(lines)


def render_markdown_report(summary: Dict[str, Any], tables: Dict[str, pd.DataFrame]) -> str:
    kpis = summary["data_quality_kpis"]
    recon = summary["reconciliation"]
    prem_df = tables["premium_by_region"]
    total_prem_row = prem_df[prem_df["region"] == "TOTAL"]
    total_prem_val = float(total_prem_row["total_premium"].iloc[0]) if not total_prem_row.empty else 0.0
    avg_prem_val = float(total_prem_row["avg_premium"].iloc[0]) if not total_prem_row.empty else 0.0

    # Dynamic highlights from actual computed DataFrames
    non_total_prem = prem_df[prem_df["region"] != "TOTAL"]
    top_prem_region = non_total_prem.iloc[0]["region"] if not non_total_prem.empty else "N/A"
    top_prem_region_val = float(non_total_prem.iloc[0]["total_premium"]) if not non_total_prem.empty else 0.0

    pt_df = tables["policy_type_distribution"]
    top_type = pt_df.iloc[0]["policy_type"] if not pt_df.empty else "N/A"
    top_type_count = int(pt_df.iloc[0]["policy_count"]) if not pt_df.empty else 0

    err_df = tables["validation_error_frequency"]
    top_err_text = (
        f"`{err_df.iloc[0]['error_code']}` ({int(err_df.iloc[0]['failure_count']):,} failures, {err_df.iloc[0]['pct_of_failures']:.2f}%)"
        if not err_df.empty
        else "None"
    )

    m_df = tables["monthly_commencement_trends"]
    if not m_df.empty:
        peak_row = m_df.sort_values("policy_count", ascending=False).iloc[0]
        peak_month_text = f"`{peak_row['commencement_month']}` ({int(peak_row['policy_count']):,} policies, £{peak_row['total_premium']:,.2f})"
        date_span = f"`{m_df['commencement_month'].iloc[0]}` to `{m_df['commencement_month'].iloc[-1]}` ({len(m_df)} months)"
    else:
        peak_month_text = "N/A"
        date_span = "N/A"

    recon_status = "**PASS** — All Parquet totals match the audit summary exactly." if recon["reconciles_with_audit"] else "**FAIL** — Discrepancies detected (see Section 8)."

    scot = summary.get("scotland_optional_summary", {})
    scot_line = ""
    if scot:
        rf = scot["renewal_flag"]
        scot_line = (
            f"- **Scotland auto-renewal rate:** **{rf['renewal_rate_pct']:.2f}%** "
            f"({rf['true_count']:,} true / {rf['false_count']:,} false across {scot['valid_scotland_policies']:,} valid policies)."
        )

    lines = [
        "# PolicySync — Business Insights & Data Quality Report",
        "",
        f"**Batch ID:** `{summary['batch_id']}`  ",
        f"**Generated At (UTC):** `{summary['generated_at']}`  ",
        f"**Audit Reconciliation:** {recon_status}",
        "",
        "---",
        "",
        "## 1. Executive Data Quality KPIs",
        "",
        "| KPI | Value |",
        "| --- | ---: |",
        f"| Total Input Records (Valid + Quarantined) | {kpis['total_records']:,} |",
        f"| Valid Records (`processed/`) | {kpis['valid_records']:,} |",
        f"| Quarantined Records (`quarantine/`) | {kpis['quarantined_records']:,} |",
        f"| Validation Pass Rate | {kpis['validation_pass_rate_pct']:.2f}% |",
        f"| Rejection Rate | {kpis['rejection_rate_pct']:.2f}% |",
        f"| Multi-Error Quarantined Rows | {kpis['multi_error_rows']:,} |",
        f"| Distinct Valid Policy IDs | {kpis['unique_valid_policy_ids']:,} |",
        f"| Total Valid Premium Volume (GBP) | £{total_prem_val:,.2f} |",
        f"| Average Valid Premium (GBP) | £{avg_prem_val:,.2f} |",
        "",
        "### Key Findings",
        f"- **Highest premium region:** **{top_prem_region}** (£{top_prem_region_val:,.2f} total valid premium).",
        f"- **Most common valid policy type:** **{top_type}** ({top_type_count:,} policies).",
        f"- **Top validation failure rule:** {top_err_text}.",
        f"- **Commencement timeline:** {date_span}; peak month {peak_month_text}.",
    ]
    if scot_line:
        lines.append(scot_line)

    lines.extend(
        [
            "",
            "---",
            "",
            "## 2. Regional Policy Distribution",
            "",
            _df_to_markdown_table(tables["regional_policy_distribution"]),
            "",
            "---",
            "",
            "## 3. Premium Summary by Region (GBP)",
            "",
            _df_to_markdown_table(
                tables["premium_by_region"],
                [
                    "region",
                    "valid_policies",
                    "total_premium",
                    "avg_premium",
                    "median_premium",
                    "min_premium",
                    "max_premium",
                    "stddev_premium",
                    "share_of_total_premium_pct",
                ],
            ),
            "",
            "---",
            "",
            "## 4. Policy Type Distribution (Overall)",
            "",
            _df_to_markdown_table(tables["policy_type_distribution"]),
            "",
            "---",
            "",
            "## 5. Policy Status Distribution (Overall)",
            "",
            _df_to_markdown_table(tables["policy_status_distribution"]),
            "",
            "---",
            "",
            "## 6. Validation Error Frequency (Quarantine)",
            "",
            _df_to_markdown_table(tables["validation_error_frequency"]),
            "",
            "---",
            "",
            "## 7. Monthly Policy Commencement Trends (Top 10 by Volume)",
            "",
            _df_to_markdown_table(
                tables["monthly_commencement_trends"]
                .sort_values(["policy_count", "commencement_month"], ascending=[False, True])
                .head(10)
            ),
            "",
            "_Full monthly series (overall and by region) is saved in `monthly_commencement_trends.csv` and `monthly_trends_by_region.csv`._",
            "",
            "---",
            "",
            "## 8. Reconciliation Check vs Audit Summary",
            "",
            "| Region | Parquet Valid | Parquet Quarantined | Parquet Total | Audit Total | Matches |",
            "| --- | ---: | ---: | ---: | ---: | --- |",
        ]
    )

    for region, rc in recon["by_region"].items():
        lines.append(
            f"| {region} | {rc['parquet_valid']:,} | {rc['parquet_quarantined']:,} | "
            f"{rc['parquet_total']:,} | {rc['audit_total']:,} | {'Yes' if rc['matches'] else 'NO'} |"
        )
    g = recon["global"]
    lines.append(
        f"| **TOTAL** | **{g['parquet_valid']:,}** | **{g['parquet_quarantined']:,}** | "
        f"**{g['parquet_total']:,}** | **{g['audit_input']:,}** | "
        f"**{'Yes' if recon['reconciles_with_audit'] else 'NO'}** |"
    )

    if recon["discrepancies"]:
        lines.extend(["", "### Discrepancies Reported"])
        for disc in recon["discrepancies"]:
            lines.append(f"- {disc}")
    else:
        lines.extend(["", "No discrepancies found between Parquet outputs and the audit summary."])

    lines.extend(
        [
            "",
            "---",
            "",
            "## 9. Generated Analytics Files",
            "",
        ]
    )
    for fname in summary.get("output_files", []):
        lines.append(f"- `{fname}`")
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# End-to-end runner
# ---------------------------------------------------------------------------


def run_business_analysis(
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    analytics_dir: Path = DEFAULT_ANALYTICS_DIR,
) -> Dict[str, Any]:
    processed_df = read_partitioned_parquet(output_dir / "processed", "processed")
    quarantine_df = read_partitioned_parquet(output_dir / "quarantine", "quarantine")
    audit_summary, audit_path = read_latest_audit_summary(output_dir / "audit")

    regional_dist_df = compute_regional_distribution(processed_df, quarantine_df)
    premium_region_df = compute_premium_by_region(processed_df)
    policy_type_df, policy_type_region_df = compute_category_distribution(processed_df, "policy_type")
    policy_status_df, policy_status_region_df = compute_category_distribution(processed_df, "status")

    total_records = int(len(processed_df) + len(quarantine_df))
    val_err_df, val_err_region_df, multi_error_rows = compute_validation_errors(
        quarantine_df, total_records
    )
    monthly_df, monthly_region_df, invalid_start_dates = compute_monthly_trends(processed_df)
    scot_summary = compute_scotland_optional_summary(processed_df)
    reconciliation = reconcile_with_audit(processed_df, quarantine_df, audit_summary, regional_dist_df)

    valid_records = int(len(processed_df))
    quarantined_records = int(len(quarantine_df))
    unique_valid_pids = (
        int(processed_df["policy_id"].nunique(dropna=True))
        if not processed_df.empty and "policy_id" in processed_df.columns
        else 0
    )

    kpis = {
        "total_records": total_records,
        "valid_records": valid_records,
        "quarantined_records": quarantined_records,
        "validation_pass_rate_pct": _safe_pct(valid_records, total_records),
        "rejection_rate_pct": _safe_pct(quarantined_records, total_records),
        "unique_valid_policy_ids": unique_valid_pids,
        "multi_error_rows": multi_error_rows,
        "total_error_occurrences": int(val_err_df["failure_count"].sum()) if not val_err_df.empty else 0,
        "unparseable_processed_start_dates": invalid_start_dates,
    }

    tables: Dict[str, pd.DataFrame] = {
        "regional_policy_distribution": regional_dist_df,
        "premium_by_region": premium_region_df,
        "policy_type_distribution": policy_type_df,
        "policy_type_by_region": policy_type_region_df,
        "policy_status_distribution": policy_status_df,
        "policy_status_by_region": policy_status_region_df,
        "validation_error_frequency": val_err_df,
        "validation_errors_by_region": val_err_region_df,
        "monthly_commencement_trends": monthly_df,
        "monthly_trends_by_region": monthly_region_df,
    }

    analytics_dir.mkdir(parents=True, exist_ok=True)
    output_files: List[str] = []

    for name, df in tables.items():
        csv_name = f"{name}.csv"
        df.to_csv(analytics_dir / csv_name, index=False, encoding="utf-8")
        output_files.append(csv_name)

    json_name = "business_analytics_summary.json"
    report_name = "business_insights_report.md"
    output_files.extend([json_name, report_name])

    summary: Dict[str, Any] = {
        "batch_id": audit_summary.get("batch_id", "unknown"),
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "sources": {
            "processed_dir": str(output_dir / "processed"),
            "quarantine_dir": str(output_dir / "quarantine"),
            "audit_file": str(audit_path),
        },
        "data_quality_kpis": kpis,
        "reconciliation": reconciliation,
        "regional_policy_distribution": regional_dist_df.to_dict(orient="records"),
        "premium_by_region": premium_region_df.to_dict(orient="records"),
        "policy_type_distribution": policy_type_df.to_dict(orient="records"),
        "policy_status_distribution": policy_status_df.to_dict(orient="records"),
        "validation_error_frequency": val_err_df.to_dict(orient="records"),
        "monthly_commencement_trends_count": int(len(monthly_df)),
        "scotland_optional_summary": scot_summary,
        "output_files": output_files,
    }

    (analytics_dir / json_name).write_text(json.dumps(summary, indent=2), encoding="utf-8")
    report_md = render_markdown_report(summary, tables)
    (analytics_dir / report_name).write_text(report_md, encoding="utf-8")

    LOGGER.info(
        "Analytics complete: total=%d valid=%d quarantined=%d pass_rate=%.2f%% reconciled=%s",
        total_records,
        valid_records,
        quarantined_records,
        kpis["validation_pass_rate_pct"],
        reconciliation["reconciles_with_audit"],
    )
    return summary


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PolicySync Business Analytics Runner")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--analytics-dir", type=Path, default=DEFAULT_ANALYTICS_DIR)
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    summary = run_business_analysis(output_dir=args.output_dir, analytics_dir=args.analytics_dir)
    if not summary["reconciliation"]["reconciles_with_audit"]:
        LOGGER.warning("Discrepancies detected during reconciliation: %s", summary["reconciliation"]["discrepancies"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
