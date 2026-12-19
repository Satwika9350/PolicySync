"""PolicySync – Insurance Data Intelligence Platform (Streamlit Dashboard).

Reads actual processed/quarantine Parquet files, audit processing_summary.json,
and analytics outputs directly from output/. Zero hardcoded KPIs or fabricated metrics.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import pyarrow.parquet as pq
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT_DIR = ROOT_DIR / "output"
PROCESSED_DIR = DEFAULT_OUTPUT_DIR / "processed"
QUARANTINE_DIR = DEFAULT_OUTPUT_DIR / "quarantine"
AUDIT_DIR = DEFAULT_OUTPUT_DIR / "audit"
ANALYTICS_DIR = DEFAULT_OUTPUT_DIR / "analytics"

# Clean insurance analytics color palette
NAVY = "#0B3C5D"
BLUE = "#1D6FA5"
TEAL = "#0E9F6E"
AMBER = "#D97706"
RED = "#DC2626"
SLATE = "#475569"
REGION_COLORS = {
    "England": "#1D6FA5",
    "Scotland": "#0E9F6E",
    "Wales": "#D97706",
}
STATUS_COLORS = {
    "Active": "#0E9F6E",
    "Pending": "#1D6FA5",
    "Expired": "#64748B",
    "Cancelled": "#DC2626",
    "Lapsed": "#D97706",
}


# ---------------------------------------------------------------------------
# Page setup & custom styling 
####
# ---------------------------------------------------------------------------


def configure_page() -> None:
    st.set_page_config(
        page_title="PolicySync – Insurance Data Intelligence Platform",
        page_icon="🛡️",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(
        """
        <style>
            .block-container {
                padding-top: 1.4rem;
                padding-bottom: 2.2rem;
                max-width: 1450px;
            }
            .ps-hero {
                background: linear-gradient(120deg, #0B3C5D 0%, #165B8A 60%, #0E7490 100%);
                color: #FFFFFF;
                padding: 1.35rem 1.7rem;
                border-radius: 14px;
                margin-bottom: 1.2rem;
                box-shadow: 0 4px 16px rgba(11, 60, 93, 0.16);
            }
            .ps-hero h1 {
                margin: 0;
                font-size: 1.75rem;
                font-weight: 700;
                letter-spacing: -0.02em;
                color: #FFFFFF;
            }
            .ps-hero p {
                margin: 0.35rem 0 0 0;
                font-size: 0.94rem;
                color: #E2EEF7;
            }
            .ps-badge {
                display: inline-block;
                margin-top: 0.65rem;
                margin-right: 0.45rem;
                padding: 0.2rem 0.65rem;
                border-radius: 999px;
                background: rgba(255, 255, 255, 0.16);
                font-size: 0.78rem;
                font-weight: 600;
                color: #FFFFFF;
            }
            .ps-kpi-card {
                background: #FFFFFF;
                border: 1px solid #E2E8F0;
                border-top: 4px solid #1D6FA5;
                border-radius: 12px;
                padding: 0.95rem 1.05rem;
                box-shadow: 0 2px 8px rgba(15, 23, 42, 0.04);
                height: 100%;
            }
            .ps-kpi-card.teal { border-top-color: #0E9F6E; }
            .ps-kpi-card.red { border-top-color: #DC2626; }
            .ps-kpi-card.navy { border-top-color: #0B3C5D; }
            .ps-kpi-card.amber { border-top-color: #D97706; }
            .ps-kpi-label {
                font-size: 0.76rem;
                font-weight: 600;
                text-transform: uppercase;
                letter-spacing: 0.04em;
                color: #64748B;
                margin-bottom: 0.3rem;
            }
            .ps-kpi-value {
                font-size: 1.55rem;
                font-weight: 700;
                color: #0F172A;
                line-height: 1.2;
            }
            .ps-kpi-sub {
                font-size: 0.78rem;
                color: #475569;
                margin-top: 0.28rem;
            }
            .ps-section-note {
                font-size: 0.85rem;
                color: #475569;
                margin-bottom: 0.6rem;
            }
            div[data-testid="stTabs"] button {
                font-weight: 600;
                font-size: 0.92rem;
            }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_kpi_card(label: str, value: str, sub: str = "", accent: str = "blue") -> None:
    st.markdown(
        f"""
        <div class="ps-kpi-card {accent}">
            <div class="ps-kpi-label">{label}</div>
            <div class="ps-kpi-value">{value}</div>
            <div class="ps-kpi-sub">{sub}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Data loading helpers (cached, safe against missing files)
# ---------------------------------------------------------------------------


def _extract_region(path: Path) -> Optional[str]:
    for part in path.parts:
        if part.startswith("region="):
            return part.split("=", 1)[1]
    return None


def _load_parquet_partition_dir(base_dir: Path) -> Tuple[pd.DataFrame, List[str]]:
    errors: List[str] = []
    if not base_dir.exists():
        errors.append(f"Directory not found: `{base_dir}`")
        return pd.DataFrame(), errors

    files = sorted(p for p in base_dir.rglob("*.parquet") if p.is_file())
    if not files:
        errors.append(f"No Parquet files found under `{base_dir}`")
        return pd.DataFrame(), errors

    frames: List[pd.DataFrame] = []
    for pf_path in files:
        try:
            with pq.ParquetFile(pf_path) as pf:
                df = pf.read().to_pandas()
            if "region" not in df.columns:
                reg = _extract_region(pf_path)
                df["region"] = reg if reg else df.get("source_region", "UNKNOWN")
            frames.append(df)
        except Exception as exc:
            errors.append(f"Failed reading `{pf_path.name}`: {exc}")

    if not frames:
        return pd.DataFrame(), errors
    return pd.concat(frames, ignore_index=True), errors


def _load_json_safe(path: Path) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    if not path.is_file():
        return None, f"File not found: `{path}`"
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except Exception as exc:
        return None, f"Failed parsing `{path.name}`: {exc}"


@st.cache_data(show_spinner="Loading PolicySync Parquet datasets and analytics...")
def load_dashboard_data() -> Dict[str, Any]:
    warnings: List[str] = []

    processed_df, p_errs = _load_parquet_partition_dir(PROCESSED_DIR)
    warnings.extend(p_errs)
    if not processed_df.empty:
        processed_df["premium_num"] = pd.to_numeric(processed_df.get("premium_amount"), errors="coerce")
        processed_df["start_dt"] = pd.to_datetime(processed_df.get("start_date"), errors="coerce")
        processed_df["end_dt"] = pd.to_datetime(processed_df.get("end_date"), errors="coerce")
        processed_df["commencement_month"] = processed_df["start_dt"].dt.strftime("%Y-%m")
        for col in ["policy_id", "customer_id", "customer_name", "policy_type", "currency", "status", "postcode", "city", "broker_code", "region"]:
            if col in processed_df.columns:
                processed_df[col] = processed_df[col].astype("string")

    quarantine_df, q_errs = _load_parquet_partition_dir(QUARANTINE_DIR)
    warnings.extend(q_errs)
    if not quarantine_df.empty:
        # Normalize array columns into plain Python lists for reliable explosion & Arrow display
        for arr_col in ["error_codes", "quarantine_reasons", "error_messages", "warning_codes"]:
            if arr_col in quarantine_df.columns:
                quarantine_df[arr_col] = quarantine_df[arr_col].apply(
                    lambda v: [str(x) for x in list(v)] if v is not None and not (isinstance(v, float) and pd.isna(v)) else []
                )
        if "processed_at" in quarantine_df.columns:
            quarantine_df["processed_at_dt"] = pd.to_datetime(quarantine_df["processed_at"], errors="coerce", utc=True)

    # Latest audit processing_summary.json
    audit_summary: Optional[Dict[str, Any]] = None
    audit_path_str = ""
    if AUDIT_DIR.exists():
        audit_files = sorted(
            (p for p in AUDIT_DIR.rglob("processing_summary.json") if p.is_file()),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )
        if audit_files:
            audit_path_str = str(audit_files[0])
            audit_summary, a_err = _load_json_safe(audit_files[0])
            if a_err:
                warnings.append(a_err)
        else:
            warnings.append(f"No `processing_summary.json` found under `{AUDIT_DIR}`.")
    else:
        warnings.append(f"Audit directory not found: `{AUDIT_DIR}`.")

    # Precomputed analytics JSON summary (optional enhancement; KPIs still compute dynamically)
    analytics_summary, an_err = _load_json_safe(ANALYTICS_DIR / "business_analytics_summary.json")
    if an_err:
        warnings.append(f"Analytics summary unavailable ({an_err}); dashboard is computing metrics directly from Parquet.")

    return {
        "processed_df": processed_df,
        "quarantine_df": quarantine_df,
        "audit_summary": audit_summary,
        "audit_path": audit_path_str,
        "analytics_summary": analytics_summary,
        "warnings": warnings,
        "loaded_at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
    }


def explode_quarantine_errors(qdf: pd.DataFrame) -> pd.DataFrame:
    if qdf.empty:
        return pd.DataFrame(columns=["region", "error_code"])
    rows: List[Tuple[str, str]] = []
    for _, row in qdf.iterrows():
        region = str(row.get("region", "UNKNOWN"))
        codes = row.get("error_codes")
        if isinstance(codes, list) and codes:
            for c in codes:
                rows.append((region, str(c)))
        else:
            fallback = row.get("error_code", "UNKNOWN")
            rows.append((region, str(fallback)))
    return pd.DataFrame(rows, columns=["region", "error_code"])


def style_plotly(fig: go.Figure, height: int = 360) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=16, r=16, t=42, b=16),
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#1E293B", size=12),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        title_font=dict(size=15, color=NAVY),
    )
    fig.update_xaxes(showgrid=False, linecolor="#CBD5E1")
    fig.update_yaxes(gridcolor="#E2E8F0", zerolinecolor="#CBD5E1")
    return fig


def safe_pct(num: float, denom: float) -> float:
    return (num / denom) * 100.0 if denom > 0 else 0.0


# ---------------------------------------------------------------------------
# Sidebar filters
# ---------------------------------------------------------------------------


def apply_sidebar_filters(
    processed_df: pd.DataFrame,
    quarantine_df: pd.DataFrame,
    audit_summary: Optional[Dict[str, Any]],
    loaded_at: str,
) -> Tuple[pd.DataFrame, pd.DataFrame, bool]:
    with st.sidebar:
        st.markdown("### 🛡️ PolicySync Controls")
        if st.button("🔄 Refresh Data", width="stretch", type="primary"):
            st.cache_data.clear()
            st.rerun()

        st.caption(f"Last loaded: `{loaded_at}`")
        st.divider()

        # Region filter (applies to both processed & quarantine)
        all_regions = sorted(
            set(processed_df["region"].dropna().astype(str).unique().tolist() if not processed_df.empty else [])
            | set(quarantine_df["region"].dropna().astype(str).unique().tolist() if not quarantine_df.empty else [])
        )
        selected_regions = st.multiselect(
            "Region",
            options=all_regions,
            default=all_regions,
            help="Filters both standardized policies and quarantined records.",
        )

        # Policy type filter (processed)
        all_types = (
            sorted(processed_df["policy_type"].dropna().astype(str).unique().tolist())
            if not processed_df.empty and "policy_type" in processed_df.columns
            else []
        )
        selected_types = st.multiselect(
            "Policy Type (Valid Policies)",
            options=all_types,
            default=all_types,
        )

        # Status filter (processed)
        all_statuses = (
            sorted(processed_df["status"].dropna().astype(str).unique().tolist())
            if not processed_df.empty and "status" in processed_df.columns
            else []
        )
        selected_statuses = st.multiselect(
            "Policy Status (Valid Policies)",
            options=all_statuses,
            default=all_statuses,
        )

        # Commencement date range (processed)
        date_range: Optional[Tuple[dt.date, dt.date]] = None
        if not processed_df.empty and "start_dt" in processed_df.columns and processed_df["start_dt"].notna().any():
            min_d = processed_df["start_dt"].min().date()
            max_d = processed_df["start_dt"].max().date()
            picked = st.date_input(
                "Commencement Date Range",
                value=(min_d, max_d),
                min_value=min_d,
                max_value=max_d,
            )
            if isinstance(picked, tuple) and len(picked) == 2:
                date_range = picked

        st.divider()
        st.markdown("#### Batch Lineage")
        if audit_summary:
            st.markdown(f"**Batch ID:** `{audit_summary.get('batch_id', 'N/A')}`")
            st.markdown(f"**ETL Status:** `{audit_summary.get('status', 'N/A')}`")
            st.markdown(f"**Duration:** `{audit_summary.get('duration_seconds', 'N/A')} s`")
        else:
            st.caption("No audit summary loaded.")

    # Apply filters
    p_filt = processed_df.copy()
    q_filt = quarantine_df.copy()

    if selected_regions:
        if not p_filt.empty:
            p_filt = p_filt[p_filt["region"].astype(str).isin(selected_regions)]
        if not q_filt.empty:
            q_filt = q_filt[q_filt["region"].astype(str).isin(selected_regions)]
    else:
        p_filt = p_filt.iloc[0:0]
        q_filt = q_filt.iloc[0:0]

    processed_subfiltered = False
    if not p_filt.empty:
        if len(selected_types) < len(all_types):
            processed_subfiltered = True
        p_filt = p_filt[p_filt["policy_type"].astype(str).isin(selected_types)] if selected_types else p_filt.iloc[0:0]

        if len(selected_statuses) < len(all_statuses):
            processed_subfiltered = True
        p_filt = p_filt[p_filt["status"].astype(str).isin(selected_statuses)] if selected_statuses else p_filt.iloc[0:0]

        if date_range and "start_dt" in p_filt.columns:
            min_orig = processed_df["start_dt"].min().date()
            max_orig = processed_df["start_dt"].max().date()
            if date_range[0] > min_orig or date_range[1] < max_orig:
                processed_subfiltered = True
            p_filt = p_filt[
                (p_filt["start_dt"].dt.date >= date_range[0])
                & (p_filt["start_dt"].dt.date <= date_range[1])
            ]

    return p_filt, q_filt, processed_subfiltered


# ---------------------------------------------------------------------------
# Tab renderers
# ---------------------------------------------------------------------------


def render_regional_tab(
    p_filt: pd.DataFrame,
    q_filt: pd.DataFrame,
    processed_subfiltered: bool,
) -> None:
    if processed_subfiltered:
        st.info(
            "Policy type, status, or date filters apply to **valid policies** only. "
            "Quarantined counts reflect the selected **Region(s)** because rejected records may lack valid attributes."
        )

    p_cnt = p_filt.groupby("region").size().rename("Valid Policies") if not p_filt.empty else pd.Series(dtype="int64", name="Valid Policies")
    q_cnt = q_filt.groupby("region").size().rename("Quarantined") if not q_filt.empty else pd.Series(dtype="int64", name="Quarantined")
    reg_df = pd.concat([p_cnt, q_cnt], axis=1).fillna(0).astype(int).reset_index().rename(columns={"index": "region"})
    if reg_df.empty:
        st.warning("No regional records match the current filters.")
        return

    reg_df["Total Records"] = reg_df["Valid Policies"] + reg_df["Quarantined"]
    reg_df["Pass Rate (%)"] = reg_df.apply(lambda r: round(safe_pct(r["Valid Policies"], r["Total Records"]), 2), axis=1)
    reg_df = reg_df.sort_values("region")

    col1, col2 = st.columns(2)
    with col1:
        fig_counts = px.bar(
            reg_df,
            x="region",
            y="Valid Policies",
            color="region",
            color_discrete_map=REGION_COLORS,
            text_auto=",",
            title="Valid Policy Counts by Region",
        )
        fig_counts.update_layout(showlegend=False, xaxis_title="", yaxis_title="Policies")
        st.plotly_chart(style_plotly(fig_counts), width="stretch")

    with col2:
        melted = reg_df.melt(
            id_vars=["region"],
            value_vars=["Valid Policies", "Quarantined"],
            var_name="Record Status",
            value_name="Count",
        )
        fig_vr = px.bar(
            melted,
            x="region",
            y="Count",
            color="Record Status",
            barmode="stack",
            color_discrete_map={"Valid Policies": TEAL, "Quarantined": RED},
            text_auto=",",
            title="Valid vs Quarantined Records by Region",
        )
        fig_vr.update_layout(xaxis_title="", yaxis_title="Records")
        st.plotly_chart(style_plotly(fig_vr), width="stretch")

    if not p_filt.empty:
        prem_reg = (
            p_filt.groupby("region")
            .agg(
                Total_Premium=("premium_num", "sum"),
                Average_Premium=("premium_num", "mean"),
                Median_Premium=("premium_num", "median"),
                Min_Premium=("premium_num", "min"),
                Max_Premium=("premium_num", "max"),
            )
            .reset_index()
            .sort_values("Total_Premium", ascending=False)
        )
        col3, col4 = st.columns([1.25, 1])
        with col3:
            metric_choice = st.radio(
                "Premium Comparison Metric",
                ["Total_Premium", "Average_Premium", "Median_Premium"],
                format_func=lambda m: m.replace("_", " ") + " (GBP)",
                horizontal=True,
                key="reg_prem_metric",
            )
            fig_prem = px.bar(
                prem_reg,
                x="region",
                y=metric_choice,
                color="region",
                color_discrete_map=REGION_COLORS,
                text_auto=",.2f",
                title=f"{metric_choice.replace('_', ' ')} by Region (GBP)",
            )
            fig_prem.update_layout(showlegend=False, xaxis_title="", yaxis_title="GBP (£)")
            st.plotly_chart(style_plotly(fig_prem, height=340), width="stretch")

        with col4:
            st.markdown("##### Regional Summary Table")
            display_df = reg_df.merge(prem_reg, on="region", how="left")
            st.dataframe(
                display_df.style.format(
                    {
                        "Valid Policies": "{:,}",
                        "Quarantined": "{:,}",
                        "Total Records": "{:,}",
                        "Pass Rate (%)": "{:.2f}%",
                        "Total_Premium": "£{:,.2f}",
                        "Average_Premium": "£{:,.2f}",
                        "Median_Premium": "£{:,.2f}",
                        "Min_Premium": "£{:,.2f}",
                        "Max_Premium": "£{:,.2f}",
                    },
                    na_rep="—",
                ),
                width="stretch",
                hide_index=True,
            )


def render_policy_tab(p_filt: pd.DataFrame) -> None:
    if p_filt.empty:
        st.warning("No valid policies match the current filters.")
        return

    type_df = (
        p_filt.groupby("policy_type")
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("premium_num", "sum"),
            avg_premium=("premium_num", "mean"),
        )
        .reset_index()
        .sort_values("policy_count", ascending=False)
    )
    status_df = (
        p_filt.groupby("status")
        .agg(
            policy_count=("policy_id", "count"),
            total_premium=("premium_num", "sum"),
        )
        .reset_index()
        .sort_values("policy_count", ascending=False)
    )

    c1, c2 = st.columns(2)
    with c1:
        fig_type = px.bar(
            type_df,
            x="policy_count",
            y="policy_type",
            orientation="h",
            text_auto=",",
            color="policy_count",
            color_continuous_scale=["#60A5FA", NAVY],
            title="Policy Type Distribution (Count)",
        )
        fig_type.update_layout(
            coloraxis_showscale=False,
            yaxis=dict(categoryorder="total ascending", title=""),
            xaxis_title="Valid Policies",
        )
        st.plotly_chart(style_plotly(fig_type, height=390), width="stretch")

    with c2:
        fig_status = px.pie(
            status_df,
            names="status",
            values="policy_count",
            hole=0.52,
            color="status",
            color_discrete_map=STATUS_COLORS,
            title="Policy Status Distribution",
        )
        fig_status.update_traces(textposition="outside", textinfo="label+percent")
        fig_status.add_annotation(
            text=f"<b>{len(p_filt):,}</b><br>Valid",
            x=0.5,
            y=0.5,
            showarrow=False,
            font=dict(size=14, color=NAVY),
        )
        st.plotly_chart(style_plotly(fig_status, height=390), width="stretch")

    c3, c4 = st.columns([1.15, 1])
    with c3:
        prem_type_df = type_df.sort_values("total_premium", ascending=False)
        prem_mode = st.radio(
            "Premium View",
            ["total_premium", "avg_premium"],
            format_func=lambda v: "Total Premium (£)" if v == "total_premium" else "Average Premium (£)",
            horizontal=True,
            key="pol_prem_mode",
        )
        fig_tp = px.bar(
            prem_type_df.sort_values(prem_mode, ascending=False),
            x="policy_type",
            y=prem_mode,
            text_auto=",.2f" if prem_mode == "avg_premium" else ",.0f",
            color=prem_mode,
            color_continuous_scale=["#34D399", "#0B3C5D"],
            title=f"{'Total' if prem_mode == 'total_premium' else 'Average'} Premium by Policy Type (GBP)",
        )
        fig_tp.update_layout(coloraxis_showscale=False, xaxis_title="", yaxis_title="GBP (£)")
        st.plotly_chart(style_plotly(fig_tp, height=360), width="stretch")

    with c4:
        pivot = p_filt.pivot_table(
            index="policy_type",
            columns="region",
            values="premium_num",
            aggfunc="sum",
            fill_value=0.0,
        )
        fig_hm = px.imshow(
            pivot,
            text_auto=",.0f",
            aspect="auto",
            color_continuous_scale="Blues",
            title="Premium Heatmap: Policy Type × Region (£)",
        )
        fig_hm.update_layout(xaxis_title="", yaxis_title="", coloraxis_showscale=False)
        st.plotly_chart(style_plotly(fig_hm, height=395), width="stretch")

    # Scotland-specific optional field insights (only shown if Scotland present)
    sco_df = p_filt[p_filt["region"] == "Scotland"]
    if not sco_df.empty and "city" in sco_df.columns:
        st.markdown("##### Scotland Regional Enrichment Insights (Cities & Auto-Renewal)")
        sc1, sc2 = st.columns([1.4, 1])
        with sc1:
            city_counts = sco_df["city"].fillna("(Missing)").value_counts().reset_index()
            city_counts.columns = ["city", "policies"]
            fig_city = px.bar(
                city_counts,
                x="city",
                y="policies",
                text_auto=",",
                color_discrete_sequence=[TEAL],
                title="Scotland Valid Policies by City",
            )
            fig_city.update_layout(xaxis_title="", yaxis_title="Policies")
            st.plotly_chart(style_plotly(fig_city, height=300), width="stretch")
        with sc2:
            if "renewal_flag" in sco_df.columns:
                rf_series = sco_df["renewal_flag"].map({True: "Auto-Renew (True)", False: "Manual (False)"}).fillna("Missing")
                rf_df = rf_series.value_counts().reset_index()
                rf_df.columns = ["renewal_status", "policies"]
                fig_rf = px.pie(
                    rf_df,
                    names="renewal_status",
                    values="policies",
                    hole=0.5,
                    color="renewal_status",
                    color_discrete_map={"Auto-Renew (True)": TEAL, "Manual (False)": SLATE},
                    title="Scotland Renewal Flag Split",
                )
                st.plotly_chart(style_plotly(fig_rf, height=300), width="stretch")


def render_data_quality_tab(
    p_filt: pd.DataFrame,
    q_filt: pd.DataFrame,
    audit_summary: Optional[Dict[str, Any]],
    analytics_summary: Optional[Dict[str, Any]],
) -> None:
    if q_filt.empty:
        st.success("No quarantined records match the selected region filter(s).")
        return

    exp_df = explode_quarantine_errors(q_filt)
    err_overall = (
        exp_df.groupby("error_code")
        .size()
        .reset_index(name="failure_count")
        .sort_values("failure_count", ascending=False)
    )
    total_failures = int(err_overall["failure_count"].sum())
    total_input = int(len(p_filt) + len(q_filt))
    err_overall["pct_of_failures"] = err_overall["failure_count"].apply(lambda c: round(safe_pct(c, total_failures), 2))
    err_overall["pct_of_input"] = err_overall["failure_count"].apply(lambda c: round(safe_pct(c, total_input), 2))

    c1, c2 = st.columns([1.25, 1])
    with c1:
        fig_err = px.bar(
            err_overall,
            x="failure_count",
            y="error_code",
            orientation="h",
            text_auto=",",
            color="failure_count",
            color_continuous_scale=["#F59E0B", RED],
            title="Validation Failures by Rule ID",
        )
        fig_err.update_layout(
            coloraxis_showscale=False,
            yaxis=dict(categoryorder="total ascending", title=""),
            xaxis_title="Failure Count",
        )
        st.plotly_chart(style_plotly(fig_err, height=380), width="stretch")

    with c2:
        st.markdown("##### Most Frequent Rejection Reasons")
        st.dataframe(
            err_overall.style.format(
                {
                    "failure_count": "{:,}",
                    "pct_of_failures": "{:.2f}%",
                    "pct_of_input": "{:.2f}%",
                }
            ),
            width="stretch",
            hide_index=True,
            height=330,
        )

    # Regional comparison of error codes
    err_reg = (
        exp_df.groupby(["region", "error_code"])
        .size()
        .reset_index(name="failure_count")
    )
    fig_err_reg = px.bar(
        err_reg,
        x="error_code",
        y="failure_count",
        color="region",
        barmode="group",
        color_discrete_map=REGION_COLORS,
        title="Regional Data Quality Comparison (Errors by Rule ID)",
    )
    fig_err_reg.update_layout(xaxis_title="", yaxis_title="Failure Count")
    fig_err_reg.update_xaxes(tickangle=-25)
    st.plotly_chart(style_plotly(fig_err_reg, height=360), width="stretch")

    # Reconciliation status vs audit JSON
    st.markdown("##### Pipeline Audit Reconciliation")
    if analytics_summary and "reconciliation" in analytics_summary:
        recon = analytics_summary["reconciliation"]
        if recon.get("reconciles_with_audit"):
            st.success(
                f"Reconciliation **PASS** — Full Parquet outputs match audit summary "
                f"(`{recon['global']['parquet_valid']:,}` valid + `{recon['global']['parquet_quarantined']:,}` quarantined "
                f"= `{recon['global']['parquet_total']:,}` total input records)."
            )
        else:
            st.error(f"Reconciliation discrepancies detected: {recon.get('discrepancies')}")
    elif audit_summary:
        totals = audit_summary.get("totals", {})
        st.info(
            f"Audit summary totals: `{totals.get('valid_records', 0):,}` valid + "
            f"`{totals.get('quarantined_records', 0):,}` quarantined = `{totals.get('input_records', 0):,}` input."
        )


def render_trends_tab(p_filt: pd.DataFrame) -> None:
    if p_filt.empty or "commencement_month" not in p_filt.columns:
        st.warning("No valid dated policies match the current filters.")
        return

    dated = p_filt[p_filt["commencement_month"].notna()].copy()
    view_mode = st.radio(
        "Series Breakdown",
        ["Combined", "By Region"],
        horizontal=True,
        key="trend_view_mode",
    )

    if view_mode == "Combined":
        m_df = (
            dated.groupby("commencement_month")
            .agg(
                policy_count=("policy_id", "count"),
                total_premium=("premium_num", "sum"),
                avg_premium=("premium_num", "mean"),
            )
            .reset_index()
            .sort_values("commencement_month")
        )
        fig_vol = px.area(
            m_df,
            x="commencement_month",
            y="policy_count",
            color_discrete_sequence=[BLUE],
            title="Monthly Policy Commencement Volume",
        )
        fig_vol.update_layout(xaxis_title="Month", yaxis_title="Policies")
        fig_vol.update_xaxes(rangeslider_visible=True)
        st.plotly_chart(style_plotly(fig_vol, height=370), width="stretch")

        fig_pm = go.Figure()
        fig_pm.add_trace(
            go.Bar(
                x=m_df["commencement_month"],
                y=m_df["total_premium"],
                name="Total Premium (£)",
                marker_color=TEAL,
                opacity=0.82,
            )
        )
        fig_pm.add_trace(
            go.Scatter(
                x=m_df["commencement_month"],
                y=m_df["avg_premium"],
                name="Average Premium (£)",
                yaxis="y2",
                mode="lines+markers",
                line=dict(color=NAVY, width=2),
                marker=dict(size=4),
            )
        )
        fig_pm.update_layout(
            title="Monthly Premium Volume & Average Premium (GBP)",
            xaxis_title="Month",
            yaxis=dict(title="Total Premium (£)", gridcolor="#E2E8F0"),
            yaxis2=dict(title="Avg Premium (£)", overlaying="y", side="right", showgrid=False),
        )
        st.plotly_chart(style_plotly(fig_pm, height=370), width="stretch")

        st.download_button(
            "Download Monthly Trends CSV",
            data=m_df.to_csv(index=False).encode("utf-8"),
            file_name="policysync_monthly_trends.csv",
            mime="text/csv",
        )
    else:
        mr_df = (
            dated.groupby(["commencement_month", "region"])
            .agg(
                policy_count=("policy_id", "count"),
                total_premium=("premium_num", "sum"),
                avg_premium=("premium_num", "mean"),
            )
            .reset_index()
            .sort_values(["commencement_month", "region"])
        )
        fig_vol_r = px.line(
            mr_df,
            x="commencement_month",
            y="policy_count",
            color="region",
            color_discrete_map=REGION_COLORS,
            title="Monthly Policy Volume by Region",
        )
        fig_vol_r.update_layout(xaxis_title="Month", yaxis_title="Policies")
        st.plotly_chart(style_plotly(fig_vol_r, height=360), width="stretch")

        fig_pm_r = px.line(
            mr_df,
            x="commencement_month",
            y="total_premium",
            color="region",
            color_discrete_map=REGION_COLORS,
            title="Monthly Premium Volume by Region (GBP)",
        )
        fig_pm_r.update_layout(xaxis_title="Month", yaxis_title="Total Premium (£)")
        st.plotly_chart(style_plotly(fig_pm_r, height=360), width="stretch")

        st.download_button(
            "Download Monthly Regional Trends CSV",
            data=mr_df.to_csv(index=False).encode("utf-8"),
            file_name="policysync_monthly_trends_by_region.csv",
            mime="text/csv",
        )


def render_explorer_tab(
    p_filt: pd.DataFrame,
    q_filt: pd.DataFrame,
    audit_summary: Optional[Dict[str, Any]],
    audit_path: str,
) -> None:
    sub_view = st.radio(
        "Dataset View",
        ["Standardized Policies (Processed)", "Quarantined Records", "Batch Lineage & Audit"],
        horizontal=True,
        key="explorer_view",
    )

    if sub_view == "Standardized Policies (Processed)":
        if p_filt.empty:
            st.warning("No valid policies match the current filters.")
            return

        search_q = st.text_input(
            "Search standardized policies (Policy ID, Customer Name, Postcode, City, Broker Code)",
            placeholder="e.g., ENG-0003034, Edinburgh, BRK-118...",
            key="search_processed",
        ).strip()

        view_df = p_filt.copy()
        if search_q:
            mask = pd.Series(False, index=view_df.index)
            for col in ["policy_id", "customer_name", "customer_id", "postcode", "city", "broker_code"]:
                if col in view_df.columns:
                    mask |= view_df[col].fillna("").astype(str).str.contains(search_q, case=False, na=False, regex=False)
            view_df = view_df[mask]

        display_cols = [
            c
            for c in [
                "policy_id",
                "region",
                "customer_name",
                "policy_type",
                "premium_amount",
                "currency",
                "start_date",
                "end_date",
                "status",
                "postcode",
                "city",
                "broker_code",
                "renewal_flag",
                "source_filename",
                "source_record_number",
                "batch_id",
                "processed_at",
            ]
            if c in view_df.columns
        ]

        st.caption(f"Showing up to 500 of **{len(view_df):,}** matching standardized policies.")
        st.dataframe(view_df[display_cols].head(500), width="stretch", hide_index=True, height=440)
        st.download_button(
            f"Download Filtered Processed Policies ({len(view_df):,} rows)",
            data=view_df[display_cols].to_csv(index=False).encode("utf-8"),
            file_name="policysync_filtered_processed.csv",
            mime="text/csv",
        )

    elif sub_view == "Quarantined Records":
        if q_filt.empty:
            st.success("No quarantined records match the current region filter.")
            return

        c1, c2 = st.columns([1, 1.4])
        with c1:
            all_errs = sorted(q_filt["error_code"].dropna().astype(str).unique().tolist())
            selected_errs = st.multiselect(
                "Filter by Primary Error Code",
                options=all_errs,
                default=all_errs,
                key="quar_err_filter",
            )
        with c2:
            search_q = st.text_input(
                "Search quarantined records (Policy ID, error message, original raw JSON)",
                placeholder="e.g., CALL_US, 31/09/2023, ENG-...",
                key="search_quarantine",
            ).strip()

        q_view = q_filt.copy()
        if selected_errs:
            q_view = q_view[q_view["error_code"].astype(str).isin(selected_errs)]
        else:
            q_view = q_view.iloc[0:0]

        if search_q and not q_view.empty:
            mask = (
                q_view["policy_id"].fillna("").astype(str).str.contains(search_q, case=False, na=False, regex=False)
                | q_view["error_code"].fillna("").astype(str).str.contains(search_q, case=False, na=False, regex=False)
                | q_view["original_record_json"].fillna("").astype(str).str.contains(search_q, case=False, na=False, regex=False)
            )
            q_view = q_view[mask]

        # Prepare Arrow-safe display columns (convert list columns to joined strings)
        q_display = q_view.copy()
        for lcol in ["error_codes", "error_messages"]:
            if lcol in q_display.columns:
                q_display[lcol] = q_display[lcol].apply(lambda xs: " | ".join(xs) if isinstance(xs, list) else str(xs))

        q_cols = [
            c
            for c in [
                "region",
                "policy_id",
                "error_code",
                "error_messages",
                "source_filename",
                "source_record_number",
                "batch_id",
                "processed_at",
                "original_record_json",
            ]
            if c in q_display.columns
        ]

        st.caption(f"Showing up to 500 of **{len(q_display):,}** matching quarantined records.")
        st.dataframe(q_display[q_cols].head(500), width="stretch", hide_index=True, height=440)
        st.download_button(
            f"Download Filtered Quarantined Records ({len(q_display):,} rows)",
            data=q_display[q_cols].to_csv(index=False).encode("utf-8"),
            file_name="policysync_filtered_quarantine.csv",
            mime="text/csv",
        )

    else:
        st.markdown("##### Source Lineage & Audit Metadata")
        if audit_summary:
            l1, l2, l3, l4 = st.columns(4)
            with l1:
                render_kpi_card("Run Batch ID", str(audit_summary.get("batch_id", "N/A"))[:18] + "…", str(audit_summary.get("batch_id", "")), "navy")
            with l2:
                render_kpi_card("Execution Mode", str(audit_summary.get("execution_mode", "local")).upper(), str(audit_summary.get("job_name", "")), "blue")
            with l3:
                render_kpi_card("Status", str(audit_summary.get("status", "N/A")), f"Duration: {audit_summary.get('duration_seconds', 'N/A')} s", "teal")
            with l4:
                render_kpi_card("Pass Rate", f"{audit_summary.get('totals', {}).get('validation_pass_rate_pct', 0):.2f}%", f"Duplicates: {audit_summary.get('totals', {}).get('duplicate_policy_id_count', 0):,}", "amber")

            st.markdown("###### Storage Locations")
            exec_mode = str(audit_summary.get("execution_mode", "local")).lower()
            storage = audit_summary.get("storage", {})
            if storage:
                if exec_mode == "s3":
                    root_label = "Bucket"
                    root_value = storage.get("bucket", "N/A")
                else:
                    root_label = "Local Output Directory"
                    root_value = (
                        storage.get("local_output_directory")
                        or storage.get("bucket")
                        or str(DEFAULT_OUTPUT_DIR)
                    )
                storage_rows = [
                    {"Setting": root_label, "Location": str(root_value)},
                    {"Setting": "Raw Input", "Location": str(storage.get("raw_prefix", "N/A"))},
                    {"Setting": "Config Location", "Location": str(storage.get("config_prefix", "N/A"))},
                    {"Setting": "Processed Output", "Location": str(storage.get("processed_path", "N/A"))},
                    {"Setting": "Quarantine Output", "Location": str(storage.get("quarantine_path", "N/A"))},
                    {"Setting": "Audit Summary", "Location": str(storage.get("audit_path", "N/A"))},
                ]
                st.dataframe(pd.DataFrame(storage_rows), width="stretch", hide_index=True)

            st.markdown("###### Regional Batch Lineage")
            by_reg = audit_summary.get("by_region", {})
            reg_lineage = [
                {
                    "region": rname,
                    "region_batch_id": info.get("region_batch_id", ""),
                    "source_filename": info.get("source_filename", ""),
                    "input_records": info.get("input_records", 0),
                    "valid_records": info.get("valid_records", 0),
                    "quarantined_records": info.get("quarantined_records", 0),
                    "content_sha256": info.get("content_sha256", ""),
                }
                for rname, info in by_reg.items()
            ]
            if reg_lineage:
                st.dataframe(pd.DataFrame(reg_lineage), width="stretch", hide_index=True)

            st.markdown("###### Config Versions Used")
            cfg_vers = audit_summary.get("config_versions", {})
            if cfg_vers:
                st.dataframe(
                    pd.DataFrame([{"config_file": k, "version": v} for k, v in cfg_vers.items()]),
                    width="stretch",
                    hide_index=True,
                )

            with st.expander(f"View Raw Audit Summary JSON (`{audit_path}`)"):
                st.json(audit_summary)
        else:
            st.warning("No `processing_summary.json` found under `output/audit/`.")


# ---------------------------------------------------------------------------
# Main app
# ---------------------------------------------------------------------------


def main() -> None:
    configure_page()
    data = load_dashboard_data()

    processed_df: pd.DataFrame = data["processed_df"]
    quarantine_df: pd.DataFrame = data["quarantine_df"]
    audit_summary: Optional[Dict[str, Any]] = data["audit_summary"]
    analytics_summary: Optional[Dict[str, Any]] = data["analytics_summary"]
    warnings: List[str] = data["warnings"]

    batch_label = audit_summary.get("batch_id", "No Batch Loaded") if audit_summary else "No Batch Loaded"
    mode_label = str(audit_summary.get("execution_mode", "local")).upper() if audit_summary else "UNKNOWN"

    st.markdown(
        f"""
        <div class="ps-hero">
            <h1>PolicySync – Insurance Data Intelligence Platform</h1>
            <p>Intelligent Regional Policy Data Standardization, Validation &amp; Analytics across England, Scotland, and Wales</p>
            <span class="ps-badge">Batch: {batch_label}</span>
            <span class="ps-badge">Source: Local Parquet ({mode_label})</span>
            <span class="ps-badge">Currency: GBP (£)</span>
        </div>
        """,
        unsafe_allow_html=True,
    )

    for warn in warnings:
        st.warning(warn)

    if processed_df.empty and quarantine_df.empty:
        st.error(
            "No processed or quarantine Parquet files were loaded from `output/`. "
            "Run `python etl/policysync_pandas_etl.py --mode local` first, then click **Refresh Data**."
        )
        return

    p_filt, q_filt, processed_subfiltered = apply_sidebar_filters(
        processed_df, quarantine_df, audit_summary, data["loaded_at"]
    )

    # Dynamic KPI row (calculated live from filtered DataFrames — zero hardcoding)
    valid_cnt = int(len(p_filt))
    quar_cnt = int(len(q_filt))
    total_cnt = valid_cnt + quar_cnt
    pass_rate = safe_pct(valid_cnt, total_cnt)
    total_prem = float(p_filt["premium_num"].sum()) if not p_filt.empty else 0.0
    avg_prem = float(p_filt["premium_num"].mean()) if not p_filt.empty and p_filt["premium_num"].notna().any() else 0.0

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    with k1:
        render_kpi_card("Total Input Records", f"{total_cnt:,}", "Valid + Quarantined", "navy")
    with k2:
        render_kpi_card("Valid Policies", f"{valid_cnt:,}", f"Distinct IDs: {p_filt['policy_id'].nunique():,}" if not p_filt.empty else "0", "teal")
    with k3:
        render_kpi_card("Quarantined Policies", f"{quar_cnt:,}", f"Rejection rate: {safe_pct(quar_cnt, total_cnt):.2f}%", "red")
    with k4:
        render_kpi_card("Validation Pass Rate", f"{pass_rate:.2f}%", "Across active filters", "teal" if pass_rate >= 85 else "amber")
    with k5:
        render_kpi_card("Total Premium Volume", f"£{total_prem:,.0f}", f"Exact: £{total_prem:,.2f}", "blue")
    with k6:
        render_kpi_card("Average Premium", f"£{avg_prem:,.2f}", "Valid GBP policies", "amber")

    st.markdown("<div style='height: 0.9rem;'></div>", unsafe_allow_html=True)

    tab1, tab2, tab3, tab4, tab5 = st.tabs(
        [
            "🗺️ Regional Analytics",
            "📑 Policy Analytics",
            "✅ Data Quality",
            "📈 Trend Analytics",
            "🔍 Data Explorer",
        ]
    )

    with tab1:
        render_regional_tab(p_filt, q_filt, processed_subfiltered)
    with tab2:
        render_policy_tab(p_filt)
    with tab3:
        render_data_quality_tab(p_filt, q_filt, audit_summary, analytics_summary)
    with tab4:
        render_trends_tab(p_filt)
    with tab5:
        render_explorer_tab(p_filt, q_filt, audit_summary, data["audit_path"])


if __name__ == "__main__":
    main()
