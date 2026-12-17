from __future__ import annotations

import os
import numpy as np
import pandas as pd
import streamlit as st


ZONE_PROFILES: dict[str, dict[str, float]] = {
    "Central": {"multiplier": 1.18, "weekend_boost": 1.24},
    "East": {"multiplier": 1.06, "weekend_boost": 1.15},
    "South": {"multiplier": 0.94, "weekend_boost": 1.08},
    "North-East": {"multiplier": 0.89, "weekend_boost": 1.12},
    "South-Central": {"multiplier": 0.86, "weekend_boost": 0.96},
    "North": {"multiplier": 0.82, "weekend_boost": 1.05},
}

ZONE_COLORS: dict[str, str] = {
    "Central": "#38bdf8",
    "East": "#34d399",
    "South": "#fbbf24",
    "North-East": "#a78bfa",
    "South-Central": "#f87171",
    "North": "#fb923c",
}

DAYPART_ORDER: list[str] = [
    "Morning (06:00-10:59)",
    "Midday (11:00-14:59)",
    "Afternoon (15:00-16:59)",
    "Evening Peak (17:00-20:59)",
    "Late Night (21:00-05:59)",
]


def _has_snowflake_env() -> bool:
    required = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    return all(bool(os.getenv(k, "").strip()) for k in required)


def _normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    renamed = df.copy()
    renamed.columns = [str(col).strip().lower() for col in renamed.columns]
    return renamed


def _assign_daypart(hour: int) -> str:
    if 6 <= hour <= 10:
        return "Morning (06:00-10:59)"
    if 11 <= hour <= 14:
        return "Midday (11:00-14:59)"
    if 15 <= hour <= 16:
        return "Afternoon (15:00-16:59)"
    if 17 <= hour <= 20:
        return "Evening Peak (17:00-20:59)"
    return "Late Night (21:00-05:59)"


def _recommend_store_action(row: pd.Series) -> str:
    dwell = float(row["avg_dwell_mins"])
    footfall = int(row["estimated_footfall"])
    if dwell >= 22.0:
        return "Flagship Experience & Assisted Selling"
    if dwell < 15.0 and footfall >= 3200:
        return "Fast-Lane Checkout & Grab-and-Go Displays"
    if dwell >= 18.0:
        return "In-Store Cross-Sell & Loyalty Prompts"
    return "Targeted Evening Promo & Bundle Offers"


def _classify_traffic_profile(evening_share_pct: float) -> str:
    if evening_share_pct >= 34.0:
        return "Evening-Heavy Spike"
    if evening_share_pct >= 28.0:
        return "Balanced All-Day"
    return "Steady Off-Peak"


def _assign_rollout_tier(priority_score: float) -> str:
    if priority_score >= 72.0:
        return "Tier 1: Immediate Pilot"
    if priority_score >= 58.0:
        return "Tier 2: Wave 2 Expansion"
    return "Tier 3: Monitor & Optimize"


def _enrich_store_metrics(df: pd.DataFrame) -> pd.DataFrame:
    enriched = df.copy()
    enriched["dwell_segment"] = np.where(
        enriched["avg_dwell_mins"] >= 22.0,
        "High Engagement (>22m)",
        np.where(enriched["avg_dwell_mins"] >= 15.0, "Browsing (15-22m)", "Quick Stop (<15m)"),
    )
    enriched["engagement_index"] = np.round(
        (enriched["estimated_footfall"] * enriched["avg_dwell_mins"]) / 1000.0, 1
    )
    area_sqkm = np.pi * np.square(enriched["catchment_radius_km"])
    enriched["footfall_density_sqkm"] = np.round(enriched["estimated_footfall"] / area_sqkm, 0).astype(int)

    max_ff = float(enriched["estimated_footfall"].max()) if not enriched.empty else 1.0
    ff_norm = enriched["estimated_footfall"] / max(max_ff, 1.0)
    dwell_headroom = np.clip((30.0 - enriched["avg_dwell_mins"]) / 20.0, 0.2, 1.0)
    enriched["opportunity_score"] = np.round((0.65 * ff_norm + 0.35 * dwell_headroom) * 100.0, 1)

    network_avg_dwell = float(enriched["avg_dwell_mins"].mean()) if not enriched.empty else 0.0
    enriched["dwell_vs_avg_mins"] = np.round(enriched["avg_dwell_mins"] - network_avg_dwell, 1)
    enriched["weekend_lift_pct"] = enriched["zone"].map(
        lambda z: round((ZONE_PROFILES.get(str(z), {}).get("weekend_boost", 1.10) - 1.0) * 100.0, 1)
    )
    lift_norm = np.clip((enriched["weekend_lift_pct"] + 10.0) / 35.0, 0.0, 1.0) * 100.0
    enriched["priority_score"] = np.round(0.75 * enriched["opportunity_score"] + 0.25 * lift_norm, 1)
    enriched["rollout_tier"] = enriched["priority_score"].map(_assign_rollout_tier)

    base_staff = np.ceil(enriched["estimated_footfall"] / 550.0)
    dwell_staff_bonus = np.where(
        enriched["avg_dwell_mins"] >= 20.0, 2, np.where(enriched["avg_dwell_mins"] >= 16.0, 1, 0)
    )
    enriched["recommended_peak_staff"] = (base_staff + dwell_staff_bonus).astype(int)

    enriched["recommended_action"] = enriched.apply(_recommend_store_action, axis=1)
    enriched = enriched.sort_values("estimated_footfall", ascending=False).reset_index(drop=True)
    enriched["footfall_rank"] = enriched.index + 1
    total_ff = float(enriched["estimated_footfall"].sum())
    enriched["footfall_share_pct"] = (
        np.round((enriched["estimated_footfall"] / total_ff) * 100.0, 1) if total_ff > 0 else 0.0
    )
    enriched["marker_size"] = np.clip((enriched["estimated_footfall"] / 18.0), 80, 320).round(0)
    enriched["marker_color"] = enriched["zone"].map(ZONE_COLORS).fillna("#38bdf8")
    return enriched[[
        "footfall_rank",
        "store_id",
        "store_name",
        "zone",
        "lat",
        "lon",
        "catchment_radius_km",
        "footfall_density_sqkm",
        "dwell_segment",
        "estimated_footfall",
        "footfall_share_pct",
        "avg_dwell_mins",
        "dwell_vs_avg_mins",
        "weekend_lift_pct",
        "engagement_index",
        "opportunity_score",
        "priority_score",
        "rollout_tier",
        "recommended_peak_staff",
        "recommended_action",
        "marker_size",
        "marker_color",
    ]]


@st.cache_data(ttl=120, show_spinner=False)
def _fetch_snowflake_layers() -> tuple[pd.DataFrame | None, pd.DataFrame | None, dict[str, int], str]:
    counts = {
        "marts_rows": 0,
        "stg_gps_pings_rows": 0,
        "stg_stores_rows": 0,
    }
    if not _has_snowflake_env():
        return None, None, counts, "Snowflake env vars not set; using Day 20 profile fallback"

    try:
        import snowflake.connector

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"].strip(),
            user=os.environ["SNOWFLAKE_USER"].strip(),
            password=os.environ["SNOWFLAKE_PASSWORD"].strip(),
            role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN").strip(),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "GEOPULSE_WH").strip(),
            database=os.getenv("SNOWFLAKE_DATABASE", "GEOPULSE_DB").strip(),
            schema=os.getenv("SNOWFLAKE_SCHEMA", "MARTS").strip(),
        )
        try:
            try:
                mart_df = _normalize_columns(
                    pd.read_sql("SELECT * FROM GEOPULSE_DB.MARTS.fct_store_mobility LIMIT 50000", conn)
                )
            except Exception:
                mart_df = pd.DataFrame()

            pings_df = _normalize_columns(
                pd.read_sql("SELECT * FROM GEOPULSE_DB.RAW.stg_gps_pings LIMIT 50000", conn)
            )
            stores_df = _normalize_columns(
                pd.read_sql("SELECT * FROM GEOPULSE_DB.RAW.stg_stores LIMIT 5000", conn)
            )
        finally:
            conn.close()

        counts["marts_rows"] = int(len(mart_df))
        counts["stg_gps_pings_rows"] = int(len(pings_df))
        counts["stg_stores_rows"] = int(len(stores_df))

        if not mart_df.empty:
            return mart_df, stores_df, counts, "Live Snowflake GEOPULSE_DB.MARTS data active"
        if not pings_df.empty or not stores_df.empty:
            return pings_df, stores_df, counts, "Live Snowflake GEOPULSE_DB.RAW staging data active"
        return None, None, counts, "Connected to Snowflake, but tables are empty; using fallback"
    except Exception as exc:
        return None, None, counts, f"Snowflake fallback active ({type(exc).__name__})"


@st.cache_data(show_spinner=False)
def _generate_hourly_series(seed: int, day_type: str) -> pd.DataFrame:
    hours = list(range(24))
    rng = np.random.default_rng(seed)

    if day_type == "Weekend":
        base = np.array([
            140, 95, 70, 60, 65, 95, 175, 310, 540, 820, 1120, 1360,
            1540, 1620, 1580, 1640, 1820, 2050, 2240, 2180, 1890, 1420, 920, 480
        ])
    else:
        base = np.array([
            190, 125, 85, 70, 90, 165, 360, 690, 1080, 1190, 1060, 1090,
            1180, 1140, 1010, 1080, 1340, 1760, 2120, 2040, 1690, 1140, 640, 310
        ])

    jitter = rng.integers(-55, 75, size=len(hours))
    pings = np.clip(base + jitter, 40, None)
    return pd.DataFrame({
        "hour": hours,
        "hour_label": [f"{h:02d}:00" for h in hours],
        "daypart": [_assign_daypart(h) for h in hours],
        "day_type": day_type,
        "gps_pings": pings,
    })


@st.cache_data(show_spinner=False)
def get_store_footfall_data(day_type: str = "Weekday") -> pd.DataFrame:
    weekend_factor = 1.14 if day_type == "Weekend" else 1.0
    raw_df = pd.DataFrame({
        "store_id": ["ST-101", "ST-102", "ST-103", "ST-104", "ST-105", "ST-106"],
        "store_name": [
            "Hazratganj Flagship",
            "Gomti Nagar Hub",
            "Alambagh Market Store",
            "Indira Nagar Express",
            "Charbagh Transit Store",
            "Mahanagar Corner",
        ],
        "zone": ["Central", "East", "South", "North-East", "South-Central", "North"],
        "lat": [26.8467, 26.8500, 26.8128, 26.8820, 26.8318, 26.8765],
        "lon": [80.9462, 80.9990, 80.9014, 80.9862, 80.9196, 80.9570],
        "catchment_radius_km": [1.4, 1.6, 1.3, 1.2, 1.0, 1.1],
        "base_footfall": [4820, 4390, 3710, 3480, 3290, 2940],
        "avg_dwell_mins": [24.5, 21.0, 16.5, 18.0, 12.5, 19.5],
    })
    raw_df["estimated_footfall"] = np.round(raw_df["base_footfall"] * weekend_factor).astype(int)
    return _enrich_store_metrics(raw_df)


def get_rollout_tier_summary(stores_df: pd.DataFrame) -> pd.DataFrame:
    if stores_df.empty:
        return pd.DataFrame(
            columns=["rollout_tier", "stores", "total_footfall", "avg_priority_score", "total_peak_staff"]
        )

    grouped = (
        stores_df.groupby("rollout_tier", as_index=False)
        .agg(
            stores=("store_id", "count"),
            total_footfall=("estimated_footfall", "sum"),
            avg_priority_score=("priority_score", "mean"),
            total_peak_staff=("recommended_peak_staff", "sum"),
        )
        .sort_values("rollout_tier")
        .reset_index(drop=True)
    )
    grouped["avg_priority_score"] = grouped["avg_priority_score"].round(1)
    return grouped


def get_weekday_vs_weekend_store_comparison(stores_df: pd.DataFrame) -> pd.DataFrame:
    if stores_df.empty:
        return pd.DataFrame(
            columns=["store_name", "zone", "weekday_footfall", "weekend_footfall", "footfall_delta", "weekend_lift_pct"]
        )

    wkday_df = get_store_footfall_data("Weekday")[["store_id", "estimated_footfall"]].rename(
        columns={"estimated_footfall": "weekday_footfall"}
    )
    wkend_df = get_store_footfall_data("Weekend")[["store_id", "estimated_footfall"]].rename(
        columns={"estimated_footfall": "weekend_footfall"}
    )
    merged = (
        stores_df[["store_id", "store_name", "zone", "weekend_lift_pct"]]
        .merge(wkday_df, on="store_id", how="left")
        .merge(wkend_df, on="store_id", how="left")
    )
    merged["footfall_delta"] = merged["weekend_footfall"] - merged["weekday_footfall"]
    return merged[[
        "store_name",
        "zone",
        "weekday_footfall",
        "weekend_footfall",
        "footfall_delta",
        "weekend_lift_pct",
    ]]


def get_daypart_summary(hourly_df: pd.DataFrame) -> pd.DataFrame:
    if hourly_df.empty:
        return pd.DataFrame(columns=["daypart", "hours_count", "total_pings", "ping_share_pct", "avg_hourly_pings"])

    grouped = (
        hourly_df.groupby("daypart", as_index=False)
        .agg(
            hours_count=("hour", "count"),
            total_pings=("gps_pings", "sum"),
            avg_hourly_pings=("gps_pings", "mean"),
        )
    )
    total_pings = float(grouped["total_pings"].sum())
    grouped["ping_share_pct"] = (
        np.round((grouped["total_pings"] / total_pings) * 100.0, 1) if total_pings > 0 else 0.0
    )
    grouped["avg_hourly_pings"] = grouped["avg_hourly_pings"].round(0).astype(int)
    grouped["daypart"] = pd.Categorical(grouped["daypart"], categories=DAYPART_ORDER, ordered=True)
    return grouped.sort_values("daypart").reset_index(drop=True)


def get_zone_summary(stores_df: pd.DataFrame, merged_df: pd.DataFrame | None = None) -> pd.DataFrame:
    if stores_df.empty:
        return pd.DataFrame(
            columns=[
                "zone",
                "stores",
                "total_footfall",
                "footfall_share_pct",
                "avg_dwell_mins",
                "avg_engagement_index",
                "avg_opportunity_score",
                "avg_evening_peak_share_pct",
            ]
        )

    working_df = stores_df.copy()
    if merged_df is not None and not merged_df.empty and "evening_peak_share_pct" in merged_df.columns:
        working_df = working_df.merge(
            merged_df[["store_id", "evening_peak_share_pct"]],
            on="store_id",
            how="left",
        )
    else:
        working_df["evening_peak_share_pct"] = 0.0

    grouped = (
        working_df.groupby("zone", as_index=False)
        .agg(
            stores=("store_id", "count"),
            total_footfall=("estimated_footfall", "sum"),
            avg_dwell_mins=("avg_dwell_mins", "mean"),
            avg_engagement_index=("engagement_index", "mean"),
            avg_opportunity_score=("opportunity_score", "mean"),
            avg_evening_peak_share_pct=("evening_peak_share_pct", "mean"),
        )
        .sort_values("total_footfall", ascending=False)
        .reset_index(drop=True)
    )
    total_ff = float(grouped["total_footfall"].sum())
    grouped["footfall_share_pct"] = (
        np.round((grouped["total_footfall"] / total_ff) * 100.0, 1) if total_ff > 0 else 0.0
    )
    grouped["avg_dwell_mins"] = grouped["avg_dwell_mins"].round(1)
    grouped["avg_engagement_index"] = grouped["avg_engagement_index"].round(1)
    grouped["avg_opportunity_score"] = grouped["avg_opportunity_score"].round(1)
    grouped["avg_evening_peak_share_pct"] = grouped["avg_evening_peak_share_pct"].round(1)
    return grouped[[
        "zone",
        "stores",
        "total_footfall",
        "footfall_share_pct",
        "avg_dwell_mins",
        "avg_engagement_index",
        "avg_opportunity_score",
        "avg_evening_peak_share_pct",
    ]]


def get_placeholder_hourly_mobility(
    store_filter: str = "All Stores",
    zone_filter: str = "All Zones",
    day_type: str = "Weekday",
) -> pd.DataFrame:
    key = f"{store_filter}|{zone_filter}|{day_type}"
    seed = 105 if key == "All Stores|All Zones|Weekday" else (abs(hash(key)) % 100000)
    df = _generate_hourly_series(seed, day_type).copy()

    mult = 1.0
    if zone_filter != "All Zones" and zone_filter in ZONE_PROFILES:
        profile = ZONE_PROFILES[zone_filter]
        mult = profile["multiplier"] * (profile["weekend_boost"] if day_type == "Weekend" else 1.0)

    if store_filter != "All Stores":
        stores = get_store_footfall_data(day_type)
        match = stores[stores["store_name"] == store_filter]
        if not match.empty:
            store_scale = float(match["estimated_footfall"].iloc[0]) / float(stores["estimated_footfall"].mean())
            mult *= round(store_scale, 3)

    df["gps_pings"] = np.round(df["gps_pings"] * mult).astype(int)
    return df


def load_mobility_data(
    store_filter: str = "All Stores",
    zone_filter: str = "All Zones",
    min_dwell_mins: float = 0.0,
    day_type: str = "Weekday",
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, int], str]:
    mart_df, _, layer_counts, sf_msg = _fetch_snowflake_layers()

    hourly_df = get_placeholder_hourly_mobility(
        store_filter=store_filter,
        zone_filter=zone_filter,
        day_type=day_type,
    )
    stores_df = get_store_footfall_data(day_type=day_type).copy()

    if mart_df is not None and not mart_df.empty:
        required_cols = {"store_id", "store_name", "zone", "lat", "lon", "estimated_footfall", "avg_dwell_mins"}
        if required_cols.issubset(set(mart_df.columns)):
            live_stores = mart_df.copy()
            if "catchment_radius_km" not in live_stores.columns:
                live_stores["catchment_radius_km"] = 1.2
            stores_df = _enrich_store_metrics(live_stores)

    if zone_filter != "All Zones":
        stores_df = stores_df[stores_df["zone"] == zone_filter]

    if min_dwell_mins > 0.0:
        stores_df = stores_df[stores_df["avg_dwell_mins"] >= min_dwell_mins]

    if store_filter != "All Stores":
        matched = stores_df[stores_df["store_name"] == store_filter]
        if not matched.empty:
            stores_df = matched

    stores_df = stores_df.reset_index(drop=True)
    if not stores_df.empty:
        total_filtered_ff = float(stores_df["estimated_footfall"].sum())
        stores_df["footfall_share_pct"] = (
            np.round((stores_df["estimated_footfall"] / total_filtered_ff) * 100.0, 1)
            if total_filtered_ff > 0
            else 0.0
        )

    status = (
        f"{sf_msg} | {day_type} | Zone: {zone_filter} | "
        f"Store: {store_filter} | Min Dwell: {min_dwell_mins:.1f}m"
    )
    return hourly_df, stores_df, layer_counts, status


def get_clean_merged_dataset(day_type: str = "Weekday") -> pd.DataFrame:
    stores_df = get_store_footfall_data(day_type=day_type).copy()
    peak_pings: list[int] = []
    peak_hours: list[str] = []
    evening_shares: list[float] = []

    for _, row in stores_df.iterrows():
        s_hourly = get_placeholder_hourly_mobility(
            store_filter=str(row["store_name"]),
            zone_filter=str(row["zone"]),
            day_type=day_type,
        )
        peak_row = s_hourly.loc[s_hourly["gps_pings"].idxmax()]
        peak_pings.append(int(peak_row["gps_pings"]))
        peak_hours.append(str(peak_row["hour_label"]))

        total_s_pings = float(s_hourly["gps_pings"].sum())
        eve_s_pings = float(s_hourly[s_hourly["hour"].between(17, 20)]["gps_pings"].sum())
        eve_pct = round((eve_s_pings / total_s_pings) * 100.0, 1) if total_s_pings > 0 else 0.0
        evening_shares.append(eve_pct)

    stores_df["day_type"] = day_type
    stores_df["peak_hour"] = peak_hours
    stores_df["peak_hourly_pings"] = peak_pings
    stores_df["evening_peak_share_pct"] = evening_shares
    stores_df["traffic_profile"] = stores_df["evening_peak_share_pct"].map(_classify_traffic_profile)

    zone_avg_share = stores_df.groupby("zone")["evening_peak_share_pct"].transform("mean")
    stores_df["peak_vs_zone_pct"] = np.round(stores_df["evening_peak_share_pct"] - zone_avg_share, 1)

    return stores_df.drop(columns=["marker_size", "marker_color"])


def run_data_quality_checks(hourly_df: pd.DataFrame, stores_df: pd.DataFrame) -> pd.DataFrame:
    unique_ids = int(stores_df["store_id"].nunique()) == int(len(stores_df)) if not stores_df.empty else True
    valid_coords = (
        bool(stores_df["lat"].between(-90, 90).all() and stores_df["lon"].between(-180, 180).all())
        if not stores_df.empty else True
    )
    non_neg_metrics = (
        bool((stores_df["estimated_footfall"] >= 0).all() and (stores_df["avg_dwell_mins"] >= 0).all())
        if not stores_df.empty else True
    )
    hourly_complete = bool((hourly_df["gps_pings"] >= 0).all()) if not hourly_df.empty else True

    return pd.DataFrame({
        "Check": [
            "Unique Store IDs",
            "Valid Latitude / Longitude Bounds",
            "Non-Negative Footfall & Dwell",
            "Non-Negative Hourly Ping Counts",
        ],
        "Result": [
            "PASS" if unique_ids else "FAIL",
            "PASS" if valid_coords else "FAIL",
            "PASS" if non_neg_metrics else "FAIL",
            "PASS" if hourly_complete else "FAIL",
        ],
        "Details": [
            f"{len(stores_df)} stores validated",
            "All coordinates within valid WGS84 bounds",
            "Footfall and dwell values strictly >= 0",
            f"{len(hourly_df)} hourly intervals checked",
        ],
    })


def get_release_readiness_summary(source_status: str, stores_df: pd.DataFrame, qa_df: pd.DataFrame) -> pd.DataFrame:
    all_qa_pass = bool((qa_df["Result"] == "PASS").all()) if not qa_df.empty else True
    return pd.DataFrame({
        "Workstream": [
            "Target Branch & Role",
            "Dashboard UI & Multi-Tab Suite",
            "Data Layer & Mart Resilience",
            "Data Quality & Export Readiness",
        ],
        "State": [
            "member-3-Dashboard-and-Visualization (Member 3)",
            "7 Tabs Active (Overview, Map, Stores, Deep-Dive, Zones, EDA, Pipeline)",
            source_status.split("|")[0].strip(),
            "FINAL SPRINT COMPLETE (DAY 20/20)" if all_qa_pass else "REVIEW REQUIRED",
        ],
        "Coverage": [
            "GeoPulse Hyperlocal Retail Mobility Analytics",
            f"{len(stores_df)} stores in current filter view",
            "Live Snowflake MARTS/RAW probe + resilient profile fallback",
            "CSV merged export + Markdown executive brief active",
        ],
    })


def get_sprint_delivery_manifest() -> pd.DataFrame:
    return pd.DataFrame({
        "Sprint Phase": [
            "Days 1-3 (Foundation)",
            "Days 4-10 (Core Dashboard & EDA)",
            "Days 11-13 (Mart Probe & Dayparts)",
            "Days 14-18 (Density, Scoring & Tiers)",
            "Days 19-20 (Hardening & Sign-Off)",
        ],
        "Deliverable": [
            "Branch setup, Snowflake/dbt layer alignment & staging views",
            "Dark glassmorphism UI, KPIs, hotspot map, drill-down & docs/ed_summary.md",
            "Mart-first loader probe, peak delta, daypart breakdown & action matrix",
            "Catchment density, QA checks, opportunity/priority scores & staffing tiers",
            "Mart schema guard, executive brief export & 20-day sprint completion",
        ],
        "Status": [
            "Completed",
            "Completed",
            "Completed",
            "Completed",
            "Completed (Day 20)",
        ],
    })


def get_executive_brief_markdown(
    day_type: str,
    window_mode: str,
    summary: dict[str, str],
    zone_df: pd.DataFrame,
    daypart_df: pd.DataFrame,
    tier_df: pd.DataFrame | None = None,
) -> str:
    top_zone = (
        f"{zone_df.iloc[0]['zone']} ({int(zone_df.iloc[0]['total_footfall']):,} footfall)"
        if not zone_df.empty else "N/A"
    )
    top_daypart = (
        f"{daypart_df.sort_values('total_pings', ascending=False).iloc[0]['daypart']}"
        if not daypart_df.empty else "N/A"
    )
    tier_line = (
        f"{tier_df.iloc[0]['rollout_tier']} ({int(tier_df.iloc[0]['stores'])} stores, "
        f"{int(tier_df.iloc[0]['total_peak_staff'])} peak staff)"
        if tier_df is not None and not tier_df.empty else "N/A"
    )
    return (
        f"# GeoPulse Executive Mobility Brief ({day_type})\n\n"
        f"- **Time Window:** {window_mode}\n"
        f"- **Window GPS Pings:** {summary['window_pings']}\n"
        f"- **Peak Activity Hour:** {summary['peak_hour']} ({summary['peak_pings']}, {summary['peak_delta_text']})\n"
        f"- **Dominant Daypart:** {top_daypart}\n"
        f"- **Filtered Footfall:** {summary['filtered_footfall']} ({summary['store_count']})\n"
        f"- **Average Dwell & Engagement:** {summary['avg_dwell']} | {summary['avg_engagement']}\n"
        f"- **Top Engagement Store:** {summary['top_store']}\n"
        f"- **Leading Retail Zone:** {top_zone}\n"
        f"- **Lead Rollout Cohort:** {tier_line}\n"
    )


def get_mobility_summary(hourly_df: pd.DataFrame, stores_df: pd.DataFrame) -> dict[str, str]:
    total_pings = int(hourly_df["gps_pings"].sum()) if not hourly_df.empty else 0
    if not hourly_df.empty:
        peak_row = hourly_df.loc[hourly_df["gps_pings"].idxmax()]
        peak_hour = str(peak_row["hour_label"])
        peak_pings = int(peak_row["gps_pings"])
        avg_pings = float(hourly_df["gps_pings"].mean())
        uplift_pct = ((peak_pings - avg_pings) / avg_pings * 100.0) if avg_pings > 0 else 0.0
        peak_delta_text = f"+{uplift_pct:.1f}% vs. window avg"
    else:
        peak_hour = "N/A"
        peak_pings = 0
        peak_delta_text = "No data"

    total_footfall = int(stores_df["estimated_footfall"].sum()) if not stores_df.empty else 0
    avg_dwell = float(stores_df["avg_dwell_mins"].mean()) if not stores_df.empty else 0.0
    avg_engagement = float(stores_df["engagement_index"].mean()) if not stores_df.empty else 0.0

    if not stores_df.empty:
        top_store_row = stores_df.sort_values("engagement_index", ascending=False).iloc[0]
        top_store = f"{top_store_row['store_name']} ({top_store_row['engagement_index']} eng. idx)"
    else:
        top_store = "No matching stores"

    return {
        "window_pings": f"{total_pings:,}",
        "peak_hour": peak_hour,
        "peak_pings": f"{peak_pings:,} pings at peak",
        "peak_delta_text": peak_delta_text,
        "filtered_footfall": f"{total_footfall:,}",
        "store_count": f"{len(stores_df)} stores in view",
        "avg_dwell": f"{avg_dwell:.1f} min",
        "avg_engagement": f"{avg_engagement:.1f} avg engagement",
        "top_store": top_store,
    }