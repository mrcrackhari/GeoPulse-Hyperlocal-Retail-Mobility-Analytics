from __future__ import annotations

from pathlib import Path
import sys
import pandas as pd
import streamlit as st

DASHBOARD_DIR = Path(__file__).resolve().parent
if str(DASHBOARD_DIR) not in sys.path:
    sys.path.insert(0, str(DASHBOARD_DIR))

from data_loader import (
    get_clean_merged_dataset,
    get_daypart_summary,
    get_executive_brief_markdown,
    get_mobility_summary,
    get_placeholder_hourly_mobility,
    get_release_readiness_summary,
    get_rollout_tier_summary,
    get_sprint_delivery_manifest,
    get_store_footfall_data,
    get_weekday_vs_weekend_store_comparison,
    get_zone_summary,
    load_mobility_data,
    run_data_quality_checks,
)


st.set_page_config(
    page_title="GeoPulse | Hyperlocal Retail Mobility",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
        .stApp {
            background: radial-gradient(circle at top left, #132238 0%, #0b111e 55%, #070b14 100%);
            color: #e6edf7;
        }
        [data-testid="stSidebar"] {
            background: rgba(15, 23, 42, 0.78);
            backdrop-filter: blur(12px);
            border-right: 1px solid rgba(148, 163, 184, 0.16);
        }
        [data-testid="stMetric"] {
            background: rgba(20, 30, 48, 0.68);
            backdrop-filter: blur(12px);
            border: 1px solid rgba(148, 163, 184, 0.18);
            border-radius: 14px;
            padding: 14px 18px;
        }
        .status-banner {
            background: rgba(30, 41, 59, 0.65);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(148, 163, 184, 0.2);
            border-radius: 12px;
            padding: 10px 14px;
            font-size: 0.9rem;
            color: #cbd5e1;
            margin-bottom: 0.75rem;
        }
        .insight-banner {
            background: rgba(16, 42, 67, 0.72);
            backdrop-filter: blur(10px);
            border: 1px solid rgba(56, 189, 248, 0.28);
            border-radius: 12px;
            padding: 10px 14px;
            font-size: 0.92rem;
            color: #e0f2fe;
            margin-bottom: 1rem;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


def main() -> None:
    st.title("GeoPulse Hyperlocal Retail Mobility Analytics")
    st.caption("Day 20 Visualization Lead - 20-Day Sprint Final Sign-Off & Delivery Manifest")

    with st.sidebar:
        st.header("Filters")
        if st.button("Reset Filters", width="stretch"):
            st.session_state["day_type"] = "Weekday"
            st.session_state["selected_zone"] = "All Zones"
            st.session_state["selected_store"] = "All Stores"
            st.session_state["window_mode"] = "Full Day (24h)"
            st.session_state["min_dwell"] = 0.0

        day_type = st.radio("Day Profile", options=["Weekday", "Weekend"], index=0, key="day_type")

        catalog_df = get_store_footfall_data(day_type=day_type)
        zone_options = ["All Zones"] + sorted(catalog_df["zone"].unique().tolist())
        selected_zone = st.selectbox("Retail Zone", options=zone_options, index=0, key="selected_zone")

        filtered_catalog = (
            catalog_df if selected_zone == "All Zones"
            else catalog_df[catalog_df["zone"] == selected_zone]
        )
        store_options = ["All Stores"] + filtered_catalog["store_name"].tolist()
        if st.session_state.get("selected_store", "All Stores") not in store_options:
            st.session_state["selected_store"] = "All Stores"
        selected_store = st.selectbox("Store Location", options=store_options, index=0, key="selected_store")

        window_mode = st.radio(
            "Time Window",
            options=["Full Day (24h)", "Peak Hours (17:00-21:00)"],
            index=0,
            key="window_mode",
        )
        min_dwell = st.slider(
            "Minimum Avg Dwell (mins)",
            min_value=0.0,
            max_value=25.0,
            value=0.0,
            step=2.5,
            key="min_dwell",
        )

    hourly_df, stores_df, layer_counts, source_status = load_mobility_data(
        store_filter=selected_store,
        zone_filter=selected_zone,
        min_dwell_mins=min_dwell,
        day_type=day_type,
    )
    if window_mode == "Peak Hours (17:00-21:00)":
        hourly_df = hourly_df[hourly_df["hour"].between(17, 21)].reset_index(drop=True)

    summary = get_mobility_summary(hourly_df, stores_df)
    merged_clean_df = get_clean_merged_dataset(day_type=day_type)
    zone_df = get_zone_summary(stores_df, merged_df=merged_clean_df)
    daypart_df = get_daypart_summary(hourly_df)
    wk_compare_df = get_weekday_vs_weekend_store_comparison(stores_df)
    tier_df = get_rollout_tier_summary(stores_df)
    qa_df = run_data_quality_checks(hourly_df, stores_df)
    readiness_df = get_release_readiness_summary(source_status, stores_df, qa_df)
    manifest_df = get_sprint_delivery_manifest()

    st.markdown(f'<div class="status-banner">{source_status}</div>', unsafe_allow_html=True)
    st.markdown(
        f'<div class="insight-banner"><strong>Key Takeaway:</strong> Peak activity hits at '
        f'<strong>{summary["peak_hour"]}</strong> ({summary["peak_pings"]}, {summary["peak_delta_text"]}) '
        f'on <strong>{day_type}s</strong>; top engagement leader in view: <strong>{summary["top_store"]}</strong>.</div>',
        unsafe_allow_html=True,
    )

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Window GPS Pings", summary["window_pings"], f"{day_type} | {window_mode}")
    col2.metric("Filtered Footfall", summary["filtered_footfall"], summary["store_count"])
    col3.metric("Peak Hour", summary["peak_hour"], summary["peak_delta_text"])
    col4.metric("Avg Store Dwell", summary["avg_dwell"], summary["avg_engagement"])

    tab_overview, tab_map, tab_stores, tab_drilldown, tab_zones, tab_eda, tab_pipeline = st.tabs([
        "Overview & Day Comparison",
        "Geospatial Hotspot Map",
        "Store Rankings & Share",
        "Store Deep-Dive",
        "Zone Rollup",
        "EDA Findings",
        "Staging & Pipeline",
    ])

    with tab_overview:
        st.subheader(f"Hourly GPS Ping Volume ({day_type})")
        if hourly_df.empty:
            st.info("No hourly mobility rows match the active filter selection.")
        else:
            st.line_chart(hourly_df.set_index("hour_label")[["gps_pings"]], height=290)

            st.subheader("Daypart Traffic Share & Average Hourly Pings")
            if not daypart_df.empty:
                st.bar_chart(daypart_df.set_index("daypart")[["total_pings", "avg_hourly_pings"]], height=240)
                st.dataframe(daypart_df, width="stretch", hide_index=True)

            st.subheader("Weekday vs. Weekend Hourly Comparison")
            weekday_df = get_placeholder_hourly_mobility(
                store_filter=selected_store,
                zone_filter=selected_zone,
                day_type="Weekday",
            )
            weekend_df = get_placeholder_hourly_mobility(
                store_filter=selected_store,
                zone_filter=selected_zone,
                day_type="Weekend",
            )
            if window_mode == "Peak Hours (17:00-21:00)":
                weekday_df = weekday_df[weekday_df["hour"].between(17, 21)]
                weekend_df = weekend_df[weekend_df["hour"].between(17, 21)]

            compare_df = pd.DataFrame({
                "Weekday": weekday_df.set_index("hour_label")["gps_pings"],
                "Weekend": weekend_df.set_index("hour_label")["gps_pings"],
            })
            st.line_chart(compare_df, height=260)

            st.subheader("Weekday vs. Weekend Store Footfall Lift")
            if not wk_compare_df.empty:
                st.dataframe(wk_compare_df, width="stretch", hide_index=True)

    with tab_map:
        st.subheader("Hyperlocal Retail Mobility Hotspot Map")
        if stores_df.empty:
            st.info("No store coordinates available for the active filter selection.")
        else:
            st.map(
                stores_df,
                latitude="lat",
                longitude="lon",
                size="marker_size",
                color="marker_color",
                height=420,
            )
            st.dataframe(
                stores_df[[
                    "footfall_rank",
                    "store_name",
                    "zone",
                    "catchment_radius_km",
                    "footfall_density_sqkm",
                    "estimated_footfall",
                    "avg_dwell_mins",
                    "engagement_index",
                ]],
                width="stretch",
                hide_index=True,
            )

    with tab_stores:
        st.subheader("Ranked Store Footfall & Engagement Index")
        if stores_df.empty:
            st.info("No stores match the current zone or minimum dwell filter.")
        else:
            st.bar_chart(stores_df.set_index("store_name")[["estimated_footfall", "engagement_index"]], height=290)

            st.subheader("Rollout Tier Summary & Peak Staffing Allocation")
            if not tier_df.empty:
                st.dataframe(tier_df, width="stretch", hide_index=True)

            st.subheader("Evening Peak Share (%) & Opportunity Score by Store")
            peak_conc_df = merged_clean_df[merged_clean_df["store_name"].isin(stores_df["store_name"])]
            if not peak_conc_df.empty:
                st.bar_chart(
                    peak_conc_df.set_index("store_name")[["evening_peak_share_pct", "opportunity_score"]],
                    height=240,
                )

            st.subheader("Dwell Segment Distribution")
            segment_counts = (
                stores_df.groupby("dwell_segment", as_index=False)["store_id"]
                .count()
                .rename(columns={"store_id": "stores"})
            )
            st.bar_chart(segment_counts.set_index("dwell_segment")[["stores"]], height=220)

            st.subheader("Store Performance & Operational Action Matrix")
            display_stores = stores_df.drop(columns=["marker_size", "marker_color"])
            st.dataframe(display_stores, width="stretch", hide_index=True)

            csv_bytes = merged_clean_df.to_csv(index=False).encode("utf-8")
            st.download_button(
                label="Download Clean Merged Store & Peak Dataset (CSV)",
                data=csv_bytes,
                file_name=f"geopulse_clean_merged_{day_type.lower()}.csv",
                mime="text/csv",
            )

    with tab_drilldown:
        st.subheader("Single-Store Hourly Benchmark vs. Zone Baseline")
        if stores_df.empty:
            st.info("No stores available for drill-down under the current filters.")
        else:
            drill_store = st.selectbox(
                "Select Store to Benchmark",
                options=stores_df["store_name"].tolist(),
                index=0,
            )
            store_meta = stores_df[stores_df["store_name"] == drill_store].iloc[0]
            store_zone = str(store_meta["zone"])
            store_peak_row = merged_clean_df[merged_clean_df["store_name"] == drill_store]
            eve_share_val = (
                f"{store_peak_row['evening_peak_share_pct'].iloc[0]}% evening share"
                if not store_peak_row.empty else str(store_meta["dwell_segment"])
            )
            peak_zone_delta = (
                f"{store_peak_row['peak_vs_zone_pct'].iloc[0]:+.1f} pts vs. zone"
                if not store_peak_row.empty else "N/A"
            )
            traffic_prof_text = (
                str(store_peak_row["traffic_profile"].iloc[0])
                if not store_peak_row.empty else str(store_meta["dwell_segment"])
            )

            d_col1, d_col2, d_col3, d_col4 = st.columns(4)
            d_col1.metric(
                "Store Footfall",
                f"{int(store_meta['estimated_footfall']):,}",
                f"{store_meta['footfall_share_pct']}% of filtered view",
            )
            d_col2.metric(
                "Average Dwell",
                f"{store_meta['avg_dwell_mins']} min",
                f"{store_meta['dwell_vs_avg_mins']:+.1f}m vs. avg",
            )
            d_col3.metric(
                "Priority & Tier",
                f"{store_meta['priority_score']} / 100",
                str(store_meta["rollout_tier"]),
            )
            d_col4.metric(
                "Peak Floor Staff",
                f"{int(store_meta['recommended_peak_staff'])} staff",
                eve_share_val,
            )

            st.info(
                f"Traffic Rhythm: {traffic_prof_text} ({peak_zone_delta}) | "
                f"Recommended Action: {store_meta['recommended_action']}"
            )

            store_hourly = get_placeholder_hourly_mobility(
                store_filter=drill_store,
                zone_filter=store_zone,
                day_type=day_type,
            )
            zone_hourly = get_placeholder_hourly_mobility(
                store_filter="All Stores",
                zone_filter=store_zone,
                day_type=day_type,
            )
            if window_mode == "Peak Hours (17:00-21:00)":
                store_hourly = store_hourly[store_hourly["hour"].between(17, 21)]
                zone_hourly = zone_hourly[zone_hourly["hour"].between(17, 21)]

            benchmark_df = pd.DataFrame({
                drill_store: store_hourly.set_index("hour_label")["gps_pings"],
                f"{store_zone} Zone Baseline": zone_hourly.set_index("hour_label")["gps_pings"],
            })
            st.line_chart(benchmark_df, height=280)

            st.subheader("Head-to-Head Multi-Store Hourly Comparison")
            available_stores = stores_df["store_name"].tolist()
            default_compare = available_stores[:2] if len(available_stores) >= 2 else available_stores
            selected_compare_stores = st.multiselect(
                "Pick Stores to Compare Side by Side",
                options=available_stores,
                default=default_compare,
            )
            if selected_compare_stores:
                multi_series: dict[str, pd.Series] = {}
                for comp_store in selected_compare_stores:
                    comp_zone = str(stores_df[stores_df["store_name"] == comp_store]["zone"].iloc[0])
                    comp_hourly = get_placeholder_hourly_mobility(
                        store_filter=comp_store,
                        zone_filter=comp_zone,
                        day_type=day_type,
                    )
                    if window_mode == "Peak Hours (17:00-21:00)":
                        comp_hourly = comp_hourly[comp_hourly["hour"].between(17, 21)]
                    multi_series[comp_store] = comp_hourly.set_index("hour_label")["gps_pings"]
                st.line_chart(pd.DataFrame(multi_series), height=280)

    with tab_zones:
        st.subheader("Zone-Level Footfall & Engagement Summary")
        if zone_df.empty:
            st.info("No zone metrics available for the active filter selection.")
        else:
            st.bar_chart(
                zone_df.set_index("zone")[["total_footfall", "avg_engagement_index", "avg_opportunity_score"]],
                height=290,
            )
            st.dataframe(zone_df, width="stretch", hide_index=True)

    with tab_eda:
        st.subheader("Exploratory Data Analysis Summary")
        top_zone_text = (
            f"{zone_df.iloc[0]['zone']} ({int(zone_df.iloc[0]['total_footfall']):,} footfall)"
            if not zone_df.empty else "N/A"
        )
        top_daypart_text = (
            f"{daypart_df.sort_values('total_pings', ascending=False).iloc[0]['daypart']} "
            f"({daypart_df.sort_values('total_pings', ascending=False).iloc[0]['ping_share_pct']}% share)"
            if not daypart_df.empty else "N/A"
        )
        top_opp_text = (
            f"{stores_df.sort_values('priority_score', ascending=False).iloc[0]['store_name']} "
            f"({stores_df.sort_values('priority_score', ascending=False).iloc[0]['rollout_tier']})"
            if not stores_df.empty else "N/A"
        )
        st.markdown(
            f"""
            * **Active Profile & Window:** `{day_type}` across `{window_mode}` with `{summary["window_pings"]}` total GPS pings and peak hour at `{summary["peak_hour"]}` (`{summary["peak_delta_text"]}`).
            * **Dominant Daypart:** `{top_daypart_text}` captures the largest share of traffic in the selected window.
            * **Top Engagement & Rollout Cohort:** `{summary["top_store"]}` leads engagement; top rollout priority in view is `{top_opp_text}` (`{summary["store_count"]}`, average dwell `{summary["avg_dwell"]}`).
            * **Leading Zone in View:** `{top_zone_text}`.
            * **Documentation File:** Saved at `docs/ed_summary.md` for sprint review and team handoff.
            """
        )

        brief_md = get_executive_brief_markdown(day_type, window_mode, summary, zone_df, daypart_df, tier_df)
        st.download_button(
            label="Download Executive Mobility Brief (Markdown)",
            data=brief_md.encode("utf-8"),
            file_name=f"geopulse_executive_brief_{day_type.lower()}.md",
            mime="text/markdown",
        )

    with tab_pipeline:
        st.subheader("Snowflake & dbt Pipeline Readiness")
        pipeline_df = pd.DataFrame({
            "Component": [
                "GEOPULSE_DB.MARTS.fct_store_mobility",
                "GEOPULSE_DB.RAW.stg_gps_pings",
                "GEOPULSE_DB.RAW.stg_stores",
                "Dashboard Data Loader",
            ],
            "Loaded Rows": [
                layer_counts["marts_rows"],
                layer_counts["stg_gps_pings_rows"],
                layer_counts["stg_stores_rows"],
                len(stores_df),
            ],
            "Status": [
                "Mart-First Probe & Schema Guard Active",
                "View Built (Day 3)",
                "View Built (Day 3)",
                "Day 20 Final Sprint Complete",
            ],
            "Next Step": [
                "Populate mart table/view in Snowflake",
                "Query live pings when loaded",
                "Query live stores when loaded",
                "Sprint sign-off & viva/demo walkthrough ready",
            ],
        })
        st.dataframe(pipeline_df, width="stretch", hide_index=True)

        st.subheader("Release Readiness & 20-Day Sprint Manifest")
        st.dataframe(readiness_df, width="stretch", hide_index=True)
        st.dataframe(manifest_df, width="stretch", hide_index=True)

        st.subheader("Automated Dataset Quality Checks")
        st.dataframe(qa_df, width="stretch", hide_index=True)


if __name__ == "__main__":
    main()