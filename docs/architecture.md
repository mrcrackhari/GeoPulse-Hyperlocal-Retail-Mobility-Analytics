# Spatial Analytics Architecture — Member 2

Owner: Member 2 (`member-2-Data-Analysis-and-SQL`)  
Stack: PySpark `3.4.1` · Apache Sedona `1.5.1` · Uber H3 `3.7.7` · PyArrow / Parquet · Snowflake (`GEOPULSE_DB.RAW`)

---

## 1. End-to-End Data Flow

```text
data/seed/stores.csv (5,000 stores)
        │
        ▼  [src/spatial/generate_stores.py + validate_inputs.py]
Metric-buffered store catchment polygons (EPSG:4326)
        │
        ├───────────────────────────────────────────┐
        ▼  BROADCAST(stores) (~1.5 MB)              │
data/raw/gps_pings.parquet (9,999,996 pings)        │
        │                                           │
        ├──► [src/spatial/spatial_join.py] ◄────────┘
        │         │  ST_Contains(catchment_geog, ST_Point(lon, lat))
        │         ▼
        │    data/processed/ping_store_matches/ (3,997,656 rows, 16 Parquet files)
        │         │
        │         ▼  [src/spatial/catchment_analysis.py]
        │    data/processed/catchment_summary.csv (foot traffic, peak hour, cannibalization)
        │
        └──► [src/spatial/hexagon_aggregation.py]
                  │  pandas_udf: h3.geo_to_h3(lat, lon, 8)
                  ▼
             data/processed/h3_hexbins/ (625,751 rows, 13,111 unique hexes, Contract 9.4)
                  │
                  ▼  snowflake.connector.pandas_tools.write_pandas
             GEOPULSE_DB.RAW.H3_HEXBINS (Snowflake warehouse)