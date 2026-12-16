# Spatial & Data Engineering Assumptions — Member 2

Owner: Member 2 (`member-2-Data-Analysis-and-SQL`)  
Scope: `src/spatial/` pipeline, Parquet outputs (`ping_store_matches/`, `h3_hexbins/`), and `GEOPULSE_DB.RAW.H3_HEXBINS`

---

## 1. Coordinate Reference & Spatial Geometry Assumptions

* **WGS84 Datum (`EPSG:4326`):** All raw GPS coordinates (`lat`, `lon`) and generated store catchment polygons are stored in `EPSG:4326`.
* **Local Metric Buffering Approximation:** Store catchment polygons are generated using metric radii converted at each store's local latitude so east-west longitude compression does not skew circular trade areas into ellipses.
* **Strict Boundary Inclusion (`ST_Contains`):** A ping is matched to a store only when `ST_Contains(catchment_geog, ST_Point(lon, lat))` evaluates to `true`. Pings lying exactly on a polygon boundary or outside all catchments remain unmatched (`3,997,656` matched rows out of `9,999,996` pings, or `39.977` matches per 100 pings).
* **Overlapping Trade Areas:** Store catchments are not forced to be mutually exclusive. A single GPS ping falling inside two overlapping store buffers produces two rows in `ping_store_matches/` (one per `store_id`), enabling downstream cannibalization analysis.

---

## 2. H3 Hexagonal Grid Assumptions

* **Resolution 8 Granularity:** All spatial binning uses Uber H3 resolution `8` (average hexagon edge length `~461 m`, average area `~0.737 km²`), balancing hyperlocal neighborhood resolution against manageable warehouse row counts (`13,111` unique hexagons across `625,751` rows).
* **Mass Conservation:** Every valid raw ping maps to exactly one H3 resolution-8 cell via `h3.geo_to_h3(lat, lon, 8)` (latitude first), ensuring `SUM(ping_count)` in `h3_hexbins` equals total input pings (`9,999,996`) with no unmapped drops.
* **Temporal Bucketing:** Pings are aggregated by `(hex_id, day_type, hour_of_day)` in local dataset timestamp hours (`0–23`), where `day_type` splits Monday–Friday (`weekday`) from Saturday–Sunday (`weekend`).

---

## 3. Dataset & Traffic Distribution Assumptions

* **30-Day Observation Window:** The benchmark dataset covers 30 daily Parquet files (`22` weekdays and `8` weekend days), producing a `73.33%` weekday (`7,333,332` pings) to `26.67%` weekend (`2,666,664` pings) split.
* **Stand-In vs. Weighted Simulator Traffic:** While the spatial pipeline preserves exact ping counts and timestamps from raw inputs, hourly ratios (`0.998x` weekday hour 8 vs. hour 13 on uniform stand-in data vs. `~2.67x` on weighted commuter data) reflect upstream simulator weights rather than spatial join filtering.

---

## 4. Compute & Warehouse Assumptions

* **Single-Node Workstation Envelope:** Spark configurations (`driver-memory=4g`, `spark.sql.shuffle.partitions=64`, `BROADCAST(stores)`) assume a 16 GB RAM host machine and a store dimension table small enough (`5,000` polygons, `~1.5 MB`) to broadcast safely without spilling to disk.
* **Snowflake Append/Overwrite Contract (`Contract 9.4`):** `GEOPULSE_DB.RAW.H3_HEXBINS` assumes full partition refreshes (`overwrite=True` via `write_pandas`) rather than incremental row-level upserts.