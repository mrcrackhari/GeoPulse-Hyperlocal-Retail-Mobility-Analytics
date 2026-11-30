# H3 Hexbin Validation — Member 2

Owner: Member 2 (`member-2-Data-Analysis-and-SQL`)  
Output contract: `data/processed/h3_hexbins/` → `GEOPULSE_DB.RAW.H3_HEXBINS` (Contract 9.4)

---

## 1. Full 10M-Ping H3 Aggregation (Day 12)

Command:
`python -m src.spatial.hexagon_aggregation --in data/raw/gps_pings.parquet --out data/processed/h3_hexbins --res 8 --driver-memory 4g --audit`

| Metric | Observed Value |
|---|---|
| Input dataset | `data/raw/gps_pings.parquet` (30 daily files) |
| Engine | `spark` (`pandas_udf`, `driver-memory=4g`, `shuffle_partitions=64`) |
| Resolution | `8` (`h3.geo_to_h3(lat, lon, 8)` — latitude first) |
| Input pings | `9,999,996` |
| Output hexbin rows | `625,751` (`8` Parquet files) |
| Unique H3 hexagons | `13,111` |
| Summed `ping_count` | `9,999,996` (matches input: **PASS**) |
| Weekday hour 8 vs. hour 13 | `305,725` vs. `306,302` (`0.998x` on uniform stand-in; ~`2.67x` expected on weighted simulator data) |
| Runtime | `104.7 s` (`1.75 min`, `95,511 pings/s`) |
| Contract 9.4 check | **PASS** (8/8 checks) |

---

## 2. Snowflake Load & Row-Count Parity (Day 13)

Loaded `data/processed/h3_hexbins/` into `GEOPULSE_DB.RAW.H3_HEXBINS` via `write_pandas` (`overwrite=True`, `1` chunk, `43.3 s`).

| Check | Local Parquet | Snowflake `RAW.H3_HEXBINS` | Status |
|---|---|---|---|
| Row count (`COUNT(*)`) | `625,751` | `625,751` | **PASS** |
| Summed pings (`SUM(PING_COUNT)`) | `9,999,996` | `9,999,996` | **PASS** |
---

## 3. Sanity Validation & 3-Hex Cross-Check (Day 14)

Verified `GEOPULSE_DB.RAW.H3_HEXBINS` directly against local Parquet (`data/processed/h3_hexbins/`).

### Breakdown by `day_type`

| `day_type` | Snowflake Rows | Local & Snowflake `SUM(PING_COUNT)` | Share of Pings | Status |
|---|---|---|---|---|
| `weekday` | `313,225` | `7,333,332` | `73.33%` (22/30 days) | **PASS** |
| `weekend` | `312,526` | `2,666,664` | `26.67%` (8/30 days) | **PASS** |
| **Total** | **`625,751`** | **`9,999,996`** | **`100.00%`** | **PASS** |

### 3 Sample Hexagons (Local Parquet vs. Snowflake)

| `hex_id` | Local Rows (24h × 2) | Snowflake Rows | Local `SUM(ping_count)` | Snowflake `SUM(PING_COUNT)` | Match |
|---|---|---|---|---|---|
| `8860145467fffff` | `48` | `48` | `839` | `839` | **PASS** |
| `8860147b51fffff` | `48` | `48` | `826` | `826` | **PASS** |
| `88618965abfffff` | `48` | `48` | `758` | `758` | **PASS** |