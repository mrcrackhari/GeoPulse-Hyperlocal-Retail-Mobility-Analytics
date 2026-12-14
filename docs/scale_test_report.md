# Scale & Determinism Test Report — Member 2

Owner: Member 2 (`member-2-Data-Analysis-and-SQL`)  
Environment: Local Windows Workstation (16 GB RAM, `driver-memory=4g`, PySpark `3.4.1`, Apache Sedona `1.5.1`, H3 `3.7.7`)

---

## 1. Benchmark Summary (10M Pings × 5,000 Stores)

| Pipeline Stage | Input Volume | Output Volume | Runtime | Throughput | Peak Memory | Status |
|---|---|---|---|---|---|---|
| Broadcast Spatial Join (`spatial_join.py`) | `9,999,996` pings × `5,000` stores | `3,997,656` matches (`16` Parquet files) | `14.9 s` | `669,694 pings/s` | `2,583 MB` (audited) | **PASS** |
| H3 Res-8 Aggregation (`hexagon_aggregation.py`) | `9,999,996` pings (`30` daily files) | `625,751` rows (`13,111` unique hexes) | `104.7 s` | `95,511 pings/s` | `< 4,096 MB` (`0` OOMs) | **PASS** |

---

## 2. Spatial Join Memory & Partition Sweep (5-Run Audit)

Evaluated `spark.sql.shuffle.partitions`, `--by-day` batching, and `BROADCAST(stores)` hints on `9,999,996` GPS pings against `5,000` store catchments (`driver-memory=4g`):

| Run | Shuffle Partitions | `--by-day` | Broadcast Hint | Driver Memory | Runtime | Peak Memory | OOM |
|---|---|---|---|---|---|---|---|
| 1 (Selected Default) | `64` | `no` | `yes` | `4g` | `22 s` (`0.4 min`) | `2,583 MB` | No |
| 2 | `16` | `no` | `yes` | `4g` | `17 s` (`0.3 min`) | `3,734 MB` | No |
| 3 | `200` | `no` | `yes` | `4g` | `34 s` (`0.6 min`) | `3,350 MB` | No |
| 4 | `64` | `yes` | `yes` | `4g` | `94 s` (`1.6 min`) | `2,411 MB` | No |
| 5 (No Broadcast) | `64` | `no` | `no` | `4g` | `54 s` (`0.9 min`) | `4,799 MB` | No |

### Key Scaling Takeaways
* **Broadcast Join Advantage:** Broadcasting the 5,000-store table (~`1.5 MB` in memory) cuts peak RSS by **46.2%** (`2,583 MB` vs. `4,799 MB` in Run 5) and avoids shuffling 10M GPS points across the network/disk.
* **Partition Sweet Spot (`64`):** `shuffle_partitions=64` balances task scheduling overhead (`34 s` at `200` partitions) against per-task memory pressure (`3,734 MB` at `16` partitions).
* **Low-RAM Fallback (`--by-day`):** Processing day-by-day drops peak memory to `2,411 MB` (`94 s`), providing a safe fallback if host RAM is constrained.

---

## 3. Determinism & Mass-Conservation Verification

1. **Spatial Join Match Consistency:** Across all full-scale runs (`9,999,996` pings × `5,000` stores), `ST_Contains(catchment_geog, ST_Point(lon, lat))` produces exactly `3,997,656` ping-store matches (`39.977` matches per 100 pings) with zero duplicate `(device_id, ts, store_id)` records.
2. **H3 Ping Mass Conservation:** Summing `ping_count` across all `625,751` output hexbin rows equals `9,999,996`—matching raw input pings with zero dropped or duplicated coordinates.
3. **Coordinate-Order Guard Determinism:** Enforcing `ST_Point(lon, lat)` in Sedona/Snowflake and `h3.geo_to_h3(lat, lon, 8)` in Python eliminates hemisphere-flip anomalies and ensures identical hexagon assignments across local Parquet and Snowflake `RAW.H3_HEXBINS`.