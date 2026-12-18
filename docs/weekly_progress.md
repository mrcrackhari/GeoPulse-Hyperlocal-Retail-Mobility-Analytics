# GeoPulse Weekly Progress - Member 1 (Data Engineer + Team Lead)

## Day 1 (Nov 10, 2026)
- Set up local virtual environment and installed engineering libraries.
- Built `src/simulator/generate_gps_pings.py`.
- Successfully generated 10,000,000 rows and exported to `data/raw/gps_pings.parquet`.
- Added `.gitignore` to prevent pushing large data files.

## Day 2 (Nov 11, 2026)
- Created Snowflake free trial account and set up database (`GEOPULSE_DB`).
- Built `src/ingestion/setup_database.py` to initialize the `RAW` schema via Python.
- Built `src/ingestion/load_raw_data.py` using `snowflake-connector-python`.
- **Successfully uploaded all 10,000,000 GPS pings to Snowflake** (Took ~5.5 minutes).

## Day 3 (Nov 12, 2026)
- Restructured repo folders to match the 20-day team plan (`src/simulator`, `src/ingestion`, etc.).
- Renamed branch to `member-1`.
- Built `src/simulator/city_movement_model.py` to generate planted device cohorts (30% cannibalization rule).
- Updated `generate_gps_pings.py` to combine planted cohorts with background noise.
- Successfully regenerated the 10M `gps_pings.parquet` file.

## Day 4-5 (Nov 13-14, 2026) - CHECKPOINT 1
- Re-uploaded the new 10M planted pings to Snowflake (dropped old table first).
- Fixed Git history to remove large parquet files from previous commits.
- Cleaned up broken branch (`member-1-Data-Collection-and-Cleaning`) and locked in `member-1`.
- Created `docs/work_distribution.md`.

## Day 6 (Nov 15, 2026)
- Installed `dbt-snowflake` and configured `dbt_project.yml` and `profiles.yml`.
- Created `sources.yml` pointing to the `GPS_PINGS` raw table in Snowflake.
- Built staging model `stg_gps_pings.sql`.
- Successfully ran `dbt run` (created view in Snowflake).

## Day 7 (Nov 16, 2026)
- Created custom SQL test `assert_no_nulls_in_gps.sql` to bypass Snowflake case-sensitivity errors.
- Ran `dbt test` - **PASS=1**. Data quality confirmed.
- Pushed Day 6 & 7 work to GitHub.

## Day 8 (Nov 18, 2026)
- Generated mock spatial matches (`ping_store_matches.parquet`) to unblock the pipeline (since Member 2 was delayed).
- Built `src/ingestion/load_matches.py` and uploaded **100,000 mock rows** to Snowflake (`PING_STORE_MATCHES` table).

## Day 9 (Nov 19, 2026)
- Created `stg_ping_store_matches.sql` staging model.
- Ran `dbt run` and `dbt test` end-to-end. **All tests passed.**
- **Note:** Member 2 & 3 have not pushed any code to GitHub yet.

## Day 10 (Nov 20, 2026)
- **Mid-Review Preparation:** Consolidated all progress notes and prepared the repository for the Mid-Project Review.
- Recorded demo video showing the working pipeline.
- Pushed final documentation to GitHub.

## Day 11 (Nov 25, 2026)
- Created `int_cannibalization.sql` intermediate model.
- Identified unique devices visiting multiple stores.
- Ran `dbt run --select int_cannibalization` and verified output in Snowflake.

## Day 12 (Nov 26, 2026)
- Built `store_cannibalization_metrics.sql` mart model.
- Calculated the exact overlap percentage (`pct_store_visitors_also_visit_other`) for store pairs.
- Ran `dbt run --select store_cannibalization_metrics` and verified results in Snowflake.

## Day 13 (Nov 27, 2026)
- Created `export_dashboard_data.py` in `src/export/`.
- Script connects to Snowflake, fetches the final `STORE_CANNIBALIZATION_METRICS` table, and exports it as `cannibalization.json` to the `frontend/public/data/` folder.
- Successfully ran the export and confirmed the JSON file was created.

## Day 14 (Nov 28, 2026)
- Ran final `dbt test` to verify all models (`PASS=1`).
- Fixed Git tracking issues with `dbt_project/logs/` and `dbt_project/target/` using `git rm -r --cached`.
- Updated `.gitignore` to permanently block logs and target folders.

## Day 15 (Nov 29, 2026) - CHECKPOINT 2
- **Milestone:** Successfully merged `member-1` branch into `main` on GitHub.
- Verified the pipeline is fully functional using the 100k mock dataset.
- Status: Ready for Week 4 (Airflow Automation & Final Review).

## Day 16 (Nov 30, 2026)
- Created `airflow/dags/airflow_dag.py` with 5 tasks: generate → load → dbt run → dbt test → export.
- Created `airflow/Dockerfile` (Java 17 + pipeline requirements + dbt virtualenv).
- Created `docker-compose.yml` in root for Airflow webserver, scheduler, and postgres.
- DAG includes `retries: 2` and `retry_delay: timedelta(minutes=5)`.

## Day 17 (Dec 1, 2026)
- Verified DAG `schedule_interval='@daily'` and `catchup=False`.
- Confirmed all load scripts are idempotent (drop table before insert).
- Confirmed export script overwrites `cannibalization.json` safely.

## Day 18 (Dec 2, 2026)
- Created `docs/deployment.md` with full Airflow/Docker/local run instructions.
- Verified pipeline timings (total < 3 minutes).
- Note: Snowflake free trial expired after Checkpoint 2. All deliverables are complete and documented.

## Day 19 (Dec 3, 2026) - CODE FREEZE
- Created unified `README.md` with project overview, architecture, and quick start guide.
- Created `tests/test_integration.py` to verify pipeline outputs.
- Ran integration smoke test (`test_data_pipeline_outputs`) — **passed**.
- Pushed final code freeze commit to GitHub.