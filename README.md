# GeoPulse: Hyper-Local Retail Mobility Analytics

**Project:** Infotact Solutions — Advanced Data Analytics Vol. II, Project 2
**Team:** 3 Members | **Cycle:** 5 Nov – 4 Dec 2026
**Status:** Complete (v1.0)

## Overview
GeoPulse is an end-to-end data engineering and spatial analytics platform that synthesizes GPS movement data, performs scalable spatial analysis, models store footfall and cannibalization, and presents insights through an interactive map dashboard.

## Architecture
- **Data Simulator:** Generates 10M synthetic GPS pings (25k devices × 30 days) with planted cohorts for the 30% cannibalization demo.
- **Cloud Warehouse:** Snowflake (`GEOPULSE_DB.RAW` schema) stores raw pings, spatial matches, and H3 hexbins.
- **Analytics Engineering:** dbt models (`staging`, `intermediate`, `marts`) transform raw data into footfall and cannibalization metrics.
- **Spatial Engine:** PySpark + Apache Sedona performs 10M × 5,000 store-polygon spatial joins and H3 resolution-8 aggregation.
- **Orchestration:** Apache Airflow DAG (`geopulse_daily_refresh`) automates daily pipeline runs.
- **Frontend:** Vite + React + Kepler.gl dashboard reads exported JSON/CSV files.

## Repository Structure

geopulse/
├── airflow/ # Airflow DAG and Dockerfile
├── data/ # raw (ignored), processed (ignored), seed (committed)
├── dbt_project/ # dbt models, tests, profiles
├── docs/ # deployment, architecture, progress reports
├── frontend/ # React + Kepler.gl dashboard
├── scripts/ # helper scripts
├── snowflake/ # DDL scripts
├── src/
│ ├── simulator/ # GPS data generation
│ ├── ingestion/ # Snowflake loading
│ ├── spatial/ # PySpark/Sedona joins & H3
│ └── export/ # Dashboard JSON exports
├── tests/ # Unit and integration tests
├── docker-compose.yml # Airflow stack
└── requirements.txt


## Quick Start
1. **Setup Environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # or venv\Scripts\activate on Windows
   pip install -r requirements.txt