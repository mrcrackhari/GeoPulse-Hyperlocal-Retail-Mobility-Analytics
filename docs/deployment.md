# GeoPulse Deployment Guide

## Prerequisites
- Docker and Docker Compose installed.
- Snowflake account with `GEOPULSE_DB` database created.
- Python 3.13 virtual environment with `requirements.txt` installed.

## 1. Environment Setup
Create a `.env` file in the root folder with your Snowflake credentials:
```text
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=DAGCDID-WV73577
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=GEOPULSE_DB
SNOWFLAKE_SCHEMA=RAW