FROM apache/airflow:2.8.1-python3.11

USER root

# Install Java 17 for PySpark/Sedona (Member 2's tools)
RUN apt-get update && \
    apt-get install -y openjdk-17-jdk-headless && \
    apt-get clean

# Install pipeline Python dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Install dbt in its own virtualenv to avoid version clashes
RUN python -m venv /opt/dbt_venv && \
    /opt/dbt_venv/bin/pip install dbt-snowflake

USER airflow