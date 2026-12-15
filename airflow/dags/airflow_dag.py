from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'geopulse_m1',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'geopulse_daily_refresh',
    default_args=default_args,
    description='GeoPulse end-to-end data pipeline',
    schedule_interval='@daily',
    start_date=datetime(2026, 11, 15),
    catchup=False,
    tags=['geopulse'],
) as dag:

    # Task 1: Generate synthetic GPS data
    generate_data = BashOperator(
        task_id='generate_gps_pings',
        bash_command='python /opt/airflow/src/simulator/generate_gps_pings.py',
    )

    # Task 2: Load raw data into Snowflake
    load_data = BashOperator(
        task_id='load_raw_data_to_snowflake',
        bash_command='python /opt/airflow/src/ingestion/load_raw_data.py',
    )

    # Task 3: Run dbt models
    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command='cd /opt/airflow/dbt_project && dbt run',
    )

    # Task 4: Run dbt tests
    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command='cd /opt/airflow/dbt_project && dbt test',
    )

    # Task 5: Export dashboard data
    export_data = BashOperator(
        task_id='export_dashboard_data',
        bash_command='python /opt/airflow/src/export/export_dashboard_data.py',
    )

    # Task Dependencies
    generate_data >> load_data >> dbt_run >> dbt_test >> export_data