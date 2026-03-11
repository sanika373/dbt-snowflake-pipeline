"""
taxi_pipeline_dag.py
--------------------
Daily Airflow DAG that runs the full NYC Taxi ELT pipeline:
  1. Load yesterday's raw data into Snowflake
  2. Run dbt transformations (staging → intermediate → marts)
  3. Run dbt tests
  4. Send Slack alert on failure (optional)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import subprocess
import sys
import os

# ── Default args ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "sanika",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="taxi_pipeline_daily",
    description="NYC Taxi ELT: ingest raw data → dbt transform → dbt test",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="0 6 * * *",   # 6 AM UTC daily
    catchup=False,
    tags=["nyc_taxi", "dbt", "snowflake"],
) as dag:

    # ── Task 1: Load raw data for yesterday ───────────────────────────────────
    def load_raw_data(**context):
        execution_date = context["execution_date"]
        year  = execution_date.year
        month = execution_date.month
        print(f"Loading raw data for {year}-{month:02d}")

        result = subprocess.run(
            [sys.executable, "/opt/airflow/scripts/load_raw.py",
             "--year", str(year), "--month", str(month)],
            capture_output=True, text=True
        )
        print(result.stdout)
        if result.returncode != 0:
            raise RuntimeError(f"load_raw.py failed:\n{result.stderr}")

    ingest_raw = PythonOperator(
        task_id="ingest_raw_data",
        python_callable=load_raw_data,
        provide_context=True,
    )

    # ── Task 2: dbt run ───────────────────────────────────────────────────────
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt_project && dbt run --profiles-dir /opt/airflow/dbt_project",
    )

    # ── Task 3: dbt test ──────────────────────────────────────────────────────
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt_project && dbt test --profiles-dir /opt/airflow/dbt_project",
    )

    # ── Task 4: dbt source freshness check ───────────────────────────────────
    dbt_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command="cd /opt/airflow/dbt_project && dbt source freshness --profiles-dir /opt/airflow/dbt_project",
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    ingest_raw >> dbt_run >> dbt_test >> dbt_freshness
