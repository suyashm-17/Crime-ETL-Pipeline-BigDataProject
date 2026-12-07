
import pendulum
from datetime import timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator


with DAG(
    dag_id="chicago_crime_etl_pipeline",
    description="Daily Chicago Crime ETL using Databricks",
    start_date=pendulum.datetime(2026, 12, 7, tz="Asia/Kolkata"),
    schedule="0 7 * * *",
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10)
    },
    tags=["chicago-crime", "databricks", "etl"]
) as dag:

    trigger_databricks_job = DatabricksRunNowOperator(
        task_id="trigger_chicago_crime_etl",
        databricks_conn_id="databricks_default",
        job_id=1049263169557718
    )
