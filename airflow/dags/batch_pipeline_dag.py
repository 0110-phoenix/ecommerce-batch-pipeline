"""
Quarterly batch pipeline DAG for e-commerce data processing.
Scheduled to run at the start of each quarter.

In production, each task would trigger the respective Docker container
or submit a Spark job via the Spark REST API. For this local setup,
the tasks log what they would do and can be extended with actual operators.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="quarterly_batch_pipeline",
    default_args=default_args,
    description="E-commerce data ETL: ingest, process, load",
    schedule_interval="0 0 1 */3 *",  # first day of every quarter
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["batch", "ecommerce", "etl"],
)


def log_step(step_name, **kwargs):
    print(f"[{step_name}] started at {datetime.now()}")
    print(f"[{step_name}] execution_date: {kwargs.get('ds', 'N/A')}")


ingest = PythonOperator(
    task_id="ingest_raw_data",
    python_callable=log_step,
    op_kwargs={"step_name": "INGEST"},
    dag=dag,
)

validate = BashOperator(
    task_id="validate_data_quality",
    bash_command='echo "validating data quality in MinIO raw bucket"',
    dag=dag,
)

process = BashOperator(
    task_id="run_spark_batch_job",
    bash_command='echo "triggering spark-submit for batch ETL"',
    dag=dag,
)

check_results = PythonOperator(
    task_id="verify_output_tables",
    python_callable=log_step,
    op_kwargs={"step_name": "VERIFY"},
    dag=dag,
)

ingest >> validate >> process >> check_results
