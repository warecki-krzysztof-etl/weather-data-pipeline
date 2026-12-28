from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from airflow import DAG
import sys
from pathlib import Path

AIRFLOW_HOME = Path("/opt/airflow")
if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from scripts.batch_silver_layer import flatten_bronze_records
from scripts.load_bronze_layer import bronze_layer_records
from scripts.postgres_load_data import load_data_to_postgres
from scripts.quality_gate import struct_validation


default_args = {
    'owner': 'chrisdata',
    'depends_on_past': False,
    ##'email_on_failure': 'xyz@xyz.com', - use it if you want to get error notification on your E-mail address
    ##'email_on_retry': False, - same as the following
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id = 'medalion_architecture',
    default_args=default_args,
    start_date = datetime(2026,12,25),
    schedule = "0 * * * *",
    catchup = False,
    max_active_runs = 1,
) as dag:
    task1 = PythonOperator(
        task_id="load_raw_data",
        python_callable=bronze_layer_records,
        op_kwargs={
            "input_path": Path("/opt/airflow/data/reference/cities.csv"),
            "output_path": Path("/opt/airflow/data/bronze_layer.parquet"),
        },
    )
    task2 = PythonOperator(
        task_id="batch_silver_layer",
        python_callable = flatten_bronze_records,
        op_kwargs={
            "input_path": Path("/opt/airflow/data/bronze_layer.parquet"),
            "output_path": Path("/opt/airflow/data/silver_layer.parquet"),
        },
    )
    task3 = PythonOperator(
        task_id = "postgres_load_data",
        python_callable = load_data_to_postgres,
        op_kwargs = {
            "input_path": Path("/opt/airflow/data/silver_layer.parquet")
        }
    )

    quality_gate = PythonOperator(
        task_id = "quality_gate",
        python_callable = struct_validation,
        op_kwargs = {
            "input_path": Path("/opt/airflow/data/silver_layer.parquet")
        }
    )

    task1 >> task2 >> quality_gate >> task3