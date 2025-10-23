from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

def extract(**_): 
    print("Extracting data...")
    return [1, 2, 3]

def transform(**ctx):
    data = ctx['ti'].xcom_pull(task_ids='extract')
    print("Transforming data...")
    return [x * 2 for x in data]

def load(**ctx):
    rows = ctx['ti'].xcom_pull(task_ids='transform')
    print("Loading data =>", rows)

with DAG(
    dag_id="hello_etl",
    description="Simple ETL test DAG",
    start_date=datetime(2025, 10, 1),
    schedule=None,
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["test"],
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3
