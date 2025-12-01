from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd

def process_csv():
    file_path = '/opt/airflow/data/sample_data.csv'
    df = pd.read_csv(file_path)
    print(df)
    print("\nFiltered result (age > 25):")
    print(df[df['age'] > 25])

default_args = {
    'owner': 'shamm',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='file_processing_dag',
    default_args=default_args,
    schedule=None,
    start_date=datetime(2025, 12, 1),
    catchup=False,
) as dag:

    task1 = PythonOperator(
        task_id='process_csv_task',
        python_callable=process_csv
    )
