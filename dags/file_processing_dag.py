# file_processing_dag.py
from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import pandas as pd
import os

# Function to process CSV
def process_file():
    input_path = "/opt/airflow/dags/sample_data.csv"  # CSV inside DAGs folder
    output_path = "/opt/airflow/dags/processed_orders.csv"

    # Read CSV
    df = pd.read_csv(input_path, engine="python")
    print("Original Data:")
    print(df.head())

    # Add a new column 'TotalAmount'
    df["TotalAmount"] = df["Quantity"] * df["Price"]

    # Remove rows with any missing values
    df = df.dropna()

    # Save processed file
    df.to_csv(output_path, index=False)
    print(f"Processed file saved at {output_path}")

# Define DAG
with DAG(
    dag_id="file_processing_dag",
    start_date=datetime(2025, 1, 1),
    schedule="0 * * * *",  # run daily at midnight
    catchup=False,
) as dag:

    # Task 1: Just to simulate file download (or ensure CSV exists)
    prepare_file = BashOperator(
        task_id="prepare_csv",
        bash_command="echo 'Ensure CSV is present...' && sleep 3"
    )

    # Task 2: Process CSV with Python
    process_csv_task = PythonOperator(
        task_id="process_csv_file",
        python_callable=process_file
    )

    # Task 3: Simulate upload or completion message
    complete_task = BashOperator(
        task_id="complete_processing",
        bash_command="echo 'File processing completed successfully!'"
    )

    # Define task order
    prepare_file >> process_csv_task >> complete_task
