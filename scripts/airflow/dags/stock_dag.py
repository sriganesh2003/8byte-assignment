from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Add scripts directory to path so we can import the fetch script
sys.path.append('/opt/airflow/scripts')

from fetch_stock_yfinance import fetch_and_store

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'stock_data_pipeline',
    default_args=default_args,
    description='A simple DAG to fetch stock data',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
) as dag:

    fetch_stock_task = PythonOperator(
        task_id='fetch_stock_data',
        python_callable=fetch_and_store,
        op_kwargs={'symbol': 'AAPL'},
    )

    fetch_stock_task
