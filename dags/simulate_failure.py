from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pyodbc


def db_connection_failed():

    conn = pyodbc.connect(
        "DRIVER={ODBC Driver 18 for SQL Server};"
        "SERVER=server_salah;"
        "DATABASE=AirflowDemo;"
        "UID=user;"
        "PWD=password;"
    )


with DAG(
    dag_id="simulate_db_failure",
    start_date=datetime(2026,1,1),
    schedule=None,
    catchup=False,
) as dag:

    PythonOperator(
        task_id="db_failure",
        python_callable=db_connection_failed
    )