from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime


def scheduler_test():

    print(
        "Airflow Scheduler berhasil menjalankan DAG otomatis"
    )


with DAG(
    dag_id="scheduled_etl_test",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["testing", "scheduler"],
) as dag:

    scheduler_task = PythonOperator(
        task_id="scheduler_task",
        python_callable=scheduler_test,
    )