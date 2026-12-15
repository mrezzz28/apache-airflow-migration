from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime, timedelta


def retry_demo(**context):

    ti = context["ti"]

    try_number = ti.try_number

    print(f"Percobaan ke-{try_number}")

    if try_number < 3:
        raise Exception(
            f"Simulasi gagal pada percobaan ke-{try_number}"
        )

    print("Berhasil setelah retry")


with DAG(
    dag_id="retry_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["testing", "retry"],
) as dag:

    retry_task = PythonOperator(
        task_id="retry_task",
        python_callable=retry_demo,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )
