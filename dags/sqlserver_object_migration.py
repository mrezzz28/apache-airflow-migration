from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def migrate_functions():
    print("Migrating functions")

def migrate_procedures():
    print("Migrating procedures")

with DAG(
    dag_id="sqlserver_object_migration",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    function_task = PythonOperator(
        task_id="migrate_functions",
        python_callable=migrate_functions
    )

    procedure_task = PythonOperator(
        task_id="migrate_procedures",
        python_callable=migrate_procedures
    )

    function_task >> procedure_task