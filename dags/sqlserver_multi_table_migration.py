from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime

import pandas as pd
import pyodbc
from sqlalchemy import create_engine


SQL_CONN = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=host.docker.internal,1433;"
    "DATABASE=AirflowDemo;"
    "UID=airflow_user;"
    "PWD=Password123!;"
    "TrustServerCertificate=yes;"
)

POSTGRES_CONN = (
    "postgresql://airflow:airflow@postgres:5432/airflow"
)


def migrate_table(source_table, target_table, excel_file):

    sql_conn = pyodbc.connect(SQL_CONN)

    df = pd.read_sql(
        f"SELECT * FROM {source_table}",
        sql_conn
    )

    print(
        f"{source_table} rows : {len(df)}"
    )

    pg_engine = create_engine(
        POSTGRES_CONN
    )

    df.to_sql(
        target_table,
        pg_engine,
        if_exists="replace",
        index=False
    )

    df.to_excel(
        f"/opt/airflow/output/{excel_file}",
        index=False
    )

    print(
        f"{source_table} migrated successfully"
    )


def migrate_customer():
    migrate_table(
        "Customer",
        "customer_target",
        "customer_export_migration.xlsx"
    )


def migrate_product():
    migrate_table(
        "Product",
        "product_target",
        "product_export_migration.xlsx"
    )


def migrate_sales():
    migrate_table(
        "Sales",
        "sales_target",
        "sales_export_migration.xlsx"
    )


def migrate_sales_summary():
    migrate_table(
        "SalesSummary",
        "sales_summary_target",
        "sales_summary_export_migration.xlsx"
    )


with DAG(
    dag_id="sqlserver_multi_table_migration",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["sqlserver", "postgres", "excel"],
) as dag:

    customer_task = PythonOperator(
        task_id="migrate_customer",
        python_callable=migrate_customer
    )

    product_task = PythonOperator(
        task_id="migrate_product",
        python_callable=migrate_product
    )

    sales_task = PythonOperator(
        task_id="migrate_sales",
        python_callable=migrate_sales
    )

    summary_task = PythonOperator(
        task_id="migrate_sales_summary",
        python_callable=migrate_sales_summary
    )

    [
        customer_task,
        product_task,
        sales_task,
        summary_task
    ]