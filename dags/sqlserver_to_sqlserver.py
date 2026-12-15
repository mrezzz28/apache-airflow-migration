from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime

import pandas as pd
import pyodbc
from sqlalchemy import create_engine


SOURCE_CONN = (
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=host.docker.internal,1433;"
    "DATABASE=AirflowDemo;"
    "UID=airflow_user;"
    "PWD=Password123!;"
    "TrustServerCertificate=yes;"
)

TARGET_ENGINE = create_engine(
    "mssql+pyodbc://airflow_user:Password123!"
    "@host.docker.internal:1433/AirflowTarget"
    "?driver=ODBC+Driver+18+for+SQL+Server"
    "&TrustServerCertificate=yes"
)


def migrate_table(source_table, target_table):

    conn = pyodbc.connect(SOURCE_CONN)

    df = pd.read_sql(
        f"SELECT * FROM {source_table}",
        conn
    )

    df.to_sql(
        target_table,
        TARGET_ENGINE,
        if_exists="replace",
        index=False
    )

    print(
        f"{source_table} -> {target_table} sukses"
    )


def customer():
    migrate_table(
        "Customer",
        "Customer_Target"
    )


def product():
    migrate_table(
        "Product",
        "Product_Target"
    )


def sales():
    migrate_table(
        "Sales",
        "Sales_Target"
    )


def summary():
    migrate_table(
        "SalesSummary",
        "SalesSummary_Target"
    )


with DAG(
    dag_id="sqlserver_to_sqlserver_multi",
    start_date=datetime(2026,1,1),
    schedule=None,
    catchup=False
) as dag:

    customer_task = PythonOperator(
        task_id="customer",
        python_callable=customer
    )

    product_task = PythonOperator(
        task_id="product",
        python_callable=product
    )

    sales_task = PythonOperator(
        task_id="sales",
        python_callable=sales
    )

    summary_task = PythonOperator(
        task_id="summary",
        python_callable=summary
    )

    [
        customer_task,
        product_task,
        sales_task,
        summary_task
    ]