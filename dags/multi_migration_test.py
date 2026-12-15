from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine


POSTGRES_CONN = (
    "postgresql://airflow:airflow@postgres:5432/airflow"
)


def customer_to_postgres():

    df = pd.DataFrame({
        "CustomerID":[1,2,3,4],
        "CustomerName":[
            "Andi",
            "Budi",
            "Citra",
            "Doni"
        ]
    })

    engine = create_engine(POSTGRES_CONN)

    df.to_sql(
        "customer_target",
        engine,
        if_exists="replace",
        index=False
    )

    print(
        "Customer berhasil dimigrasikan"
    )


def product_to_postgres():

    df = pd.DataFrame({
        "ProductID":[101,102,103],
        "ProductName":[
            "Laptop",
            "Mouse",
            "Keyboard"
        ]
    })

    engine = create_engine(POSTGRES_CONN)

    df.to_sql(
        "product_target",
        engine,
        if_exists="replace",
        index=False
    )

    print(
        "Product berhasil dimigrasikan"
    )


def sales_to_excel():

    df = pd.DataFrame({
        "SalesID":[1,2,3],
        "Amount":[
            100000,
            250000,
            300000
        ]
    })

    df["PPN"] = (
        df["Amount"] * 0.11
    )

    df["Total"] = (
        df["Amount"] + df["PPN"]
    )

    df.to_excel(
        "/opt/airflow/output/sales_multi.xlsx",
        index=False
    )

    print(
        "Excel berhasil dibuat"
    )


with DAG(
    dag_id="multi_migration_test",
    start_date=datetime(2026,1,1),
    schedule=None,
    catchup=False,
    tags=["migration","demo"]
) as dag:

    customer_task = PythonOperator(
        task_id="customer_to_postgres",
        python_callable=customer_to_postgres
    )

    product_task = PythonOperator(
        task_id="product_to_postgres",
        python_callable=product_to_postgres
    )

    sales_task = PythonOperator(
        task_id="sales_to_excel",
        python_callable=sales_to_excel
    )

    [
        customer_task,
        product_task,
        sales_task
    ]