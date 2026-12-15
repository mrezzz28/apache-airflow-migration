from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime

import pandas as pd
import pyodbc
from sqlalchemy import create_engine


def migrate_customer():

    sql_conn = pyodbc.connect(
    "DRIVER={ODBC Driver 18 for SQL Server};"
    "SERVER=host.docker.internal,1433;"
    "DATABASE=AirflowDemo;"
    "UID=airflow_user;"
    "PWD=Password123!;"
    "TrustServerCertificate=yes;"
    "Connection Timeout=30;"
)

    query = """
    SELECT *
    FROM Customer
    """

    df = pd.read_sql(
        query,
        sql_conn
    )

    print(
        f"Source Records: {len(df)}"
    )

    pg_engine = create_engine(
        "postgresql://airflow:airflow@postgres:5432/airflow"
    )

    df.to_sql(
        "customer_target",
        pg_engine,
        if_exists="replace",
        index=False
    )

    df.to_excel(
        "/opt/airflow/output/customer_export.xlsx",
        index=False
    )

    print(
        "Data berhasil dimigrasikan"
    )


with DAG(
    dag_id="sqlserver_to_postgres_excel",
    start_date=datetime(2026,1,1),
    schedule=None,
    catchup=False,
    tags=["sqlserver","postgres","excel"],
) as dag:

    migrate_task = PythonOperator(
        task_id="migrate_customer",
        python_callable=migrate_customer
    )