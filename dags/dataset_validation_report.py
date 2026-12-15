from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

from datetime import datetime

customer_dataset = Dataset("customer_dataset")
product_dataset = Dataset("product_dataset")
sales_dataset = Dataset("sales_dataset")
sales_summary_dataset = Dataset("sales_summary_dataset")


def generate_report():

    print("Dataset diterima")
    print("Customer berhasil dimigrasikan")
    print("Product berhasil dimigrasikan")
    print("Sales berhasil dimigrasikan")
    print("SalesSummary berhasil dimigrasikan")


with DAG(
    dag_id="dataset_validation_report",
    start_date=datetime(2026, 1, 1),
    schedule=[
        customer_dataset,
        product_dataset,
        sales_dataset,
        sales_summary_dataset
    ],
    catchup=False,
    tags=["dataset"]
) as dag:

    report_task = PythonOperator(
        task_id="generate_report",
        python_callable=generate_report
    )