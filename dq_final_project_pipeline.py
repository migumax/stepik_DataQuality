import os
import sys

# Гарантируем что monitoring_script виден при любой конфигурации Airflow
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

import requests
import pandas as pd

from monitoring_script_final_project import run_all_checks


def run_data_quality_pipeline():
    # 1. Получаем данные из другого endpoint DummyJSON API
    url = "https://dummyjson.com/products?limit=30"
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    data = response.json()["products"]

    # 2. Преобразуем JSON в табличный формат
    df = pd.DataFrame([
        {
            "product_id": product["id"],
            "title": product["title"],
            "category": product["category"],
            "price": float(product["price"]),
            "discount_percentage": float(product["discountPercentage"]),
            "rating": float(product["rating"]),
            "stock": int(product["stock"]),
        }
        for product in data
    ])

    # 3. Сохраняем во временный parquet
    parquet_path = "/tmp/products.parquet"
    df.to_parquet(parquet_path, index=False)

    # 4. Запускаем проверки
    result = run_all_checks(parquet_path)
    print(result)

    # 5. Если есть проблема — останавливаем pipeline
    if result["status"] == "error":
        raise ValueError(
            f"Pipeline stopped due to Data Quality issue: {result['problems']}"
        )


with DAG(
    dag_id="data_quality_final_project_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["data-quality", "final-project"]
) as dag:

    dq_task = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_pipeline
    )
