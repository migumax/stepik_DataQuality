# Решение финального проекта курса Data Quality & Data Observability

## Что делает это решение

Решение собирает полноценный Data Quality pipeline для данных из DummyJSON API:

- получает данные из `https://dummyjson.com/products?limit=30`
- преобразует JSON в табличный формат
- сохраняет данные во временный parquet
- запускает проверки качества данных
- может быть встроено в Airflow DAG
- останавливает pipeline при ошибках

## Проверки

Реализованы следующие проверки:

1. **NULL check**
   - обязательные поля `product_id`, `title`, `category`, `price` не должны быть NULL

2. **Duplicate check**
   - `product_id` должен быть уникальным

3. **Range check**
   - `price >= 0`
   - `stock >= 0`
   - `rating` должен быть в диапазоне `0..5`

4. **Schema check**
   - схема parquet-файла должна соответствовать ожидаемой

5. **Volume check**
   - количество строк должно быть не меньше 25

## Файлы

- `monitoring_script_final_project.py` — логика всех проверок, функция `run_all_checks(file_path)`
- `dq_final_project_pipeline.py` — Airflow DAG для запуска pipeline

## Как использовать

### Локальное тестирование (без Airflow)

Шаг 1 — создайте parquet-файл с данными из API:

```python
import requests
import pandas as pd

url = "https://dummyjson.com/products?limit=30"
data = requests.get(url).json()["products"]

df = pd.DataFrame([
    {
        "product_id": p["id"],
        "title": p["title"],
        "category": p["category"],
        "price": float(p["price"]),
        "discount_percentage": float(p["discountPercentage"]),
        "rating": float(p["rating"]),
        "stock": int(p["stock"]),
    }
    for p in data
])

df.to_parquet("/tmp/products.parquet", index=False)
```

Шаг 2 — запустите проверки:

```bash
python monitoring_script_final_project.py /tmp/products.parquet
```

### В Airflow

Положите оба файла в папку `dags/` и убедитесь, что в контейнере Airflow установлены зависимости:

- duckdb
- pandas
- requests
- pyarrow

После этого Airflow сможет импортировать DAG и запускать pipeline.

## Ожидаемое поведение

Если все проверки проходят:

```
{'status': 'ok', 'problems': []}
```

Если хотя бы одна проверка падает:

```
{'status': 'error', 'problems': [...]}
```

В Airflow: при статусе `error` выбрасывается `ValueError` и задача получает статус FAILED.
