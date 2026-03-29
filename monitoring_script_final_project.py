import duckdb
import logging


logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s - %(message)s"
)


def send_alert(check_name: str, message: str) -> None:
    """
    Заглушка для алертов.
    В реальном проекте здесь можно отправлять сообщение в Slack / Telegram / Email.
    """
    print(f"ALERT [{check_name}] - {message}")


EXPECTED_SCHEMA = {
    "product_id": "BIGINT",
    "title": "VARCHAR",
    "category": "VARCHAR",
    "price": "DOUBLE",
    "discount_percentage": "DOUBLE",
    "rating": "DOUBLE",
    "stock": "BIGINT",
}


def _single_value(query: str):
    return duckdb.sql(query).fetchone()[0]


def run_null_check(file_path: str):
    query = f"""
        SELECT COUNT(*)
        FROM read_parquet('{file_path}')
        WHERE product_id IS NULL
           OR title IS NULL
           OR category IS NULL
           OR price IS NULL
    """
    null_count = _single_value(query)

    if null_count > 0:
        message = f"Найдены NULL значения в обязательных полях: {null_count}"
        logging.error(f"[NULL] {message}")
        send_alert("NULL", message)
        return {"status": "error", "problems": [message]}

    logging.info("[NULL] Проверка прошла")
    return {"status": "ok", "problems": []}


def run_duplicate_check(file_path: str):
    query = f"""
        SELECT COUNT(*)
        FROM (
            SELECT product_id
            FROM read_parquet('{file_path}')
            GROUP BY product_id
            HAVING COUNT(*) > 1
        )
    """
    duplicate_groups = _single_value(query)

    if duplicate_groups > 0:
        message = f"Найдены дубликаты по product_id: {duplicate_groups}"
        logging.error(f"[Duplicate] {message}")
        send_alert("Duplicate", message)
        return {"status": "error", "problems": [message]}

    logging.info("[Duplicate] Проверка прошла")
    return {"status": "ok", "problems": []}


def run_range_check(file_path: str):
    query = f"""
        SELECT COUNT(*)
        FROM read_parquet('{file_path}')
        WHERE price < 0
           OR stock < 0
           OR rating < 0
           OR rating > 5
    """
    invalid_count = _single_value(query)

    if invalid_count > 0:
        message = (
            "Найдены некорректные значения: "
            f"{invalid_count} строк с price < 0, stock < 0 или rating вне диапазона 0..5"
        )
        logging.error(f"[Range] {message}")
        send_alert("Range", message)
        return {"status": "error", "problems": [message]}

    logging.info("[Range] Проверка прошла")
    return {"status": "ok", "problems": []}


def get_actual_schema(file_path: str):
    describe_df = duckdb.sql(
        f"""
        DESCRIBE
        SELECT *
        FROM read_parquet('{file_path}')
        """
    ).df()

    actual_schema = {}
    for _, row in describe_df.iterrows():
        actual_schema[row["column_name"]] = row["column_type"].upper()

    return actual_schema


def run_schema_check(file_path: str, expected_schema: dict = EXPECTED_SCHEMA):
    actual_schema = get_actual_schema(file_path)
    problems = []

    for column, expected_type in expected_schema.items():
        if column not in actual_schema:
            problems.append(f"Отсутствует колонка: {column}")
            continue

        actual_type = actual_schema[column]
        if actual_type != expected_type:
            problems.append(
                f"Колонка {column}: ожидали {expected_type}, получили {actual_type}"
            )

    for column in actual_schema:
        if column not in expected_schema:
            problems.append(f"Неожиданная колонка: {column}")

    if problems:
        logging.error("[Schema] Обнаружены изменения схемы")
        for problem in problems:
            logging.error(f"[Schema] {problem}")
        send_alert("Schema", "; ".join(problems))
        return {"status": "error", "problems": problems}

    logging.info("[Schema] Проверка прошла")
    return {"status": "ok", "problems": []}


def run_volume_check(file_path: str, expected_min_rows: int = 25):
    query = f"SELECT COUNT(*) FROM read_parquet('{file_path}')"
    row_count = _single_value(query)

    if row_count < expected_min_rows:
        message = f"Резкое падение количества строк: получили {row_count}, ожидали минимум {expected_min_rows}"
        logging.error(f"[Volume] {message}")
        send_alert("Volume", message)
        return {"status": "error", "problems": [message]}

    logging.info("[Volume] Проверка прошла")
    return {"status": "ok", "problems": []}


def run_all_checks(file_path: str):
    """
    Единая точка запуска всех проверок.
    Возвращает словарь со статусом и списком проблем.
    """
    checks = {
        "null": run_null_check(file_path),
        "duplicate": run_duplicate_check(file_path),
        "range": run_range_check(file_path),
        "schema": run_schema_check(file_path),
        "volume": run_volume_check(file_path),
    }

    problems = []
    for result in checks.values():
        problems.extend(result["problems"])

    if problems:
        return {"status": "error", "problems": problems, "checks": checks}

    return {"status": "ok", "problems": [], "checks": checks}


if __name__ == "__main__":
    import sys

    if len(sys.argv) < 2:
        raise SystemExit("Передайте путь к parquet-файлу: python monitoring_script_final_project.py <file_path>")

    parquet_path = sys.argv[1]
    result = run_all_checks(parquet_path)
    print(result)
