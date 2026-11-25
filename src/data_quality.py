import logging
import requests

import src.utils.config as cfg


logger = logging.getLogger(__name__)


def run_query(sql: str) -> str:
    """Выполняет SQL запрос в ClickHouse через HTTP, возвращает текстовый ответ."""

    r = requests.post(
        f"http://{cfg.CLICKHOUSE_HOST}:{cfg.CLICKHOUSE_PORT}/",
        params={"user": cfg.CLICKHOUSE_USER, "password": cfg.CLICKHOUSE_PASSWORD},
        data=sql,
    )
    r.raise_for_status()
    return r.text.strip()


# ---------- Проверки ----------

def check_row_count(date_str: str) -> None:
    """Проверяет наличие строк за date_str."""

    n = int(run_query(f"SELECT count() FROM default.customer_detailed WHERE dt = '{date_str}'"))
    logger.info(f"check_row_count({date_str}): {n}")

    if n == 0:
        raise ValueError(f"Витрина за dt={date_str} пуста")


def check_not_null(date_str: str, column: str) -> None:
    """Проверяет отсутствие NULL значений в column за date_str."""

    n = int(run_query(f"SELECT count() FROM default.customer_detailed WHERE dt = '{date_str}' AND {column} IS NULL"))
    logger.info(f"check_not_null({date_str}, {column}): {n} nulls")

    if n > 0:
        raise ValueError(f"{n} NULL значений в {column} за dt={date_str}")


def check_value_range(date_str: str, column: str, min_val: float = None, max_val: float = None) -> None:
    """Проверяет значения в column в заданном диапазоне (NULL пропускается) за date_str."""

    conditions = [f"dt = '{date_str}'", f"{column} IS NOT NULL"]
    if min_val is not None:
        conditions.append(f"{column} < {min_val}")
    if max_val is not None:
        conditions.append(f"{column} > {max_val}")
    where = " AND ".join(conditions)

    n = int(run_query(f"SELECT count() FROM default.customer_detailed WHERE {where}"))
    logger.info(f"check_value_range({date_str}, {column}): {n}")

    if n > 0:
        raise ValueError(f"{n} значений в {column} вне диапазона [{min_val}, {max_val}] за dt={date_str}")


def check_condition(date_str: str, condition_sql: str) -> None:
    """Проверяет на нарушение условия condition_sql."""

    n = int(run_query(f"SELECT count() FROM default.customer_detailed WHERE dt = '{date_str}' AND NOT ({condition_sql})"))
    logger.info(f"check_condition({date_str}, {condition_sql}): -> {n}")

    if n > 0:
        raise ValueError(f"Условие [{condition_sql}] не выполнено для {n} строк за dt={date_str}")


def check_no_join_duplication(date_str: str) -> None:
    """LEFT JOIN не размножил строки visits: каждая (visit_id, event_id) — уникальна."""

    dups = run_query(f"""
        SELECT count() FROM (
            SELECT visit_id, event_id, count() AS c
            FROM default.customer_detailed
            WHERE dt = '{date_str}'
            GROUP BY visit_id, event_id
            HAVING c > 1
        )
    """)

    n = int(dups)
    logger.info(f"check_no_join_duplication({date_str}): {n}")

    if n > 0:
        raise ValueError(f"{n} дубликатов (visit_id, event_id) за dt={date_str}")


def run_data_quality(date_str: str) -> None:
    """Выполняет полный набор проверок для витрины customer_detailed за date_str."""

    logger.info(f"Запуск Data quality за dt={date_str}")

    # 1. Наличие данных
    check_row_count(date_str)

    # 2. Ключевые поля не NULL
    for col in ["visit_id", "dt", "source", "event_type"]:
        check_not_null(date_str, col)

    # 3. Диапазоны значений
    check_value_range(date_str, "duration", min_val=0, max_val=100)
    check_value_range(date_str, "costs", min_val=0)
    check_value_range(date_str, "clicks", min_val=0)
    check_value_range(date_str, "views", min_val=0)

    # 4. Бизнес-логика
    check_condition(date_str, condition_sql="deal_date IS NULL OR deal_date >= dt")
    check_condition(date_str, condition_sql="source IN ('ad', 'direct')")

    # 5. Нет размножения от JOIN'ов
    # check_no_join_duplication(date_str)

    logger.info(f"Data quality за dt={date_str} пройден")