import logging

import requests

import src.utils.config as cfg


logger = logging.getLogger(__name__)
TABLE = f"{cfg.CLICKHOUSE_OUTPUT_DB}.customer_detailed"


def run_query(sql: str) -> str:
    """Выполняет SQL запрос в ClickHouse через HTTP, возвращает текстовый ответ."""

    r = requests.post(
        f"http://{cfg.CLICKHOUSE_HOST}:{cfg.CLICKHOUSE_PORT}/",
        params={"user": cfg.CLICKHOUSE_USER, "password": cfg.CLICKHOUSE_PASSWORD},
        data=sql,
        timeout=60
    )

    if r.status_code != 200:
        logger.error("ClickHouse вернул статус %s : %s", r.status_code, r.text[:500])
        r.raise_for_status()

    logger.debug("Выполнен SQL запрос: %s", sql)
    return r.text.strip()


# ---------- Проверки ----------

def check_row_count(date_str: str) -> None:
    """Проверяет наличие строк за date_str."""

    n = int(run_query(f"SELECT count() FROM {TABLE} WHERE dt = '{date_str}'"))
    if n == 0:
        raise ValueError(f"витрина за dt={date_str} пуста")


def check_not_null(date_str: str, column: str) -> None:
    """Проверяет отсутствие NULL значений в column за date_str."""

    n = int(run_query(f"SELECT count() FROM {TABLE} WHERE dt = '{date_str}' AND {column} IS NULL"))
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

    n = int(run_query(f"SELECT count() FROM {TABLE} WHERE {where}"))
    if n > 0:
        raise ValueError(f"{n} значений в {column} вне диапазона [{min_val}, {max_val}] за dt={date_str}")


def check_condition(date_str: str, condition_sql: str) -> None:
    """Проверяет на нарушение условия condition_sql."""

    n = int(run_query(f"SELECT count() FROM {TABLE} WHERE dt = '{date_str}' AND NOT ({condition_sql})"))
    if n > 0:
        raise ValueError(f"условие [{condition_sql}] не выполнено для {n} строк за dt={date_str}")


# def check_no_join_duplication(date_str: str) -> None:
#     """Проверка что LEFT JOIN не размножил строки visits: каждая (visit_id, event_id) — уникальна."""
#     dups = run_query(f"""
#         SELECT count() FROM (
#             SELECT visit_id, event_id, count() AS c
#             FROM {TABLE}
#             WHERE dt = '{date_str}'
#             GROUP BY visit_id, event_id
#             HAVING c > 1
#         )
#     """)
#     n = int(dups)
#     if n > 0:
#         raise ValueError(f"{n} дубликатов (visit_id, event_id) за dt={date_str}")


def run_data_quality(date_str: str) -> None:
    """Выполняет проверки для витрины customer_detailed за date_str, собирает провалы и падает если они есть."""

    checks = {
        "row_count": lambda: check_row_count(date_str),

        "not_null_visit_id": lambda: check_not_null(date_str, "visit_id"),
        "not_null_dt": lambda: check_not_null(date_str, "dt"),
        "not_null_source": lambda: check_not_null(date_str, "source"),
        "not_null_event_type": lambda: check_not_null(date_str, "event_type"),

        "value_range_duration": lambda: check_value_range(date_str, "duration", min_val=0, max_val=100),
        "value_range_costs": lambda: check_value_range(date_str, "costs", min_val=0),
        "value_range_clicks": lambda: check_value_range(date_str, "clicks", min_val=0),
        "value_range_views": lambda: check_value_range(date_str, "views", min_val=0),

        "condition_deal_date": lambda: check_condition(date_str, condition_sql="deal_date IS NULL OR deal_date >= dt"),
        "condition_source": lambda: check_condition(date_str, condition_sql="source IN ('ad', 'direct')")
    }

    logger.info("Запуск Data Quality за dt=%s, проверок=%s", date_str, len(checks))
    
    failed = []
    for name, check in checks.items():
        try:
            check()
            logger.info("🟩PASS %s", name)
        except ValueError as e:
            failed.append(name)
            logger.error("🟥FAIL %s: %s", name, e)

    total_failed = len(failed)
    total_passed = len(checks) - total_failed      
    logger.info("Data Quality за dt=%s: пройдено %s, провалено %s", date_str, total_passed, total_failed)

    if failed:
        raise ValueError(f"Провалены проверки: {failed}")