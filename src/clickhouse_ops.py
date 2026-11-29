import logging

import requests

import src.utils.config as cfg


logger = logging.getLogger(__name__)


def replace_partition_from_staging(date_str: str) -> None:
    """Атомарно заменяет партицию в prod данными из staging за date_str."""
    
    partition_key = date_str.replace("-", "")
    staging_table = f"{cfg.CLICKHOUSE_OUTPUT_DB}.customer_detailed_staging"
    prod_table = f"{cfg.CLICKHOUSE_OUTPUT_DB}.customer_detailed"
    query = f"ALTER TABLE {prod_table} REPLACE PARTITION '{partition_key}' FROM {staging_table}"

    logger.info("Загрузка данных за dt=%s в prod", query)
    r = requests.post(
        f"http://{cfg.CLICKHOUSE_HOST}:{cfg.CLICKHOUSE_PORT}/",
        params={"user": cfg.CLICKHOUSE_USER, "password": cfg.CLICKHOUSE_PASSWORD, "query": query},
        timeout=300,
    )
    r.raise_for_status()