import logging
import os
import requests
import html


logger = logging.getLogger(__name__)

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def _send_telegram(text: str) -> None:
    """Отправка сообщения в Telegram. Никогда не бросает исключение."""

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("Telegram env vars не заданы, пропуск алерта")
        return
    
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True
            },
            timeout=10,
        )
        body = resp.text[:500]
        logger.info(f"Telegram HTTP {resp.status_code} | {body}")

    except Exception as e:
        logger.exception(f"Не удалось отправить Telegram алерт: {e}")


def on_failure_alert(context: dict) -> None:

    ti = context["task_instance"]
    exception = context.get("exception")
    logical_date = context.get("logical_date")
    base_url = os.getenv("AIRFLOW__WEBSERVER__BASE_URL", "http://localhost:8080")

    # Экранируем все, что приходит извне — иначе `<`, `>`, `&` сломают HTML
    dag_id_safe = html.escape(str(ti.dag_id))
    task_id_safe = html.escape(str(ti.task_id))
    exc_safe = html.escape(str(exception)[:500] if exception else "n/a")

    text = (
        f"🔴 <b>Airflow task failed</b>\n"
        f"<b>DAG</b>: <code>{dag_id_safe}</code>\n"
        f"<b>Task</b>: <code>{task_id_safe}</code>\n"
        f"<b>Logical date</b>: {logical_date}\n"
        f"<b>Try</b>: {ti.try_number}\n"
        f"<b>Error</b>: <code>{exc_safe}</code>\n"
        f'<a href="{base_url}/dags/{ti.dag_id}/grid">Open in Airflow</a>'
    )

    logger.error(f"TASK FAILED: {ti.dag_id}.{ti.task_id} | {exception}")
    _send_telegram(text)