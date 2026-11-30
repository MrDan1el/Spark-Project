import logging
import os
import html
import requests


logger = logging.getLogger(__name__)

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")


def _send_telegram(text: str) -> None:
    """Отправляет сообщение в Telegram."""

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning("TELEGRAM_BOT_TOKEN или TELEGRAM_CHAT_ID не заданы, пропуск алерта")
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
    except requests.RequestException as e:
        # В тексте исключения есть URL с токеном, поэтому логируем только тип ошибки
        logger.error("Сетевая ошибка при отправке алерта: %s", type(e).__name__)
        return

    if resp.status_code != 200:
        logger.error("Telegram отклонил алерт, HTTP %s: %s", resp.status_code, resp.text[:200])
        return

    logger.info("Алерт отправлен")


def on_failure_alert(context: dict) -> None:
    """Формирует сообщение об ошибке и передает его в функцию для отправки в Telegram."""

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

    logger.info("Отправка алерта по задаче %s.%s", ti.dag_id, ti.task_id)
    _send_telegram(text)


def on_retry_alert(context: dict) -> None:
    """Формирует сообщение о ретрае и передает его в функцию для отправки в Telegram."""
    
    ti = context["task_instance"]
    if ti.try_number >= 2: 
        text = f"⚠️ Retry #{ti.try_number}: {ti.dag_id}.{ti.task_id}"
        _send_telegram(text)