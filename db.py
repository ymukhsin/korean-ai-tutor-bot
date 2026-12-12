import logging
import os
import time

import psycopg

logger = logging.getLogger(__name__)


def _get_conn():
    return psycopg.connect(os.environ["DATABASE_URL"], autocommit=True, connect_timeout=10)


def _run_with_retry(fn, retries: int = 5):
    for attempt in range(1, retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == retries:
                raise
            delay = min(1.5 * attempt, 5.0)
            logger.warning(
                "Database operation failed (attempt %d/%d): %s. Retrying in %.1fs...",
                attempt,
                retries,
                exc,
                delay,
            )
            time.sleep(delay)


def init_db() -> None:
    def _op() -> None:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS subscribers (
                    chat_id BIGINT PRIMARY KEY,
                    first_name TEXT,
                    subscribed BOOLEAN NOT NULL DEFAULT TRUE,
                    joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )

    _run_with_retry(_op)


def upsert_subscriber(chat_id: int, first_name: str | None) -> None:
    def _op() -> None:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO subscribers (chat_id, first_name, subscribed)
                VALUES (%s, %s, TRUE)
                ON CONFLICT (chat_id)
                DO UPDATE SET first_name = EXCLUDED.first_name, subscribed = TRUE;
                """,
                (chat_id, first_name or ""),
            )

    _run_with_retry(_op)


def set_subscription(chat_id: int, subscribed: bool) -> None:
    def _op() -> None:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE subscribers SET subscribed = %s WHERE chat_id = %s;",
                (subscribed, chat_id),
            )

    _run_with_retry(_op)


def get_active_subscribers() -> list[int]:
    def _op() -> list[int]:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT chat_id FROM subscribers WHERE subscribed = TRUE;")
            return [row[0] for row in cur.fetchall()]

    return _run_with_retry(_op)
