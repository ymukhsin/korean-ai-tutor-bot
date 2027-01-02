from contextlib import contextmanager
import logging
import os
import threading
import time

import psycopg

try:
    from psycopg_pool import ConnectionPool
except ImportError:  # pragma: no cover - fallback when pool extra is absent
    ConnectionPool = None

logger = logging.getLogger(__name__)

VALID_PODCAST_LEVELS = ("beginner", "intermediate")
DEFAULT_PODCAST_LEVEL = "intermediate"

_POOL = None
_POOL_LOCK = threading.Lock()


def _get_pool():
    global _POOL
    if ConnectionPool is None:
        return None
    if _POOL is not None:
        return _POOL
    with _POOL_LOCK:
        if _POOL is None:
            _POOL = ConnectionPool(
                conninfo=os.environ["DATABASE_URL"],
                min_size=1,
                max_size=5,
                timeout=5.0,
                kwargs={"autocommit": True, "connect_timeout": 5},
                open=True,
            )
    return _POOL


@contextmanager
def _get_conn():
    pool = _get_pool()
    if pool is not None:
        with pool.connection(timeout=5.0) as conn:
            yield conn
        return
    with psycopg.connect(
        os.environ["DATABASE_URL"], autocommit=True, connect_timeout=5
    ) as conn:
        yield conn


def _run_with_retry(fn, retries: int = 3):
    for attempt in range(1, retries + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == retries:
                raise
            delay = min(0.8 * attempt, 2.0)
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
            cur.execute(
                "ALTER TABLE subscribers ADD COLUMN IF NOT EXISTS podcast_level TEXT NOT NULL DEFAULT 'intermediate';"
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
                """
                INSERT INTO subscribers (chat_id, first_name, subscribed)
                VALUES (%s, '', %s)
                ON CONFLICT (chat_id)
                DO UPDATE SET subscribed = EXCLUDED.subscribed;
                """,
                (chat_id, subscribed),
            )

    _run_with_retry(_op)


def get_subscriber_settings(chat_id: int) -> dict:
    def _op() -> dict:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT subscribed, podcast_level FROM subscribers WHERE chat_id = %s;",
                (chat_id,),
            )
            row = cur.fetchone()
        if not row:
            return {"subscribed": True, "podcast_level": DEFAULT_PODCAST_LEVEL}
        subscribed, podcast_level = row[0], row[1]
        if podcast_level not in VALID_PODCAST_LEVELS:
            podcast_level = DEFAULT_PODCAST_LEVEL
        return {"subscribed": bool(subscribed), "podcast_level": podcast_level}

    return _run_with_retry(_op)


def set_podcast_level(chat_id: int, level: str) -> None:
    if level not in VALID_PODCAST_LEVELS:
        raise ValueError(f"Invalid podcast level: {level!r}")

    def _op() -> None:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO subscribers (chat_id, first_name, subscribed, podcast_level)
                VALUES (%s, '', TRUE, %s)
                ON CONFLICT (chat_id)
                DO UPDATE SET podcast_level = EXCLUDED.podcast_level;
                """,
                (chat_id, level),
            )

    _run_with_retry(_op)


def get_active_subscribers() -> list[int]:
    def _op() -> list[int]:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT chat_id FROM subscribers WHERE subscribed = TRUE;")
            return [row[0] for row in cur.fetchall()]

    return _run_with_retry(_op)


def get_active_subscribers_with_level() -> list[tuple[int, str]]:
    def _op() -> list[tuple[int, str]]:
        with _get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT chat_id, podcast_level FROM subscribers WHERE subscribed = TRUE;"
            )
            rows = cur.fetchall()
        result: list[tuple[int, str]] = []
        for chat_id, podcast_level in rows:
            if podcast_level not in VALID_PODCAST_LEVELS:
                podcast_level = DEFAULT_PODCAST_LEVEL
            result.append((chat_id, podcast_level))
        return result

    return _run_with_retry(_op)
