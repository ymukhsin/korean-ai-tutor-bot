import os
import psycopg


def _get_conn():
    db_url = os.environ["DATABASE_URL"]
    return psycopg.connect(db_url, autocommit=True)


def init_db() -> None:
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


def upsert_subscriber(chat_id: int, first_name: str | None) -> None:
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


def set_subscription(chat_id: int, subscribed: bool) -> None:
    with _get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE subscribers SET subscribed = %s WHERE chat_id = %s;",
            (subscribed, chat_id),
        )


def get_active_subscribers() -> list[int]:
    with _get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT chat_id FROM subscribers WHERE subscribed = TRUE;")
        return [row[0] for row in cur.fetchall()]