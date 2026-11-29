"""Data access for `host_blocks` — a host's manual block of nights (its nights live in availability_blocks)."""
from __future__ import annotations

from datetime import datetime
from typing import Any

_COLS = ("block_id, property_id, host_id, start_date, end_date, status, reason, trace_id, publish_pending, "
         "version, created_datetime, updated_datetime")


def insert(conn, b: dict[str, Any]) -> None:
    with conn.cursor() as cur:
        cur.execute("INSERT INTO host_blocks (" + _COLS + ") VALUES (%(block_id)s, %(property_id)s, %(host_id)s, "
                    "%(start_date)s, %(end_date)s, %(status)s, %(reason)s, %(trace_id)s, %(publish_pending)s, "
                    "%(version)s, %(created_datetime)s, %(updated_datetime)s)", b)


def get(conn, block_id: str, *, for_update: bool = False) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_COLS} FROM host_blocks WHERE block_id = %s" + (" FOR UPDATE" if for_update else ""),
                    (block_id,))
        return cur.fetchone()


def release(conn, block_id: str, *, expected_version: int, now: datetime, trace_id: str) -> int:
    """Guarded UPDATE: 0 rows affected means the block changed concurrently (or was already released).
    trace_id becomes the release request's trace, so an outbox retry of the released event keeps that trace."""
    with conn.cursor() as cur:
        return cur.execute("UPDATE host_blocks SET status = 'released', version = version + 1, publish_pending = TRUE, "
                           "trace_id = %s, updated_datetime = %s "
                           "WHERE block_id = %s AND status = 'active' AND version = %s",
                           (trace_id, now, block_id, expected_version))


def list_for_property(conn, property_id: str, *, include_released: bool) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_COLS} FROM host_blocks WHERE property_id = %s"
                    + ("" if include_released else " AND status = 'active'")
                    + " ORDER BY start_date, created_datetime", (property_id,))
        return list(cur.fetchall())


def clear_publish_pending(conn, block_id: str, version: int) -> int:
    with conn.cursor() as cur:
        return cur.execute("UPDATE host_blocks SET publish_pending = FALSE "
                           "WHERE block_id = %s AND version = %s AND publish_pending = TRUE", (block_id, version))


def list_publish_pending(conn, older_than: datetime, limit: int = 100) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {_COLS} FROM host_blocks WHERE publish_pending = TRUE AND updated_datetime < %s "
                    "ORDER BY updated_datetime LIMIT %s", (older_than, limit))
        return list(cur.fetchall())
