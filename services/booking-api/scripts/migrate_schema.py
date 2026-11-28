"""Bring an existing Booking database up to db/mysql/02_bookings.sql without losing data.

02_bookings.sql uses CREATE TABLE IF NOT EXISTS, so it creates new tables (host_blocks) but cannot change a
table that already exists. This script makes the in-place changes for databases created before host blocks:

  availability_blocks: + source ENUM('reservation','host_block'), + block_id (FK host_blocks),
                       reservation_id becomes NULL-able, + CHECK that exactly one owner is set.

Idempotent: every step checks information_schema first, so running it twice is a no-op.
Run after 02_bookings.sql (`make booking-db` does both).
"""
from __future__ import annotations

import _bootstrap  # noqa: F401  (adds the service folders to sys.path)

from booking_core.config import Settings
from booking_core.db import Database


def _column(cur, table: str, column: str) -> dict | None:
    cur.execute("SELECT IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() "
                "AND TABLE_NAME = %s AND COLUMN_NAME = %s", (table, column))
    return cur.fetchone()


def _constraint(cur, table: str, name: str) -> bool:
    cur.execute("SELECT 1 FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = DATABASE() "
                "AND TABLE_NAME = %s AND CONSTRAINT_NAME = %s", (table, name))
    return cur.fetchone() is not None


def _index(cur, table: str, name: str) -> bool:
    cur.execute("SELECT 1 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() "
                "AND TABLE_NAME = %s AND INDEX_NAME = %s LIMIT 1", (table, name))
    return cur.fetchone() is not None


STEPS = [
    ("add availability_blocks.source",
     lambda c: _column(c, "availability_blocks", "source") is None,
     "ALTER TABLE availability_blocks ADD COLUMN source ENUM('reservation','host_block') NOT NULL "
     "DEFAULT 'reservation' AFTER night_date"),
    ("make availability_blocks.reservation_id NULL-able",
     lambda c: (_column(c, "availability_blocks", "reservation_id") or {}).get("IS_NULLABLE") == "NO",
     "ALTER TABLE availability_blocks MODIFY reservation_id VARCHAR(40) NULL"),
    ("add availability_blocks.block_id",
     lambda c: _column(c, "availability_blocks", "block_id") is None,
     "ALTER TABLE availability_blocks ADD COLUMN block_id VARCHAR(40) NULL AFTER reservation_id"),
    ("index availability_blocks.block_id",
     lambda c: not _index(c, "availability_blocks", "idx_blocks_host_block"),
     "ALTER TABLE availability_blocks ADD KEY idx_blocks_host_block (block_id)"),
    ("foreign key availability_blocks.block_id → host_blocks",
     lambda c: not _constraint(c, "availability_blocks", "fk_blocks_host_block"),
     "ALTER TABLE availability_blocks ADD CONSTRAINT fk_blocks_host_block FOREIGN KEY (block_id) "
     "REFERENCES host_blocks (block_id)"),
    ("check exactly one owner per held night",
     lambda c: not _constraint(c, "availability_blocks", "chk_blocks_owner"),
     "ALTER TABLE availability_blocks ADD CONSTRAINT chk_blocks_owner CHECK ("
     "(source = 'reservation' AND reservation_id IS NOT NULL AND block_id IS NULL) OR "
     "(source = 'host_block' AND block_id IS NOT NULL AND reservation_id IS NULL))"),
]


def main() -> None:
    settings = Settings.from_env()
    db = Database(settings, pool_size=1)
    applied = 0
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
                    "AND TABLE_NAME = 'host_blocks'")
        if cur.fetchone() is None:
            raise SystemExit("host_blocks is missing: apply db/mysql/02_bookings.sql first (make booking-db)")
        for name, needed, sql in STEPS:
            if needed(cur):
                cur.execute(sql)
                applied += 1
                print(f"migrated: {name}")
    print(f"schema up to date in database '{settings.mysql_database}' ({applied} change(s) applied)")


if __name__ == "__main__":
    main()
