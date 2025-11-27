"""
Purge old rows from the operational tables to keep demos snappy.

Borrowed from the aggregation pipeline contributed by Xavier, adapted to our schema.
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from typing import Dict

import pymysql


DB_HOST = os.getenv("DB_HOST", "mariadb")
DB_PORT = int(os.getenv("DB_PORT", "3306"))
DB_NAME = os.getenv("DB_NAME", "cryptovizz")
DB_USER = os.getenv("DB_USER", "cryptouser")
DB_PASSWORD = os.getenv("DB_PASSWORD", "cryptopass")

DEFAULT_TARGETS: Dict[str, str] = {
    "candles": "ts",
    "features": "ts",
    "sentiment_windows": "window_end",
    "articles": "published_at",
}


def parse_tables(raw: list[str] | None) -> Dict[str, str]:
    if not raw:
        return DEFAULT_TARGETS
    mapping: Dict[str, str] = {}
    for item in raw:
        if ":" not in item:
            continue
        table, column = item.split(":", 1)
        mapping[table.strip()] = column.strip()
    return mapping or DEFAULT_TARGETS


def purge_table(cursor, table: str, column: str, cutoff: datetime) -> int:
    cursor.execute(f"DELETE FROM {table} WHERE {column} < %s", (cutoff,))
    return cursor.rowcount


def main():
    parser = argparse.ArgumentParser(description="TTL purge for CryptoVizz tables")
    parser.add_argument(
        "--hours",
        type=int,
        default=int(os.getenv("TTL_PURGE_HOURS", "72")),
        help="Retention window in hours (default: 72 or TTL_PURGE_HOURS env)",
    )
    parser.add_argument(
        "--table",
        action="append",
        dest="tables",
        metavar="TABLE:COLUMN",
        help="Override tables to purge (ex: candles:ts). Can be repeated.",
    )
    args = parser.parse_args()

    cutoff = datetime.now(timezone.utc) - timedelta(hours=args.hours)
    targets = parse_tables(args.tables)

    conn = pymysql.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASSWORD,
        database=DB_NAME,
        charset="utf8mb4",
        autocommit=True,
    )
    try:
        deleted_total = 0
        with conn.cursor() as cursor:
            for table, column in targets.items():
                deleted = purge_table(cursor, table, column, cutoff)
                deleted_total += deleted
                print(f"[ttl] {table}: removed {deleted} rows older than {cutoff.isoformat()}")
        print(f"[ttl] done. total rows purged: {deleted_total}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
