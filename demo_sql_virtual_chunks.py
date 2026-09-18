#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = ["psycopg[binary]"]
# ///
"""Two-query repro: Flux SQL serves native chunks but not virtual ones.

Same table, same row, one extra column. Needs ARRAYLAKE_TOKEN in the environment.

    uv run demo_sql_virtual_chunks.py

See docs/sql-virtual-chunks.md for the full write-up.
"""

import os
import sys
import time

import psycopg

HOST = "sql-6126dc9383909022.compute.arraylake.app"
ROW = (
    "forecast_reference_time = TIMESTAMP '2026-09-13 12:00:00' "
    "AND forecast_period = 0 AND realization = 0 "
    "AND latitude = 50.71875 AND longitude = -3.515625"
)
QUERIES = [
    ("coordinates only -> native chunks", f'SELECT latitude, longitude FROM "mogreps-g".surface WHERE {ROW}'),
    (
        "same row, one data column -> virtual chunks",
        f'SELECT latitude, longitude, temperature_at_screen_level FROM "mogreps-g".surface WHERE {ROW}',
    ),
]


def connect(dsn: str, attempts: int = 6) -> psycopg.Connection:
    """The service runs at 0-1 replicas, so the first connect can die on a cold start."""
    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, connect_timeout=120)
        except Exception as exc:
            if attempt == attempts:
                raise
            print(f"  cold start ({type(exc).__name__}), retrying {attempt}/{attempts}...", flush=True)
            time.sleep(10)
    raise RuntimeError("unreachable")


def main() -> int:
    token = os.environ.get("ARRAYLAKE_TOKEN")
    if not token:
        print("set ARRAYLAKE_TOKEN (e.g. `set -a; . ./.env; set +a`)", file=sys.stderr)
        return 2

    failed = False
    with connect(f"postgresql://arraylake:{token}@{HOST}:5432/metoffice?sslmode=require") as conn:
        for label, sql in QUERIES:
            print(f"\n{label}\n  {sql}")
            conn.rollback()  # a failed statement poisons the transaction
            try:
                with conn.cursor() as cur:
                    cur.execute(sql)
                    print(f"  OK    {cur.fetchall()[:2]}")
            except Exception as exc:
                failed = True
                print(f"  ERROR {str(exc).strip().splitlines()[0]}")

    print(
        "\nBoth queries hit the same table and the same row. The only difference is a column whose\n"
        "chunks are virtual references into s3://met-office-global-ensemble-model-data/.\n"
        "The tiles service reads those same chunks fine, so this is specific to the SQL service."
    )
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
