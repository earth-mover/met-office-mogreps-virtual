#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "adbc-driver-flightsql",
#     "pyarrow",
# ]
# ///
"""Query the metoffice/mogreps-g virtual archive over Arraylake's SQL backend.

Pulls an 18-member ensemble temperature forecast for Exeter, UK out of the newest
populated init time, plus a couple of orientation queries worth stealing.

uv run query_exeter_sql.py
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import pyarrow as pa
from adbc_driver_flightsql import DatabaseOptions, dbapi

ENDPOINT = "grpc+tls://sql-6126dc9383909022.compute.arraylake.app:32010"
SCHEMA = "mogreps-g"
TABLE = f'"{SCHEMA}"."surface"'
STATUS = f'"{SCHEMA}"."surface/status"'
VARIABLE = "temperature_at_screen_level"
EXETER_LAT, EXETER_LON = 50.7184, -3.5339
STATUS_VALID = 0  # see STATUS_ATTRS in virtualize_met_office_mogreps_g.py


def token() -> str:
    """Env first; fall back to the gitignored .env beside this script."""
    if value := os.environ.get("ARRAYLAKE_TOKEN"):
        return value
    for line in (Path(__file__).parent / ".env").read_text().splitlines():
        key, _, value = line.partition("=")
        if key.strip() == "ARRAYLAKE_TOKEN":
            return value.strip().strip("'\"")
    raise SystemExit("ARRAYLAKE_TOKEN not set and not found in .env")


def connect(attempts: int = 8, delay: float = 10.0) -> dbapi.Connection:
    """The service scales to zero, so the first connection usually loses a race with the cold start."""
    for attempt in range(1, attempts + 1):
        try:
            conn = dbapi.connect(ENDPOINT, db_kwargs={DatabaseOptions.AUTHORIZATION_HEADER.value: f"Bearer {token()}"})
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetch_arrow_table()
            return conn
        except Exception as exc:
            print(f"connect attempt {attempt}/{attempts} failed ({str(exc).splitlines()[0][:90]}), waking the service", flush=True)
            time.sleep(delay)
    raise SystemExit("SQL service did not come up")


def query(conn: dbapi.Connection, sql: str) -> pa.Table:
    with conn.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetch_arrow_table()


def show(title: str, table: pa.Table, widths: dict[str, int] | None = None) -> None:
    widths = widths or {}
    rows = table.to_pylist()
    names = table.column_names
    pad = {n: max(widths.get(n, 0), len(n), *(len(fmt(r[n])) for r in rows)) for n in names} if rows else {}
    print(f"\n{title}")
    print("  ".join(n.ljust(pad[n]) for n in names) if rows else "(no rows)")
    for row in rows:
        print("  ".join(fmt(row[n]).ljust(pad[n]) for n in names))


def fmt(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.2f}"
    return value.strftime("%Y-%m-%d %H:%M") if hasattr(value, "year") else str(value)


def catalog(conn: dbapi.Connection) -> pa.Table:
    """One table per dataset group. Groups whose arrays disagree on dimensions never appear."""
    return query(
        conn,
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables "
        "WHERE table_schema NOT IN ('information_schema', 'pg_catalog') ORDER BY table_name",
    )


def init_times(conn: dbapi.Connection) -> pa.Table:
    """Which cycles are actually populated.

    forecast_reference_time is a ring buffer, so the rows come back in slot order with a mix of dates
    in them -- always sort. The status subgroup is a native (non-virtual) uint8 array of population
    flags, which makes it far cheaper to ask than counting the data itself.
    """
    return query(
        conn,
        f"SELECT forecast_reference_time, count(*) AS leads FROM {STATUS} "
        f"WHERE {VARIABLE} = {STATUS_VALID} GROUP BY 1 ORDER BY 1",
    )


def nearest_cell(conn: dbapi.Connection, init: str) -> tuple[float, float]:
    """Nearest grid point to Exeter.

    longitude is stored -180..180, so Exeter's negative longitude is used as-is; on a 0..360 grid it
    would need +360 first. The coordinates are native arrays, so this is a cheap query.
    """
    box = (
        f"latitude BETWEEN {EXETER_LAT - 0.3} AND {EXETER_LAT + 0.3} "
        f"AND longitude BETWEEN {EXETER_LON - 0.3} AND {EXETER_LON + 0.3}"
    )
    table = query(
        conn,
        f"SELECT DISTINCT latitude, longitude FROM {TABLE} "
        f"WHERE forecast_reference_time = TIMESTAMP '{init}' AND forecast_period = 0 AND realization = 0 AND {box} "
        f"ORDER BY abs(latitude - {EXETER_LAT}) + abs(longitude - {EXETER_LON}) LIMIT 1",
    )
    row = table.to_pylist()[0]
    return row["latitude"], row["longitude"]


def forecast(conn: dbapi.Connection, init: str, lat: float, lon: float) -> pa.Table:
    """Ensemble statistics per lead time at one grid cell.

    forecast_period is seconds and `time` is the valid time the archive already carries, so neither
    needs reconstructing. The cell bounds put a length-2 `bnds` axis in the table, so every member
    appears twice; the duplication is uniform, which leaves avg/min/max/percentiles alone and only
    doubles the row count, so counting distinct realizations is enough to keep the member tally honest.
    """
    return query(
        conn,
        f"SELECT forecast_period / 3600 AS lead_hours, "
        f"       min(time) AS valid_time, "
        f"       count(DISTINCT realization) AS members, "
        f"       avg({VARIABLE}) - 273.15 AS mean_c, "
        f"       min({VARIABLE}) - 273.15 AS min_c, "
        f"       max({VARIABLE}) - 273.15 AS max_c, "
        f"       approx_percentile_cont({VARIABLE}, 0.1) - 273.15 AS p10_c, "
        f"       approx_percentile_cont({VARIABLE}, 0.5) - 273.15 AS p50_c, "
        f"       approx_percentile_cont({VARIABLE}, 0.9) - 273.15 AS p90_c "
        f"FROM {TABLE} "
        f"WHERE forecast_reference_time = TIMESTAMP '{init}' AND latitude = {lat} AND longitude = {lon} "
        f"GROUP BY 1 ORDER BY 1",
    )


def main() -> int:
    conn = connect()
    show("tables (one per dataset group, plus its status subgroup)", catalog(conn))

    populated = init_times(conn)
    show("populated init times (ring buffer: not stored in this order)", populated)
    init = str(populated.to_pylist()[-1]["forecast_reference_time"])
    lat, lon = nearest_cell(conn, init)
    print(f"\nExeter {EXETER_LAT}N {EXETER_LON}E -> grid cell {lat}N {lon}E, init {init}")

    try:
        show(f"{VARIABLE} (C) across 18 members", forecast(conn, init, lat, lon))
    except Exception as exc:
        # The data variables are virtual chunks pointing at s3://met-office-global-ensemble-model-data.
        # The SQL service opens the repo without authorize_virtual_chunk_access, so it can read the
        # native arrays (coordinates, status) but not the data. Nothing to fix from the client side.
        print(f"\nforecast query failed: {str(exc).strip().splitlines()[0]}")
        print(
            "the coordinate and status arrays above are native chunks; every data variable is a virtual\n"
            "reference into the Met Office bucket, and this service cannot follow those yet"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
