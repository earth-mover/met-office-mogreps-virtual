# Flux SQL cannot read virtual chunks

**Status:** reproducible on `metoffice/mogreps-g` via `sql-636dc732`, 2026-09-13.
**Scope:** the SQL service only. The tiles service reads the same chunks fine.

The SQL service opens the Icechunk repo without authorizing its virtual chunk containers, so it can
serve native arrays (coordinates, the `status` group) but fails on every variable whose chunks are
virtual references. For a virtualized archive that is every data variable, so the dataset is
queryable in shape but not in substance.

## The two-query repro

Same table, same row, one extra column. Everything else is identical.

```sql
-- A. coordinates only -> native chunks -> works
SELECT latitude, longitude
FROM "mogreps-g".surface
WHERE forecast_reference_time = TIMESTAMP '2026-09-13 12:00:00'
  AND forecast_period = 0 AND realization = 0
  AND latitude = 50.71875 AND longitude = -3.515625;

-- B. add one data column -> virtual chunks -> fails
SELECT latitude, longitude, temperature_at_screen_level
FROM "mogreps-g".surface
WHERE forecast_reference_time = TIMESTAMP '2026-09-13 12:00:00'
  AND forecast_period = 0 AND realization = 0
  AND latitude = 50.71875 AND longitude = -3.515625;
```

```
A -> (50.71875, -3.515625)

B -> ERROR: External error: chunk subset read failed: a virtual chunk in this repository
     resolves to the url prefix s3://met-office-global-ensemble-model-data/, to be able to
     fetch the chunk you need to authorize the virtual chunk container when you
     open/create the repository, see https://icechunk.io/en/stable/virtual/
```

Run it with `psql "postgresql://arraylake:$ARRAYLAKE_TOKEN@sql-6126dc9383909022.compute.arraylake.app:5432/metoffice?sslmode=require"`,
or `uv run demo_sql_virtual_chunks.py` in the repo root, which needs no psql.

## It is not configuration, and not staleness

| check | result |
| --- | --- |
| VCAP on the org | `public=True`, `subprefix=''`, url prefix `s3://met-office-global-ensemble-model-data/`, created **15:56Z** |
| bucket config | `met-office-global-ensemble`, healthy, `AnonymousAuth` |
| SQL service created | **22:20Z** — over six hours *after* the policy |
| same chunk, client side | `arraylake` + `xarray` returns 218.3125 K |
| same chunk, tiles service | 256x256 PNG, 254 distinct colours, fully opaque |
| both SQL protocols | Flight SQL and Postgres wire fail identically |

The error also appears in the service's own logs, so it is raised inside the engine rather than
surfaced by a client:

```
WARN zax_sql_server::pg: pg error sent to client error=External error: chunk subset read
failed: a virtual chunk in this repository resolves to the url prefix
s3://met-office-global-ensemble-model-data/ ...
```

## The contrast that localises it

The `tiles-636dc732` service on the *same org*, *same repo*, *same policy*, *same token* renders
real data from those virtual chunks:

```
GET .../surface/tiles/WebMercatorQuad/0/0/0?variables=temperature_at_screen_level&style=raster/viridis
http=200  bytes=69814  image/png   254 distinct colours, 65536/65536 opaque pixels
```

So this is not a Flux-wide limitation. Tiles passes virtual chunk container credentials when it
opens the repo; SQL does not. There is a working reference implementation next door.

## What works today

Anything backed by native chunks, which is more useful than it sounds:

```sql
-- catalog: one table per dataset group, plus its status subgroup
SELECT table_schema, table_name FROM information_schema.tables
WHERE table_schema NOT IN ('information_schema', 'pg_catalog');

-- which forecast cycles are populated, from the uint8 status arrays
SELECT forecast_reference_time, count(*) AS leads
FROM "mogreps-g"."surface/status"
WHERE temperature_at_screen_level = 0
GROUP BY 1 ORDER BY 1;
```

## Other things worth knowing about the SQL layer

Found while building the repro; none are blockers, but they cost time.

- **No `root` table.** Tables are named for the group path, and subgroups keep the slash:
  `"mogreps-g"."surface/status"`. Names are case sensitive, so unquoted `surface_PT01H` lowercases
  and 404s.
- **A `bnds` axis silently multiplies rows.** `latitude_bnds`/`longitude_bnds` carry a length-2
  `bnds` dimension that the flattener includes, so one grid cell x 18 members returns 36 rows.
  Aggregates are unaffected but `count(*)` is wrong; use `count(DISTINCT realization)`.
- **Variables with no init axis broadcast oddly.** `latitude_bnds` has dims `(latitude, bnds)` and
  is byte-identical across cycles, yet comes back NULL when filtering on some
  `forecast_reference_time` values and populated for others. The underlying array is fully finite
  (1920/1920), so this is a flattening artifact.
- **`SELECT DISTINCT` on a dimension tries to materialise the cross product.**
  `SELECT DISTINCT forecast_reference_time FROM "mogreps-g".surface` dies with
  `Failed to allocate additional 620.0 GB`. Query the small `status` table instead.
- **Interval arithmetic fails planning:** `forecast_reference_time + INTERVAL '1 second' * forecast_period`
  errors with `Interval(MonthDayNano) * Interval(MonthDayNano)`.
- **Cold start is real.** At 0-1 replicas the first one or two connects die with
  `error reading server preface`; retry with a short backoff.
- `approx_percentile_cont` is supported, so ensemble percentiles work once data reads do.
