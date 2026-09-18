# MOGREPS-G in Arraylake

Proposal, 10 September 2026, for Ryan and Tom.

Snowflake wanted to point the Arraylake app at the Met Office global ensemble bucket and skip
virtualization. This note explains why that button does not exist yet, what is live on prod, and what
to do next.

| | |
| --- | --- |
| Source | `s3://met-office-global-ensemble-model-data` |
| Format | NetCDF4 (HDF5), gzip, not Zarr |
| Region, access | eu-west-2, anonymous, CC BY-SA 4.0 |
| Repo | https://app.earthmover.io/earthmover/samantha-met-office-global-ensemble-model-data |
| Cycle live | 2026-09-10 06Z, 81 variables in 6 groups, 11,521 files |
| Source files expire | 2026-10-10 (30 day archive) |

## What Snowflake ran into

The app can import an existing Icechunk repo or a Zarr store from a bucket you register. It cannot
import a folder of NetCDF files. This bucket is all NetCDF, so there was no path in the app at all.
Virtualization has to happen client side with VirtualiZarr, which is exactly the recipe in our virtual
datasets guide for NOAA GEFS. That recipe worked on prod without changes.

## What is in the bucket

- One file per diagnostic per lead time per cycle. Four cycles a day, about 10 hours after run time.
  A complete cycle is 14,020 files and 2.1 TB.
- 102 diagnostics: 81 single level (screen temperature, 10 m wind, precipitation, MSLP, cloud, CAPE,
  radiation) and 21 on pressure, height or soil levels.
- Every file holds 18 ensemble members on the 960 by 1280 global 20 km grid, stored as 128 by 128
  HDF5 chunks. That is 1,440 chunk references per surface file and 47,520 per pressure level file.
- Filenames carry the validity time, not the cycle time, so keys must be listed rather than constructed.
- Only the last 30 days exist. Anything older is deleted by the Met Office.

Lead times per diagnostic: hourly to 132 h, then every 3 h to 246 h. 171 files per surface
diagnostic per cycle.

## What is live now

One cycle, all 81 single level diagnostics, written as chunk manifests only. No bytes were copied.
Every variable has dimensions forecast_reference_time, forecast_period, realization, latitude,
longitude, so future cycles can append along forecast_reference_time without a re-layout. Root
attributes carry the license and the source prefix.

Deepak asked for one group instead of one per diagnostic. Variables are merged only when their lead
time schedule, statistic window, member list, latitude and longitude are byte for byte identical,
because the Met Office does not promise a shared grid. The check found one grid but five lead
schedules, so the repo has six groups:

- `surface`: 50 instantaneous diagnostics on all 171 lead times. This is the group to demo.
- `surface_PT01H` and `surface_PT03H`: 13 hourly and 13 three-hourly maxima, minima and
  accumulations, each on its own lead schedule with time bounds.
- `surface_170leads`, `surface_169leads`, `surface_83leads`: the UV fluxes, the longwave fluxes and
  the land-sea mask, which skip some lead times. Each group records its schedule and member list in
  its attributes.

Variables are named after the source file, so the diagnostics that share the CF name air_temperature
do not collide. Per variable heights such as 1.5 m or 10 m sit on the variable as attributes.

The bucket config is `met-office-global-ensemble` on the earthmover org with a public virtual chunk
access policy. Repo metadata sits in the org default bucket in us-east-1. Reads resolve to London.

Built from a laptop with the script in this repository. Parsing one HDF5 file across the Atlantic takes
6 to 10 s and moves 26 MB, and h5py serializes threads, so the script uses 48 processes and lands one
diagnostic every 71 s. The whole cycle took 81 minutes and produced 82 commits. A single chunk reads
back in under two seconds from the US. The README has the full timing table and cloud estimates.

## Caveats before anyone demos it

The virtual references point at files the Met Office deletes after 30 days. On 2026-10-10 this repo
stops working unless something appends newer cycles first.

- Chunks are 128 by 128 floats, about 40 KB compressed. Planetary Computer tried the same data in
  Icechunk in June and measured reads 2x slower than h5netcdf for this reason. Expect many small
  requests; a map tile touches 8 to 10 chunks per member.
- Level diagnostics are not in. The 21 of them carry over 100 million references per cycle and index
  slowly with the current reader.
- Only one cycle is present. A forecast product wants the last several cycles side by side.

## Update, 13 September 2026: this is now a scheduled product

Items 1 and 2 below are done. The work moved to the `metoffice` org as a rolling archive:

- **Repo** `metoffice/mogreps-g`, a rolling **30-day window** (120 cycles) rather than one cycle.
- **Schedule** a Modal app, `0 3,9,15,21 * * *` UTC. Measured across six cycles, the first file of a
  cycle lands T+6h15m after run time and the last at T+8h20m, stable to within 20 minutes — so T+9h,
  not the T+11h guessed above. There is no completion marker in the bucket, so the job gates on the
  object count (11,521 single-level files).
- **Expiry** `forecast_reference_time` is a fixed ring of 120 slots. A slot is overwritten by the
  cycle 30 days later, about a day before the Met Office deletes the files it pointed at. Sized below
  the ~31-day retention on purpose; at 124 the overwrite would race the deletion.
- **Manifests** split one shard per init time per array. Without it, one array's manifest spans the
  whole ring (~25M refs, ~450 MB) and every write rewrites all of it.
- **History** expired at 7 days and garbage collected weekly. A snapshot older than the source
  retention is unreadable anyway — every virtual chunk in it 404s — so keeping it buys nothing.

Two things worth flagging that were not obvious going in:

- `Session.shift_array` exists and does what "reindex" suggests, but it re-keys *every* reference in
  an array, so a shift-based roll-off would cost ~2B rewrites per ingest. Manifest splitting does not
  reduce it. Hence the ring.
- xarray silently drops index coordinates on a region write ("can't modify indexes with region
  writes"), so `forecast_reference_time` has to be written directly rather than through xarray.

## Proposal

Do now:

1. ~~Use this repo in the Snowflake and Met Office scoping session this week.~~
2. ~~Schedule the script to append each new cycle.~~ Done, see above.
3. Tune the HDF reader block size so a parse reads metadata only. This is the single biggest speedup
   and also unblocks the level diagnostics.
4. Add the level diagnostics for the 5 most asked variables (temperature, humidity, wind speed,
   geopotential height, wet bulb potential temperature) once the manifest cost is known. All 21 would
   be ~119M refs per cycle, roughly 7x the surface data, so this wants item 3 first.
5. The data viewer already tiles this repo. Record how long a tile takes at zoom levels 0 to 4. That
   number decides whether the demo also needs a rechunked copy of a few hero variables.

Later, as product:

- An import from NetCDF job next to import from Zarr. Same shape as the existing ingest job, with the
  HDF parser and a small set of concatenation rules per dataset convention. This is the button
  Snowflake reached for.
- A one step public bucket path. Registering a bucket config and setting an access policy is ceremony
  for a bucket nobody owns; the security review from August says the coupling is incidental for
  anonymous buckets.
- Expiring source data as a first class concept: a repo attribute that says when references go stale,
  surfaced in the app.

[This is Claude Code on behalf of Samantha Hughes]
