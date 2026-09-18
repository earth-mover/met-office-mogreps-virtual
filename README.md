# Met Office MOGREPS-G, virtualized into Arraylake

A rolling 30-day archive of the Met Office global ensemble (MOGREPS-G) from the AWS Open Data bucket
`s3://met-office-global-ensemble-model-data`, written into an Arraylake repo as VirtualiZarr chunk
manifests. No bytes are copied. Reads resolve to the Met Office bucket in eu-west-2 with anonymous
credentials.

Target repo: `metoffice/mogreps-g` — 81 single-level diagnostics in 6 groups, 120 forecast cycles,
refreshed four times a day by a Modal cron. The original single-cycle prototype lives at
https://app.earthmover.io/earthmover/samantha-met-office-global-ensemble-model-data.

Background and next steps: [docs/proposal.md](docs/proposal.md).

## Run it

`virtualize_met_office_mogreps_g.py` is a self-contained uv script (PEP 723) and also an importable
module; `modal_app.py` schedules it.

**One-time setup needs an org admin.** `CAN_WRITE_REPOS` is enough to create the bucket config and
the repo, but the org-level *virtual chunk access policy* is admin-only, and without it the repo
cannot be opened at all:

> Repository has virtual chunk containers not covered by any Virtual Chunk Access Policy on org
> 'metoffice'. An org admin must add VCAPs before virtual chunks can be used.

So on a fresh org, expect the script's `set_virtual_chunk_access_policy` call to log a 403 and
continue; an admin then adds a VCAP for `s3://met-office-global-ensemble-model-data/` (subprefix
`""`, public) before anything can read.

```bash
# preview how diagnostics will be grouped, write nothing
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --plan

# end-to-end test against a local Icechunk repo
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --dry-run --limit 3 --leads 8

# ingest the newest complete cycle into metoffice/mogreps-g
uv run virtualize_met_office_mogreps_g.py --workers 48
```

Flags: `--cycle` defaults to the newest cycle whose files have all landed, `--variables a,b` limits to
named diagnostics, `--include-levels` adds the 21 pressure, height and soil level diagnostics (see
below), `--leads N` truncates lead times, `--dry-run-path` persists a dry-run repo so several cycles
can be ingested in sequence, `--fresh` resets `main` to the root-attributes snapshot. Runs are
resumable per cycle — every variable is its own commit, and a rerun skips what is already committed
for that cycle.

## Schedule

```bash
modal environment create mogreps-g
modal secret create --env mogreps-g mogreps-g-ingest ARRAYLAKE_TOKEN="$ARRAYLAKE_TOKEN"
modal deploy --env mogreps-g modal_app.py
```

Its own Modal environment and its own secret on purpose: the workspace already has a shared
`arraylake-token` secret that other projects depend on.

| function | schedule | what |
| --- | --- | --- |
| `ingest_cycle` | `0 3,9,15,21 * * *` UTC | one cycle into its ring slot, T+9h after run time |
| `housekeeping` | Sundays 12Z | expire snapshots older than 7 days, GC, check for dangling refs |
| `backfill` | manual | `modal run --env mogreps-g modal_app.py::start_backfill`, oldest to newest |

The cron fires at **T+9h** because the first file of a cycle lands T+6h15m after run time and the last
at T+8h20m, measured across six cycles and stable to within 20 minutes. There is no completion marker
in the bucket, so the job gates on the object count (11,521 single-level files) and skips a cycle that
is still landing.

Backfill runs **server-side**, not as a local entrypoint. An ephemeral `modal run` is tied to its
client: when the local process dies the app stops about 15 minutes later, which is no way to drive a
multi-hour job. `start_backfill` spawns the driver on Modal and returns, so the terminal can be closed.
Re-invoking is always safe — each cycle resumes from its own commit metadata.

Containers run with `region=["uk", "eu"]` — Modal's region codes are its own taxonomy, and `eu-west-2`
is not one of them. `uk` is preferred but not pinned alone, because at 32 vCPUs `region="uk"` on its
own could not be scheduled at all. One cycle is one container using a process pool, rather than a
fan-out, because h5py serializes threads and because returning chunk manifests from workers would
cross Modal's 2 MiB payload threshold and round-trip through us-east.

## The rolling window

`forecast_reference_time` is a fixed ring of **120 slots** (30 days), not a growing axis. Cycle *k*
lands in slot `(cycle_index(k) - origin) % 120`, so a slot is overwritten by the cycle 30 days after
the one it held — about a day before the Met Office deletes those files. Stale references are
overwritten rather than left dangling, and the manifest never grows.

The ring is sized deliberately *below* the ~31-day source retention. At 124 slots the overwrite would
race the deletion and the oldest slot would briefly point at files that are already gone.

Two consequences worth knowing:

- **After the ring wraps, `forecast_reference_time` is not sorted.** Label lookups
  (`.sel(forecast_reference_time="2026-09-12T06")`) work regardless; sort before slicing a range:
  `ds.sortby("forecast_reference_time")`.
- **History is expired aggressively, at 7 days.** All 30 days of live data sit at the tip, so old
  snapshots buy only rollback — and a snapshot older than the source retention cannot be read at all,
  since every virtual chunk in it 404s.

Manifests are split one shard per init time per array. Without that, one array's manifest spans the
whole ring (~25M references, ~450 MB) and every write rewrites all of it.

## Knowing what is actually populated

Each group carries a `status` subgroup holding one `uint8` array per variable, dimensioned
`(forecast_reference_time, forecast_period)` — the data variable minus its spatial and ensemble axes,
so one cell per source file. Same flag vocabulary as the other Earthmover archives
(`earthmover-public/ifs-hres-archive-2`):

| value | meaning | when |
| --- | --- | --- |
| `0` | `valid` | written, source present |
| `100` | `not_yet_populated` | **the fill value** — a ring slot nobody has ingested |
| `101` | `unavailable` | source aged out of the bucket; references are dangling |

The fill value does the work: a cell nobody wrote already reads `100`, so an empty slot is
self-describing without anything being written. That matters for a ring, where "this slot is empty"
and "this slot is stale" are otherwise only visible as a `NaT` coordinate — and where a half-finished
ingest leaves some variables in a slot populated and others not.

```python
st = xr.open_zarr(store, group="surface/status", zarr_format=3, consolidated=False)
st.temperature_at_screen_level.max("forecast_period")   # 0 = whole cycle present
```

The weekly housekeeping job writes `101` into slots whose source files have aged out, which turns an
otherwise nasty failure — the tip advertising data that 404s on read — into something a consumer can
see before requesting it.

## What the bucket holds

- One NetCDF4 (HDF5, gzip level 1) file per diagnostic per lead time per cycle. Four cycles a day;
  the first file lands T+6h15m after run time and the last T+8h20m. A complete cycle is 14,020 files.
- 102 diagnostics: 81 single level and 21 on pressure, height or soil levels.
- 18 ensemble members on the 960 x 1280 global 20 km grid, stored as 128 x 128 HDF5 chunks.
  1,440 chunk references per surface file, 47,520 per pressure-level file.
- Lead times hourly to 132 h, then every 3 h to 246 h: 171 files per surface diagnostic.
  Statistics over PT01H windows exist only on hourly leads (132), PT03H only on 3-hourly leads (38).
- Filenames carry the validity time, not the cycle time. List keys, never construct them.
- Only the last ~31 days exist (~124 cycles), deleted whole cycles at a time rather than file by file,
  so a cycle prefix that exists is always complete. License is British Crown copyright, CC BY-SA 4.0.

## Repo layout

Every variable has dimensions `(forecast_reference_time, forecast_period, realization, latitude,
longitude)` so later cycles can append along `forecast_reference_time`. Diagnostics are merged into
one Zarr group only when their lead schedule, statistic window, member list, latitude and longitude
are byte for byte identical (a sha1 over the coordinate arrays). The Met Office does not promise one
grid, so this is checked, not assumed. For the 06Z cycle the check found one grid and five lead
schedules:

| group | diagnostics | leads | contents |
| --- | --- | --- | --- |
| `surface` | 50 | 171 | instantaneous fields: screen temperature, 10 m wind, MSLP, cloud, CAPE, ... |
| `surface_PT01H` | 13 | 132 | hourly maxima, minima and accumulations, with time bounds |
| `surface_PT03H` | 13 | 38 | three-hourly maxima, minima and accumulations, with time bounds |
| `surface_170leads` | 2 | 170 | UV radiation fluxes |
| `surface_169leads` | 2 | 169 | longwave radiation fluxes |
| `surface_83leads` | 1 | 83 | land-sea mask |

Variables are named after the source diagnostic (for example `temperature_at_screen_level`) because
CF names collide: several files carry `air_temperature`. The original CF name is kept in
`source_variable`. Scalar coordinates that differ per variable, such as `height` (1.5 m screen, 10 m
wind), move onto the variable as attributes. Each group records its lead schedule, member list and
diagnostic list in its attributes.

## Timings

Measured on 2026-09-10 from a laptop in Portland, Oregon, against eu-west-2.

| what | value |
| --- | --- |
| files parsed | 11,521 (plus 162 discovery parses) |
| wall clock | 81 min with 48 processes |
| effective rate | 0.45 s per file, 2.4 files per second |
| one file, serial | 6 to 10 s |
| requests per file | 34 (1 HEAD, ~33 ranged GETs) |
| bytes read per file | 26 MB of a 35 MB file (about 70 percent) |
| sustained transfer | about 60 MB/s |
| one 171-lead variable | 71 s parse + concat + commit |
| repo footprint | 376 MB: 291 MB manifests, 80 MB transaction logs, 2.6 MB loaded coordinates |
| chunk read-back from the US | 0.4 to 1.7 s |

That run was bandwidth bound. The obspec block reader fetches 8 MB blocks around the chunk B-tree, so
each parse pulls most of a 35 MB file, and one cycle moved about 300 GB across the Atlantic. Threads
do not help either way: h5py holds a global lock, so parallelism has to be processes.

**In-region the bottleneck moves to CPU.** With the network no longer the constraint, HDF5
decompression is, and a cycle scales almost purely with available cores. Measured on Modal with a
phase breakdown (`modal run modal_app.py::profile`):

```
[1/2] surface/CAPE_mixed_layer_lowest_500m: 171 files in 23s (parse 22s, concat 0s, commit 1s)
```

Neither the `xr.concat` in the driver nor the Icechunk commit registers. So cycle wall clock is
roughly `11,521 x 0.96s / cores`, and the only lever that matters is how many cores a container
actually gets — which in Modal is the CPU *request*, not the limit.

Two full cycles measured into `metoffice/mogreps-g`:

| | `cpu=(8, 32)` | `cpu=(32, 64)` |
| --- | --- | --- |
| per variable (171 leads) | ~32 s | ~9 to 24 s |
| of which parse | ~30 s | 5 to 20 s |
| of which commit to R2 | ~1 s | 3 to 4 s |
| whole cycle, 81 variables | 35.7 min | ~13 min |

Note the CPU *request* is what counts, not the region: `cpu=(32, 64)` schedules in about 20 s against
`["uk", "eu"]` and lands a container seeing ~57 cores. It was `region="uk"` **alone** at that size
that could not be scheduled at all.

Repo footprint after two cycles: 230 manifest shards, largest 246,240 refs at 3.9 MB, 33.2M refs and
477 MB total — i.e. 16.6M refs per cycle, so a full 120-cycle ring lands near 2 billion references and
roughly 28 GB of manifests. `native_bytes` is 2.2 MB against 464 GB of `virtual_bytes`, which is the
point: nothing is copied.

## In the cloud, measured

Same code on Modal, 2026-09-13, parsing files from the bucket in eu-west-2:

| where | s per file | projected per cycle | price multiplier | relative cost per cycle |
| --- | --- | --- | --- | --- |
| laptop, transatlantic | 2.1 to 5.1 | 81 min | — | — |
| Modal `region="eu"` (Dublin) | 1.87 | 5.6 min | 1.15x | 6.4 |
| Modal `region="uk"` | **0.96** | **2.9 min** | 1.75x | **5.1** |

`uk` wins on both axes, which is not what the price list alone suggests: it is roughly twice as fast,
so the narrower region's 1.75x multiplier still works out about 20 percent cheaper per cycle than
broad `eu` at 1.15x. Worth re-measuring if Modal's region pricing or placement changes.

With the reader block size tuned so a parse reads only HDF5 metadata (roughly 2 MB instead of 26 MB),
expect another 5 to 10x. The Icechunk write side is not the bottleneck.

Level diagnostics are excluded for now. A pressure-level file has 47,520 chunks and takes minutes to
index with the current reader, and the 21 level diagnostics add over 100M references per cycle.

## Caveats

- **If ingest stops for several days the tip goes stale.** Slots stop being refreshed and eventually
  age past the Met Office retention, at which point reads of those slots raise `IcechunkError` with
  `kind` in `(VIRTUAL_CHUNK_FETCH, OBJECT_NOT_FOUND)`. The weekly housekeeping job warns about slots
  older than the retention window; that warning is the thing to alert on.
- **Modal capacity in `uk` is thin.** A 32 vCPU / 32 GiB request there would not schedule at all
  ("waiting to be scheduled on a CPU worker"). The functions request 8 vCPUs with a burst limit and
  list `["uk", "eu"]`, so a busy London does not stall a cycle. Worth revisiting if ingests get slow.
- Chunks are 128 x 128 floats, about 40 KB compressed. Planetary Computer measured Icechunk reads of this
  data at 2x slower than h5netcdf for that reason. A map tile touches 8 to 10 chunks per member.
- Level diagnostics are still excluded; see `docs/proposal.md`.
- Until the ring has wrapped, unfilled slots read as fill values. During the initial backfill the
  array grows slot by slot instead, so this only shows up if a backfill is interrupted.

## Open it

```python
from arraylake import Client
import xarray as xr

repo = Client().get_repo("metoffice/mogreps-g")
store = repo.readonly_session("main").store
ds = xr.open_zarr(store, group="surface", zarr_format=3, consolidated=False)

# forecast_reference_time is a ring, so sort before slicing a range of cycles
ds = ds.sortby("forecast_reference_time")

ds.temperature_at_screen_level.isel(forecast_reference_time=-1, forecast_period=0, realization=0).plot()
```

Picking a specific cycle by label works without sorting:

```python
ds.temperature_at_screen_level.sel(forecast_reference_time="2026-09-13T06")
```

[This is Claude Code on behalf of Samantha Hughes]
