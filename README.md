# Met Office MOGREPS-G, virtualized into Arraylake

One forecast cycle of the Met Office global ensemble (MOGREPS-G) from the AWS Open Data bucket
`s3://met-office-global-ensemble-model-data`, written into an Arraylake repo as VirtualiZarr chunk
manifests. No bytes are copied. Reads resolve to the Met Office bucket in eu-west-2 with anonymous
credentials.

Live repo: https://app.earthmover.io/earthmover/samantha-met-office-global-ensemble-model-data
(cycle 2026-09-10 06Z, 81 single-level diagnostics, 6 groups, 16.6M chunk references).

Background and next steps: [docs/proposal.md](docs/proposal.md).

## Run it

The script is a self-contained uv script (PEP 723). It needs Arraylake credentials with org admin on
the target org, because it creates a bucket config and a public virtual chunk access policy on first use.

```bash
# preview how diagnostics will be grouped, write nothing
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/10/T0600Z --plan

# end-to-end test against an in-memory Icechunk repo
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/10/T0600Z --dry-run --limit 3 --leads 8

# build on Arraylake prod (81 minutes from a laptop with 48 processes)
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/10/T0600Z \
    --org earthmover --repo samantha-met-office-global-ensemble-model-data --workers 48
```

Flags: `--variables a,b` limits to named diagnostics, `--include-levels` adds the 21 pressure, height
and soil level diagnostics (slow, see below), `--leads N` truncates lead times, `--fresh` resets `main`
to the root-attributes snapshot before a re-layout. Runs are resumable: variables already on `main` are
skipped, and every variable is its own commit.

## What the bucket holds

- One NetCDF4 (HDF5, gzip level 1) file per diagnostic per lead time per cycle. Four cycles a day,
  about 10 hours after run time. A complete cycle is 14,020 files and 2.1 TB.
- 102 diagnostics: 81 single level and 21 on pressure, height or soil levels.
- 18 ensemble members on the 960 x 1280 global 20 km grid, stored as 128 x 128 HDF5 chunks.
  1,440 chunk references per surface file, 47,520 per pressure-level file.
- Lead times hourly to 132 h, then every 3 h to 246 h: 171 files per surface diagnostic.
  Statistics over PT01H windows exist only on hourly leads (132), PT03H only on 3-hourly leads (38).
- Filenames carry the validity time, not the cycle time. List keys, never construct them.
- Only the last 30 days exist. License is British Crown copyright, CC BY-SA 4.0.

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

The run was bandwidth bound, not CPU bound. HDF5 metadata for these files is a few MB, but the
obspec block reader fetches 8 MB blocks around the chunk B-tree, so each parse pulls most of the file.
Two consequences:

- Threads do not help. h5py holds a global lock, so parallelism has to be processes.
- Bytes, not requests, set the floor. One cycle moved about 300 GB across the Atlantic.

## How fast could it be in the cloud

Same code, same reader settings, run in eu-west-2:

| setup | one cycle (11,521 files) | 30-day archive (120 cycles) |
| --- | --- | --- |
| this laptop, transatlantic | 81 min | 7 days |
| one 64 vCPU instance, ~25 Gbit/s | about 5 min | about 10 h |
| 500-way serverless fan-out (Coiled or Lambda) | about 1 min | about 2 h |

With the reader block size tuned so a parse reads only HDF5 metadata (roughly 2 MB instead of 26 MB),
divide those by 5 to 10. The Icechunk write side is not the bottleneck: committing a 171-lead variable
takes a few seconds.

Level diagnostics are excluded for now. A pressure-level file has 47,520 chunks and takes minutes to
index with the current reader, and the 21 level diagnostics add over 100M references per cycle.

## Caveats

- The Met Office deletes files after 30 days. References for the 06Z 2026-09-10 cycle go dangling on
  2026-10-10 unless newer cycles are appended first.
- Chunks are 128 x 128 floats, about 40 KB compressed. Planetary Computer measured Icechunk reads of this
  data at 2x slower than h5netcdf for that reason. A map tile touches 8 to 10 chunks per member.
- Only one cycle is present.

## Open it

```python
from arraylake import Client
import xarray as xr

repo = Client().get_repo("earthmover/samantha-met-office-global-ensemble-model-data")
store = repo.readonly_session("main").store
ds = xr.open_zarr(store, group="surface", zarr_format=3, consolidated=False)
ds.temperature_at_screen_level.isel(forecast_reference_time=0, forecast_period=0, realization=0).plot()
```

[This is Claude Code on behalf of Samantha Hughes]
