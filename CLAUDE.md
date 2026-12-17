# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A rolling 30-day virtual archive of the Met Office MOGREPS-G global ensemble in Arraylake
(`metoffice/mogreps-g`), built from the AWS Open Data bucket
`s3://met-office-global-ensemble-model-data` as VirtualiZarr chunk manifests. No data bytes are
copied — reads resolve back to the Met Office bucket in eu-west-2 with anonymous credentials.

Two files do the work:
- `virtualize_met_office_mogreps_g.py` — a self-contained PEP 723 uv script, also importable.
- `modal_app.py` — a Modal app that runs it on a cron, plus weekly housekeeping and a backfill
  entrypoint. Imports the script rather than duplicating it.

There is no package and no build step. Dependencies live in the script's PEP 723 header, and
`modal_app.py` parses that header to build its image, so the two cannot drift.

## Commands

```bash
# print the group assignment and exit, writing nothing (fastest feedback loop; still lists the
# bucket and parses one file per diagnostic)
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --plan

# end-to-end against a local Icechunk repo — the closest thing to a test
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --dry-run --limit 3 --leads 8

# several cycles in sequence, to exercise the init axis (needs a persistent dry-run repo)
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --dry-run --dry-run-path /tmp/axis ...

# the closest thing to a real test: ingests consecutive cycles and asserts the axis stays sorted,
# grows past the pre-populated window, and expires cleanly
uv run test_init_axis.py

# real ingest; --cycle defaults to the newest cycle whose files have all landed
uv run virtualize_met_office_mogreps_g.py --workers 48
```

`--limit N` (fewer diagnostics) and `--leads N` (fewer lead times per diagnostic) are the knobs for
keeping an iteration cheap. `--fresh` resets `main` back to the root-attributes snapshot before a
re-layout. `--variables a,b` restricts to named diagnostic slugs. `--allow-incomplete` bypasses the
completeness gate.

Modal — note the dedicated environment; the workspace's `arraylake-token` secret is shared with
other projects and must not be reused or overwritten:

```bash
modal environment create mogreps-g
modal secret create --env mogreps-g mogreps-g-ingest ARRAYLAKE_TOKEN="$ARRAYLAKE_TOKEN"
modal run    --env mogreps-g modal_app.py::ingest_cycle          # one cycle, now
modal run    --env mogreps-g modal_app.py::backfill              # walk the window, oldest first
modal deploy --env mogreps-g modal_app.py                        # schedules only fire once deployed
```

Writing to prod requires Arraylake credentials with **org admin**: on first use the script creates a
bucket config for the source bucket and sets a public virtual chunk access policy.

## Architecture

The pipeline is list → inspect → place → build → commit, all in `run()`.

1. **List** (`list_cycle`, `parse_key`) — object keys are listed, never constructed. Filenames carry
   the *validity* time, not the cycle time; `KEY_RE` recovers the diagnostic slug and lead time in
   minutes. Files group into `Diagnostic` objects, one per diagnostic slug.

2. **Inspect** (`inspect_first`) — the first file of each diagnostic is parsed twice: once to
   discover which variables are small enough to load eagerly (`ndim < 3`), then again with those as
   `loadable_variables`. Everything else stays as virtual references.

3. **Place** (`signature`, `base_group_name`, `place`) — this is the non-obvious part. Diagnostics
   are merged into one Zarr group **only** when their lead schedule, statistic window, member list,
   latitude and longitude are byte-for-byte identical, verified by a sha1 (`signature`). The Met
   Office does not promise a single grid, so this is checked rather than assumed. Within a base name
   (`surface`, `surface_PT01H`, …) the majority signature keeps the plain name and minority
   signatures get suffixed (`surface_170leads`); a remaining collision appends signature bytes.

4. **Build** (`as_lead_slice`, `concat_leads`, `finalize`) — every variable is reshaped to
   `(forecast_reference_time, forecast_period, realization, [level,] latitude, longitude)` so later
   cycles can append along `forecast_reference_time` without a re-layout. Per-lead variables (`time`,
   bounds) are expanded onto the two leading dims; scalar coordinates that differ per variable (e.g.
   `height`: 1.5 m screen vs 10 m wind) are **demoted onto the variable as attributes**
   (`demote_scalars`) so they do not block the merge. Variables are renamed to the diagnostic slug
   because CF names collide (several files carry `air_temperature`); the original is kept in the
   `source_variable` attribute.

5. **Commit** (`write_variable`) — one Icechunk commit per *cycle*, covering all 81 variables, so a
   slot is never half-populated.
   Resume is per cycle, not per array: `written_for_cycle` walks ancestry from the tip reading commit
   metadata (`{"cycle", "group", "variable", "slot"}`) until the cycle changes. Modal retries re-run
   the whole input, so a half-finished cycle must resume rather than restart.

### The init axis

`forecast_reference_time` is an **append-only** axis, not a ring. Cycle *k* occupies slot
`cycle_index(k) - origin`, with no modulo, where `origin` is pinned in root attrs at repo creation.
Array order is therefore time order, permanently, and the axis grows without bound.

This replaced a fixed-size ring of 120 slots (`(cycle_index(k) - origin) % RING`). The ring recycled
storage for free — slot *s* was overwritten by cycle *s+120* — but it put the axis out of order the
moment it wrapped, which broke range slicing and confused every consumer. Sortedness won. **Do not
reintroduce the modulo**; the rest of this section is the price of not having it.

- **Writes use `region=`, never `append_dim`.** virtualizarr appends loadable coordinates too, so with
  `append_dim` each of the 50 variables in a group would append again to `forecast_reference_time`.
  A region write is idempotent. `on_init_axis()` drops static coords first, because a region write
  rejects variables sharing no dimension with the region.
- **The axis is pre-populated** out to a horizon past "now" (`window_slots`, `--horizon-hours`), so a
  backfill writes into slots that already exist and the coordinate reads correctly before any data
  lands. `ensure_capacity` grows it further when a cycle arrives past the pre-populated window — and
  must run **before** the region write, not after, or the write hits a zero-length region.
- **Nothing reclaims an old slot, so expiry has to be explicit.** This is the trap the ring did not
  have: every cycle adds a slot at the top and strands one at the bottom whose source the Met Office
  has deleted. Left alone the tip advertises virtual references that 404. `expire_before` runs at the
  end of every `ingest_cycle` to keep the far end honest.
- Rejected alternative: `Session.shift_array`. It re-keys every reference in the array, so dropping
  the oldest cycle would cost ~2B rewrites per ingest. Manifest splitting does not help it.

### Manifest splitting

`manifest_config()` splits data arrays **4 init times per shard** (`DATA_SPLIT_CYCLES`; `split_sizes`
is in *chunks*, and the init axis is chunked 1). Without any splitting a single array's manifest spans
the whole archive (~25M refs, ~450 MB) and every write rewrites all of it.

It started at one shard per init time, which overshot: 56% of shards held a single reference in ~200
bytes, and per-shard overhead dominated. Two rules fix it, and the no-split rule must come **first**
because the first matching condition wins:

- **1-D coordinates and everything under `/status/` are never split** — one contiguous, non-virtual
  chunk each (`UNSPLIT_NAMES`, `COORD_INIT_CHUNK`). These arrays are tiny; sharding them was pure
  overhead.
- **Everything else splits at `DATA_SPLIT_CYCLES = 4`.**

In production this took the tip from 23,434 shards to 5,942. Note the consequence for expiry: a shard
now spans four init times, so expiring one slot *rewrites* the shard rather than dropping it — the
object only disappears once all four have expired.

Config is persisted with `save_config()` at repo creation, so every later writer and reader inherits
it — set it **before** data is written, or a `rewrite_manifests()` migration is needed (and that
migration is itself currently blocked, see `docs/gc-streaming-error.md`).
`max_concurrent_manifest_fetches_during_commit` defaults to 1 and must be raised, or shards update
serially.

### Status arrays

Each group has a `status` subgroup with one `uint8` array per variable, dims
`(forecast_reference_time, forecast_period)` — one cell per source file. Flag vocabulary is shared
with `earthmover-public/ifs-hres-archive-2`, so don't invent new values: `0` valid, `100`
not_yet_populated, `101` unavailable.

`100` is the **fill value**, which is the whole point — an unwritten cell already reads
"not populated" without anything being stored, so an unwritten slot is self-describing. `mark_status`
writes `0` after each successful variable write; `expire_slot` writes `101` when a slot's source ages out. Being a subgroup, it does not appear in
`xr.open_zarr(store, group="surface")`.

### Expiry: three different things, often confused

1. **Data expiry** — `expire_before` / `expire_slot`, called at the end of every `ingest_cycle`.
   Deletes aged-out chunk prefixes from the **tip** with `store.delete_dir`, leaves the coordinate in
   place so the axis stays monotonic, and flags the slot `101` (unavailable). This is what keeps the
   repo from serving dangling references. It is a metadata operation and **does not depend on GC**.
2. **Snapshot expiry** — `expire_snapshots()` at a 7-day cutoff, now also configured server-side in
   Arraylake (`optimization_config.expiration_config`). Affects **history only**; it never touches
   the tip, so it does nothing about dangling slots.
3. **Garbage collection** — the only thing that actually reclaims bytes. Order is mandatory: expiry
   only marks snapshots skipped, nothing is freed until GC runs.

GC is currently **broken** against this repo's R2 bucket, from both the client library and
Arraylake's own job — see `docs/gc-streaming-error.md`. Until it is fixed storage grows monotonically;
watch the quota. Nothing else in the list is blocked by it.

**Commit granularity matters here.** `expire_before` commits per `(group, slot)`. A slot prefix
covers every lead, member and grid chunk of an array (~246k refs), so batching a whole aged-out tail
into one session builds a change set of hundreds of millions of deletions and dies on memory before
it can commit. Per-slot bounds the peak and makes a long catch-up resumable.

**Expiry commits run at 4 concurrent manifest fetches, not the saved 32**, and retry on
`StorageError` (`EXPIRE_COMMIT_FETCHES`). A `surface` slot rewrites ~50 large shards, and at 32 that
read truncates at random against R2 -- the same bug as GC, hitting an ordinary commit.

**Run whole-repo operations on Modal, not a laptop** — expiry, GC, `rewrite_manifests`,
`chunk_storage_stats`. Spawn on the *deployed* app (`modal.Function.from_name(...).spawn()`);
`modal run` is ephemeral and dies with the client well before these finish.

### Constraints that shape the code

- **Processes, not threads.** h5py holds a global lock, so `ProcessPoolExecutor` is required; a
  thread pool will not speed anything up. This is why `source_store()` and `registry()` are
  `@cache`d module-level functions — each worker process builds its own.
- **Bandwidth bound, not CPU bound.** The obspec block reader fetches ~8 MB blocks around the HDF5
  chunk B-tree, so a parse pulls ~26 MB of a 35 MB file. Tuning that block size down is the single
  biggest available speedup (see `docs/proposal.md`).
- **Level diagnostics are excluded by default** (`--include-levels` to opt in). A pressure-level file
  carries 47,520 chunk references — including all 21 would be ~119M refs/cycle, roughly 7x the
  surface data, and they index slowly until the reader block size is tuned.
- **Source files expire after ~31 days, whole cycles at a time.** Deletion is atomic per cycle, never
  partial, so a cycle prefix that exists is always complete (14,020 objects; 11,521 single-level).
- **There is no completion marker in the bucket.** Completeness is inferred from the object count,
  which is why `resolve_cycle` lists and counts rather than constructing keys. Files land
  T+6h15m..T+8h20m after the cycle time; the cron fires at T+9h.
- **Modal sizing is schedulability-limited, not throughput-limited.** `region="uk"` with 32 vCPU /
  32 GiB would not schedule at all. The functions request 8 vCPUs with a burst limit, run more worker
  processes than vCPUs (the work is IO-bound, so oversubscribing buys concurrent ranged GETs), and
  list `["uk", "eu"]` so thin London capacity degrades to slower rather than stalled.
- **xarray silently drops index coordinates on a region write** (`ds.drop_vars(ds.indexes)`), and CF
  time units are derived from whichever cycle seeded the array. Both bite this layout: hence
  `write_init_coord()` and `pin_time_encoding()`. Do not remove either — the failure mode is a
  coordinate that never advances, or values a later read misdecodes, both silent.

## MOGREPS-UK (`--model uk`) — dry-run only, not yet deployed

The same script virtualizes `s3://met-office-uk-ensemble-model-data` (`uk-ensemble/` prefix, same
filename convention) into `metoffice/mogreps-uk`. `MODELS` in the script holds everything that differs;
`use_model()` rebinds the module globals and mirrors the choice into `MOGREPS_MODEL` so spawned pool
workers pick the same bucket. G is the default and its behaviour is unchanged (`--plan` output and
`test_init_axis.py` reference counts identical before and after).

- **Hourly cycles**, ~780 in the ~32-day window; files land T+1h45m..T+2h40m (the registry page's
  "10-11 h" is stale). 14,330 objects per cycle, 11,804 single-level (the completeness gate).
- **Time-lagged ensemble, members change per cycle.** Each run has 3 members whose realization numbers
  rotate 0..35 every 12 h; the 18-member ensemble is the latest 6 cycles. Stored as a fixed `member`
  index plus `realization(forecast_reference_time, member)`, written per slot (`members_per_cycle`).
  Never make realization static for UK: `on_init_axis` would drop it and every slot would silently
  carry the seeding cycle's numbers. Unwritten rows hold -1 (`REALIZATION_FILL`), written explicitly by
  `ensure_capacity`, because the array's own fill is 0 — a real member number.
- **Projected grid**: 970x1042 Lambert azimuthal equal-area on `projection_y/x_coordinate`.
- **No default origin.** Seed with `--origin`; after that the origin is read from root attrs.
- `-PT15M` accumulations get their own `surface_PT15M` group (`WINDOW_RE` accepts minutes).
- `modal_app_uk.py` runs one hourly `tick` (max_containers=1): catch up every complete cycle via
  `pending_cycles`, then expire with the remaining budget, so ingest and expiry never commit
  concurrently. A backfill is `tick` with a long budget. `dry_run` measures per-cycle time on Modal
  without touching Arraylake.

```bash
uv run virtualize_met_office_mogreps_g.py --model uk --cycle 2026/11/12/T0300Z --plan
uv run virtualize_met_office_mogreps_g.py --model uk --cycle 2026/11/12/T0300Z --origin 2026/11/12/T0300Z --dry-run --leads 2
uv run test_init_axis.py --model uk
```

## Style

The script is deliberately dense and functional: frozen dataclasses (`SourceFile`, `Diagnostic`,
`Inspection`, `Placement`) carry state, small pure functions transform it, and `run()` is the only
place with side effects. Long lines are fine here. Match that when extending it.

`docs/proposal.md` records why the current design exists and what the planned next steps are (cycle
appends on a schedule, reader block-size tuning, level diagnostics) — read it before proposing
structural changes.
