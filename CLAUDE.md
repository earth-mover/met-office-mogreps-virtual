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

# several cycles in sequence, to exercise the ring buffer (needs a persistent dry-run repo)
uv run virtualize_met_office_mogreps_g.py --cycle 2026/09/12/T0600Z --dry-run --dry-run-path /tmp/ring ...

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

5. **Commit** (`write_variable`) — one Icechunk commit per variable, into that cycle's ring slot.
   Resume is per cycle, not per array: `written_for_cycle` walks ancestry from the tip reading commit
   metadata (`{"cycle", "group", "variable", "slot"}`) until the cycle changes. Modal retries re-run
   the whole input, so a half-finished cycle must resume rather than restart.

### The ring buffer

`forecast_reference_time` is a fixed-size ring of `RING = 120` slots (30 days), not a growing axis.
Cycle *k* occupies slot `(cycle_index(k) - origin) % RING`, where `origin` is pinned in root attrs at
repo creation, so the mapping is reproducible and independent of ingest order.

- **Ring size is deliberately below the ~124-cycle source retention.** A slot is overwritten about a
  day before the Met Office deletes the files it pointed at. Sizing it at 124 would race the deletion
  and leave the oldest slot dangling. Do not "fix" 120 up to 124.
- **Writes use `region=`, never `append_dim`.** virtualizarr appends loadable coordinates too, so with
  `append_dim` each of the 50 variables in a group would append again to `forecast_reference_time`.
  A region write is idempotent. `on_init_axis()` drops static coords first, because a region write
  rejects variables sharing no dimension with the region.
- **`grow_to_slot`** resizes the whole group while the ring is still filling, so backfill is just
  sequential slot filling; the coordinate stays sorted until the first wrap. After a wrap it is
  **unsorted** — consumers need `ds.sortby("forecast_reference_time")` for range slicing.
- Rejected alternative: `Session.shift_array`. It re-keys every reference in the array, so dropping
  the oldest cycle would cost ~2B rewrites per ingest. Manifest splitting does not help it.

### Manifest splitting

`manifest_config()` splits manifests one shard per init time per array (`split_sizes` is in *chunks*;
the init axis is chunked 1). Without it a single array's manifest spans the whole ring (~25M refs,
~450 MB) and every write rewrites all of it. It is persisted with `save_config()` at repo creation,
so every later writer and reader inherits it — set it **before** data is written, or a
`rewrite_manifests()` migration is needed. `max_concurrent_manifest_fetches_during_commit` defaults
to 1 and must be raised, or ~120 shards update serially.

### Status arrays

Each group has a `status` subgroup with one `uint8` array per variable, dims
`(forecast_reference_time, forecast_period)` — one cell per source file. Flag vocabulary is shared
with `earthmover-public/ifs-hres-archive-2`, so don't invent new values: `0` valid, `100`
not_yet_populated, `101` unavailable.

`100` is the **fill value**, which is the whole point — an unwritten cell already reads
"not populated" without anything being stored, so an empty ring slot is self-describing. `mark_status`
writes `0` after each successful variable write; `flag_expired_slots` in `modal_app.py` writes `101`
when a slot's source ages out. Being a subgroup, it does not appear in
`xr.open_zarr(store, group="surface")`.

### Expiry: two different things

- **Data expiry** is the ring. The tip never references a deleted file.
- **History expiry** is `housekeeping()` in `modal_app.py`: `expire_snapshots()` then
  `garbage_collect()` at a 7-day cutoff. Order is mandatory — expire only marks snapshots skipped;
  nothing is reclaimed until GC runs. History past the source TTL is not just stale, it is
  unreadable, since every virtual chunk in it 404s.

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
  time units are derived from whichever cycle seeded the array. Both bite the ring: hence
  `write_init_coord()` and `pin_time_encoding()`. Do not remove either — the failure mode is a
  coordinate that never advances, or values a later read misdecodes, both silent.

## Style

The script is deliberately dense and functional: frozen dataclasses (`SourceFile`, `Diagnostic`,
`Inspection`, `Placement`) carry state, small pure functions transform it, and `run()` is the only
place with side effects. Long lines are fine here. Match that when extending it.

`docs/proposal.md` records why the current design exists and what the planned next steps are (cycle
appends on a schedule, reader block-size tuning, level diagnostics) — read it before proposing
structural changes.
