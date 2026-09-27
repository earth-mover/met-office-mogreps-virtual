# Concurrent object fetches truncate on metoffice/mogreps-g

**Status:** reproducible on icechunk 2.2.0 and 2.2.2, from the client library and from Arraylake's
own server-side job, as of 2026-09-18.
**Impact:** every whole-repo maintenance operation is unavailable. Nothing unreachable can be
reclaimed, and the repo cannot be migrated to a different manifest-splitting layout.

This started as "GC is broken", but three unrelated entry points fail identically, so the fault is
in the shared concurrent manifest-fetch path rather than in any one operation:

| operation | where it dies | survives at low concurrency? |
| --- | --- | --- |
| `Repository.garbage_collect()` | `icechunk::ops::gc::find_retained` | **no** |
| `Repository.rewrite_manifests()` | `icechunk::session::do_rewrite_manifests` | **yes, at 4** |
| `Repository.chunk_storage_stats()` | `icechunk::asset_manager::fetch_manifest` | not retried |

All three raise the same error while fetching a 3.2-3.9 MB manifest:

```
icechunk.StorageError: repository error I/O error: I/O error: streaming error:
  error reading a body from connection: end of file before message length reached

context:
   0: icechunk::asset_manager::fetch_manifest
           with manifest_id=00GD6BJH31H43F55PE7G manifest_size=3731537
   1: icechunk::ops::gc::find_retained
             at icechunk/src/ops/gc.rs:260
```

The message is a truncated HTTP response body: the connection ended before the declared
content length was read.

## What has been ruled out

### Concurrency is most of it, but not all of it

Lowering concurrency fixes the write-side walk and not the read-side one:

- `rewrite_manifests` died within minutes at `max_concurrent_manifest_fetches_during_commit=32`
  and **completed** at 4, re-splitting 23,434 shards into 5,942.
- `garbage_collect` fails at 500, at 32, and at 4. At 4 the error changes from a truncated body to
  a total stall: `minimum throughput was specified at 1 B/s, but throughput of 0 B/s was observed`.

So GC is doing something the others are not -- plausibly the bucket-wide object listing it needs in
order to find deletion candidates, on top of the manifest walk.

### Compounding

GC's work grows with total objects in the bucket, reachable or not, and GC is the only thing that
removes the unreachable ones. Re-splitting the manifests made the immediate situation worse: the
23,434 pre-rewrite shards are now unreachable but still resident, so there are ~29,000 manifest
objects where there were ~23,000. Garbage can only accumulate while this is broken.

| hypothesis | test | result |
| --- | --- | --- |
| client network quality | ran from a laptop and from Modal in-datacenter | fails identically in both |
| connection-pool saturation | `max_concurrent_manifest_fetches` 500, then 32 | fails at both |
| a specific corrupt manifest | failing id differs every run (4 distinct ids so far) | not one bad object |
| manifest genuinely truncated in the bucket | `inspect_manifest()` on a failing id | **fetches fine individually** |
| the GC-deadlock bug fixed in 2.2.2 | upgraded 2.2.0 -> 2.2.2, raised cpu (4,16) -> (16,32) | fails identically |
| too few CPUs | `cpu=(16, 32)`, 32-64 GiB | fails identically |
| concurrency alone | `gc_concurrency=4` on 2.2.2 | still fails, as a stall rather than a truncation |

So it is not the network, not concurrency, not corruption, and not the 2.2.2 deadlock fix. It
reproduces only under GC's bulk walk: the same objects read cleanly one at a time.

## Repo shape, in case scale is the trigger

At the time of failure: 131 snapshots on `main`, **23,434 manifest shards, 30.32 GB, 2.1 billion
chunk references**. The distribution is bimodal -- roughly 10,300 shards at ~246k refs / 3.3-3.9 MB,
and roughly 13,100 holding a single reference. Every failure so far has been on one of the large
shards (3.25-3.87 MB).

Nearly every reference is virtual, pointing into `s3://met-office-global-ensemble-model-data/`.

## Possibly relevant: the bucket is R2

Repo storage is an Earthmover-managed **Cloudflare R2** bucket (`s3-compatible` platform,
`endpoint_url` `*.r2.cloudflarestorage.com`), not AWS S3.

The 2.2.1 notes include *"GC: list object-id prefixes concurrently on S3"* and *"GC: split
object-id listings on GCS too"*. If those paths are selected per-backend, R2 may be taking a path
neither was tuned for -- or R2 may simply truncate bodies under the concurrent multi-MB fetch
pattern GC uses, in a way single fetches never expose.

## What still works

Single-object and write-side operations are healthy. Ingest committed 127 cycles of ~16.6M
references each without trouble, `list_manifest_files` over all 23,434 shards returns fine, and
`inspect_manifest()` on any individual failing id succeeds. Only the concurrent bulk read fails.

One more data point: a large expiry commit -- one that had to rewrite ~810 shards -- ran 35+ minutes
with no progress and no commit on `cpu=(4, 16)` under 2.2.0. That one may be the deadlock 2.2.2
fixed; it was killed rather than diagnosed and has not been retried.

## Why this matters beyond housekeeping

`rewrite_manifests` is the documented way to migrate a repo to a new splitting configuration. With
it unavailable, a repo that was built with the wrong splitting cannot be repaired in place -- the
only routes left are waiting for the rolling retention window to age every slot out, or rebuilding
the archive from source. That turns a tuning mistake into either a month of degraded operation or a
full re-ingest.

## The server-side path fails too

Arraylake's own maintenance flow was enabled on the repo and ran on **2026-09-18**. It fails in the
same phase, so the fault is in icechunk against this bucket and not in how we were calling it.

| | |
| --- | --- |
| job | `garbage_collect_icechunk_repository` on `jobroni.worker.server-primary` |
| image | `abd130133`, icechunk 2.2.2 |
| host | `c6g.8xlarge`, 32 vCPU, us-east-1 (cross-region to R2) |
| attempts | 16:43:12, 16:47:15, 16:53:15, 17:06:45 UTC -- all failed, 4-13 min each, then gave up |

Snapshot expiry immediately before it, at 16:36:42, started and finished inside the same second.

```
icechunk.StorageError: repository error I/O error: I/O error: streaming error:
  error reading a body from connection: Connection reset by peer (os error 104)

context:
   0: icechunk::asset_manager::fetch_snapshot
           with snapshot_id=BAD4446K1WXDKRY77Y8G
             at icechunk/src/asset_manager.rs:1470
   1: icechunk::ops::gc::find_retained
             at icechunk/src/ops/gc.rs:273
```

raised out of `arraylake_api/jobs_v2/gc.py:219` -> `Repository.garbage_collect_async`.

Two things are new here, and both widen the bug rather than narrow it:

- **It is a snapshot, not a manifest.** Every client-side failure died in `fetch_manifest` on a
  3-4 MB object, which made "R2 truncates large bodies" a plausible story. `fetch_snapshot` blows up
  the same way, so size of the object is not the trigger -- the concurrent bulk read is.
- **The transport error is now an explicit RST** (`Connection reset by peer`) rather than a silently
  short body (`end of file before message length reached`). Same phase, same walk, two different
  ways for the connection to die under it.

Each of the four attempts died on a **different** snapshot -- `TVBN1PH84P3CF7JDYSNG`,
`SCVNEWZ4R2VXD4F16JTG`, `6MJK6N0Y8D1NF16C5VBG`, `BAD4446K1WXDKRY77Y8G` -- which rules out a single
bad object from the server side as well as the client side.

For the record, these four attempts were the *only* GC runs anywhere on the platform in the
surrounding two days, so there is no contemporaneous success on another bucket to compare against.
The nearest signal is 2026-09-13, when ~50 repos across several orgs abandoned GC with
`exceeded its time budget` -- a different failure, but not a picture of a healthy subsystem.

## Ordinary commits hit it too (2026-09-27)

The scheduled `expire_aged_slots` job died at 00:39 UTC in `session.commit`, expiring `surface` slot 46
-- not GC, not a rewrite, an ordinary commit:

```
icechunk.StorageError: session error: I/O error: I/O error: streaming error:
  error reading a body from connection: end of file before message length reached

context:
   0: icechunk::asset_manager::fetch_manifest
           with manifest_id=MHG0KHVARJMRZEQVBVD0 manifest_size=7469615
   1: icechunk::session::commit_inner
           with expire surface slot 46 (50 arrays) ... max_concurrent_nodes=4
```

The commit rewrites ~50 shards of ~7.5 MB (four init times per shard since the re-split) at the
saved `max_concurrent_manifest_fetches_during_commit=32`. It is intermittent: the four `surface`
slots before it committed cleanly from the same job. `expire_before` now commits at 4 concurrent
fetches and retries a failed commit up to 3 times; ingest still uses the saved 32.

## Where that leaves it

Both entry points are exhausted: the client library and the platform's own job fail identically, on
the same walk, against the same bucket. This needs an icechunk fix, so the next step is an upstream
issue with the evidence above rather than another tuning attempt on our side.

Nothing about this blocks ingest or reads. What it blocks is reclaiming storage, so the bucket grows
monotonically until it is fixed -- the quota is the thing to watch.

## Reproducing

```
uv run housekeeping.py --skip-data-expiry          # dry-run GC, from anywhere
modal run --env mogreps-g modal_app.py::housekeeping --skip-data-expiry   # same, in-datacenter
```

Both reach step 3 and raise the error above within a few minutes.
