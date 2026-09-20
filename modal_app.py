"""Modal app that keeps metoffice/mogreps-g current.

Deployed into its own Modal environment (`mogreps-g`) with its own secret, so nothing here touches
the shared `arraylake-token` secret or the `main` environment:

    modal environment create mogreps-g
    modal secret create --env mogreps-g mogreps-g-ingest ARRAYLAKE_TOKEN="$ARRAYLAKE_TOKEN"
    modal deploy --env mogreps-g modal_app.py

One cycle at a time, in one container: h5py holds a lock so parallelism has to be processes, and
returning chunk manifests from fan-out workers would cross Modal's 2 MiB payload threshold and
round-trip through us-east, defeating the point of running in London.
"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import modal

SCRIPT = Path(__file__).parent / "virtualize_met_office_mogreps_g.py"
APP_NAME = "mogreps-g-virtual"
SECRET_NAME = "mogreps-g-ingest"  # project-scoped: the workspace's `arraylake-token` is shared
ORG, REPO = "metoffice", "mogreps-g"
HISTORY_DAYS = 7

# Wall-clock budget for one expiry run. Per-slot cost spans ~80 s (a two-array group) to over an
# hour (`surface`, 50 arrays), so a slot count cannot bound a run -- only elapsed time can. Two
# hours from a 00/06/12/18 start always finishes well before the next ingest at 03/09/15/21.
EXPIRE_BUDGET_SECONDS = 7200


def pep723_dependencies(path: Path) -> list[str]:
    """Read the inline script metadata so the image and the script cannot drift apart."""
    block = re.search(r"^# /// script$\n(.*?)^# ///$", path.read_text(), re.DOTALL | re.MULTILINE)
    if block is None:
        raise RuntimeError(f"no PEP 723 block in {path}")
    body = "\n".join(line[2:] if line.startswith("# ") else line[1:] for line in block[1].splitlines())
    return tomllib.loads(body)["dependencies"]


image = (
    modal.Image.debian_slim(python_version="3.12")
    .uv_pip_install(*pep723_dependencies(SCRIPT))
    .add_local_python_source("virtualize_met_office_mogreps_g", "housekeeping")
)

app = modal.App(APP_NAME, image=image)

# "uk" is measured at ~0.96 s/file against the bucket in eu-west-2 versus ~1.87 s in broad "eu", so
# it is both faster and (despite the 1.75x narrow-region multiplier) cheaper per cycle. It is listed
# first but not alone: uk capacity is thin, and a cron that cannot schedule is worse than a slower one.
COMMON = {
    "region": ["uk", "eu"],
    "cloud": "aws",
    "secrets": [modal.Secret.from_name(SECRET_NAME, required_keys=["ARRAYLAKE_TOKEN"])],
}

# In-region the network stops being the constraint and HDF5 decompression becomes it, so a cycle
# scales almost linearly with cores: roughly 11,521 x 0.96s / cores. cpu=(32, 64) schedules in ~20s
# against ["uk", "eu"] and lands a container that sees ~57 cores; it was only region="uk" *alone*
# that could not be scheduled at this size.
WORKERS = 64

# T+9h after each run time (18/00/06/12Z), which clears the observed T+6h15m..T+8h20m landing window
# with margin. `ingest_cycle` with no argument takes the newest cycle whose files have all landed, so
# the schedule and the completeness gate agree without the cron naming cycles itself.
#
# Set this back to None to pause, e.g. while a backfill is still walking up to the present: the cron
# ingests the *newest* cycle, so running it alongside a backfill interleaves a high slot among the low
# ones the backfill is still filling. Whenever it has been paused, ingest the skipped cycles before
# re-enabling -- the axis is append-only, so a slot jumped over stays empty rather than being
# revisited. (Was paused 2026-09-14..09-18 for exactly that reason.)
INGEST_SCHEDULE = modal.Cron("0 3,9,15,21 * * *", timezone="UTC")


@app.function(
    schedule=INGEST_SCHEDULE,
    # Billing takes max(request, actual usage), and a cycle only consumes ~11,400 core-seconds
    # (~9.4 cores averaged over its wall clock) because parsing is substantially network wait.
    # Requesting 32 therefore paid for ~3.4x the CPU actually used. Request small, burst to the limit.
    cpu=(8, 64),
    memory=(16384, 65536),
    timeout=3600,
    retries=modal.Retries(max_retries=2, backoff_coefficient=1.0, initial_delay=30.0),
    max_containers=1,  # serialize commits to main
    **COMMON,
)
def ingest_cycle(cycle: str | None = None, fresh: bool = False) -> str:
    """Ingest one cycle. Defaults to the newest cycle whose files have all landed.

    `fresh` resets main to the root-attributes snapshot first, keeping the archive origin but dropping
    every array. Needed only to recover from a repo seeded with truncated data, since the shared
    coordinates take their shape from whichever cycle created them.
    """
    import virtualize_met_office_mogreps_g as mog

    args = mog.parse_args(
        [
            *(["--cycle", cycle] if cycle else []),
            *(["--fresh"] if fresh else []),
            "--org", ORG, "--repo", REPO, "--workers", str(WORKERS),
        ]
    )
    mog.run(args)
    return cycle or "latest"


@app.function(
    # Three hours after each ingest fire, landing in the middle of the ~5.5 h gap between them.
    schedule=modal.Cron("0 0,6,12,18 * * *", timezone="UTC"),
    cpu=(4, 16),
    memory=(16384, 65536),
    timeout=10800,
    # No retries on purpose. Expiry is idempotent and resumable -- `already_expired` skips finished
    # slots -- so the next scheduled run picks up for free. A retry would only re-enter a job that ran
    # out of budget and get killed the same way.
    max_containers=1,
    **COMMON,
)
def expire_aged_slots(budget_seconds: float = EXPIRE_BUDGET_SECONDS) -> int:
    """Delete chunk references whose Met Office source has aged out of the bucket.

    The init axis is append-only -- `slot_of` has no modulo -- so nothing ever revisits an old slot.
    Every cycle adds one at the top and strands one at the bottom whose source has been deleted; left
    alone the tip advertises virtual references that 404.

    Deliberately NOT part of `ingest_cycle`. Expiring one slot of `surface` rewrites ~50 manifest
    shards and takes over an hour, while a two-array group takes ~80 s. Bolted onto an ingest with a
    1 h timeout and two retries, that tail blew the timeout and re-ran the whole 27-minute ingest.
    Separate function, own budget, no retries.

    This is not icechunk garbage collection and does not wait on it: `expire_slot` deletes chunk
    prefixes from the tip, a metadata operation. It makes the repo honest -- expired slots read as
    fill value and are flagged 101 -- while reclaiming the bytes stays GC's job.
    """
    from arraylake import Client

    import virtualize_met_office_mogreps_g as mog

    repo = Client(service_uri=mog.PROD_URI).get_repo(f"{ORG}/{REPO}")
    oldest = mog.available_cycles()[0]
    freed = mog.expire_before(repo, mog.cycle_time(oldest), budget_seconds=budget_seconds)
    print(f"expiry: oldest surviving source {oldest}, freed {freed} arrays", flush=True)
    return freed


@app.function(
    schedule=modal.Cron("0 12 * * 0", timezone="UTC"),  # Sundays, deliberately between ingest slots
    timeout=14400,
    # icechunk 2.2.2 fixes "GC deadlock on hosts with few CPUs"; this ran at cpu=(4, 16) and hung.
    # Ask for enough cores that the fix is not being leaned on, and enough memory for the manifest walk.
    cpu=(16, 32),
    memory=(32768, 65536),
    **COMMON,
)
def housekeeping(
    apply: bool = False,
    gc_concurrency: int = 500,
    keep_history_days: int = HISTORY_DAYS,
    skip_gc: bool = False,
    skip_data_expiry: bool = False,
    rewrite: bool = False,
    commit_fetches: int = 32,
) -> None:
    """Expire aged-out data and reclaim unreachable storage.

    Runs here rather than from a laptop because GC has to stream every reachable manifest -- tens of
    GB at this repo's size -- and a long-haul connection truncates mid-stream well before it
    finishes. Defaults to a dry run; the scheduled invocation only reports.

    Logic lives in housekeeping.py so the CLI and this job cannot drift apart. An earlier version
    duplicated it here and honoured `dry_run` for garbage collection only, while snapshot expiry and
    data expiry mutated regardless -- a "dry run" that wrote.
    """
    from arraylake import Client

    import housekeeping as hk
    import virtualize_met_office_mogreps_g as mog

    repo = Client(service_uri=mog.PROD_URI).get_repo(f"{ORG}/{REPO}")
    hk.run_housekeeping(
        repo,
        apply=apply,
        keep_history_days=keep_history_days,
        gc_concurrency=gc_concurrency,
        skip_gc=skip_gc,
        skip_data_expiry=skip_data_expiry,
        save_config=rewrite,
        rewrite=rewrite,
        commit_fetches=commit_fetches,
    )


def _throughput(region_label: str) -> dict:
    """Parse a few files and report throughput. No Arraylake, so it works before the VCAP exists."""
    import time

    import virtualize_met_office_mogreps_g as mog

    cycles = mog.available_cycles()
    diagnostics = mog.select(mog.list_cycle(cycles[-1]), [], False, 1)
    keys = [f.key for f in diagnostics[0].files[:8]]

    started = time.perf_counter()
    inspection = mog.inspect_first(keys[0])
    first = time.perf_counter() - started

    started = time.perf_counter()
    for key in keys[1:]:
        mog.parse_one((key, inspection.loadable))
    per_file = (time.perf_counter() - started) / (len(keys) - 1)

    result = {
        "region": region_label,
        "cycles_visible": len(cycles),
        "newest": cycles[-1],
        "first_parse_s": round(first, 2),
        "per_file_s": round(per_file, 2),
        "projected_cycle_min": round(per_file * mog.SINGLE_LEVEL_FILES / 64 / 60, 1),
    }
    print(result, flush=True)
    return result


@app.function(timeout=1800, cpu=(32, 64), memory=(32768, 65536), region=["uk", "eu"], cloud="aws")
def profile(limit: int = 2) -> None:
    """Phase breakdown against a throwaway local repo, so it never contends for the real branch.

    Answers the question the per-variable timing cannot: how much of a cycle is parsing (scales with
    workers), how much is the single-threaded xr.concat in the driver, and how much is the commit.
    """
    import tempfile

    import virtualize_met_office_mogreps_g as mog

    with tempfile.TemporaryDirectory() as tmp:
        mog.run(mog.parse_args(
            ["--dry-run", "--dry-run-path", tmp, "--limit", str(limit), "--workers", str(WORKERS)]
        ))


# Two pinned variants so `region="uk"` is measured rather than assumed. Modal prices narrow regions
# (uk) at 1.75x and broad ones (eu) at 1.15x, so this comparison is a real cost decision.
@app.function(timeout=900, cpu=(8, 16), region="uk", cloud="aws")
def check() -> dict:
    return _throughput("uk")


@app.function(timeout=900, cpu=(8, 16), region="eu", cloud="aws")
def check_eu() -> dict:
    return _throughput("eu")


@app.function(timeout=86400, cpu=(1, 2), memory=(2048, 4096), **COMMON)
def backfill(start: str | None = None, count: int = 200) -> None:
    """Walk cycles oldest to newest, one `ingest_cycle` container each.

    Runs server-side, not as a local entrypoint: an ephemeral `modal run` is tied to its client, and
    a disconnect stops the app about 15 minutes later. A multi-hour backfill must not depend on a
    laptop staying awake. This driver itself is tiny; the work happens in `ingest_cycle`.

    Safe to re-invoke: every cycle resumes from its own commit metadata, so cycles already finished
    cost one listing each and cycles half-done pick up where they stopped.
    """
    import virtualize_met_office_mogreps_g as mog

    cycles = mog.available_cycles()
    # Oldest first from the archive origin, so slots fill in ascending order and the init axis reads
    # in time order throughout the run.
    start = start or mog.ORIGIN_CYCLE
    window = [c for c in cycles if mog.cycle_index(c) >= mog.cycle_index(start)][:count]
    print(f"backfilling {len(window)} cycles: {window[0]} -> {window[-1]}", flush=True)
    failed = []
    for i, cycle in enumerate(window, 1):
        print(f"[{i}/{len(window)}] {cycle}", flush=True)
        try:
            ingest_cycle.remote(cycle)
        except Exception as exc:  # noqa: BLE001 - one bad cycle must not end the run
            failed.append(cycle)
            print(f"    FAILED {cycle}: {type(exc).__name__}: {str(exc).splitlines()[0][:200]}", flush=True)
    if failed:
        print(f"finished with {len(failed)} failed cycles: {failed}", flush=True)


@app.local_entrypoint()
def start_backfill(start: str | None = None, count: int = 200) -> None:
    """Kick off the server-side backfill and return, so the terminal can be closed.

    Looks the function up on the *deployed* app rather than calling `backfill.spawn()` directly:
    a local entrypoint runs inside an ephemeral app, and anything spawned there dies when that app
    stops seconds later. Requires `modal deploy` first.
    """
    fn = modal.Function.from_name(APP_NAME, "backfill")
    call = fn.spawn(start=start, count=count)
    print(f"backfill running on the deployed app as {call.object_id}")
    print(f"follow it with: modal app logs {APP_NAME} --env mogreps-g")
