"""Modal app that keeps metoffice/mogreps-uk current. NOT YET DEPLOYED -- dry-run only until approved.

The MOGREPS-UK twin of modal_app.py, in its own Modal environment and with its own secret:

    modal environment create mogreps-uk
    modal secret create --env mogreps-uk mogreps-uk-ingest ARRAYLAKE_TOKEN="$ARRAYLAKE_TOKEN"
    modal deploy --env mogreps-uk modal_app_uk.py

Shape differs from the G app on purpose. MOGREPS-UK runs hourly, so instead of separate ingest and
expiry crons that can commit to `main` at the same moment and conflict, one hourly `tick` does both in
a single container (max_containers=1): first catch up every complete cycle not yet committed, oldest
first, then spend what is left of the hour on expiry. A missed or failed hour is simply picked up by
the next tick, so the function needs no retries -- and a backfill is the same function with a long
budget, which keeps it serialized with the cron for free.
"""

from __future__ import annotations

import re
import time
import tomllib
from pathlib import Path

import modal

SCRIPT = Path(__file__).parent / "virtualize_met_office_mogreps_g.py"
APP_NAME = "mogreps-uk-virtual"
ENV_NAME = "mogreps-uk"
SECRET_NAME = "mogreps-uk-ingest"  # project-scoped: the workspace's `arraylake-token` is shared
ORG, REPO = "metoffice", "mogreps-uk"
HISTORY_DAYS = 7

# One hourly tick must finish before the next fires. Files land T+1h45m..T+2h40m, so in steady state a
# tick ingests one ~3 GB-of-HDF5-headers cycle and expires one slot per group.
TICK_BUDGET_SECONDS = 50 * 60
# Modal's ceiling. A backfill spawns `tick` with this budget and re-spawns until it is caught up.
BACKFILL_BUDGET_SECONDS = 23 * 3600
WORKERS = 64

# The Modal workspace allows 5 scheduled functions and they are all taken (3 by the G app, 2 by other
# projects), so the first deploy had to go out with no schedules. The backfill does not need one --
# it is a spawned `tick` with a 23 h budget -- but steady state does. Set these back to their crons
# once a slot is freed:
#   TICK_SCHEDULE = modal.Cron("50 * * * *", timezone="UTC")
#   HOUSEKEEPING_SCHEDULE = modal.Cron("20 12 * * 0", timezone="UTC")  # optional: report-only today
TICK_SCHEDULE = None
HOUSEKEEPING_SCHEDULE = None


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
    # Spawned pool workers re-import the script and read the model from here; so does housekeeping.py.
    .env({"MOGREPS_MODEL": "uk"})
    .add_local_python_source("virtualize_met_office_mogreps_g", "housekeeping")
)

app = modal.App(APP_NAME, image=image)

# Same reasoning as the G app: the bucket is in eu-west-2, uk capacity is thin, eu is the fallback.
COMMON = {
    "region": ["uk", "eu"],
    "cloud": "aws",
    "secrets": [modal.Secret.from_name(SECRET_NAME, required_keys=["ARRAYLAKE_TOKEN"])],
}


def _ingest_args(cycle: str, origin: str | None = None) -> list[str]:
    return [
        "--model", "uk", "--cycle", cycle, *(["--origin", origin] if origin else []),
        "--org", ORG, "--repo", REPO, "--workers", str(WORKERS),
    ]


@app.function(
    schedule=TICK_SCHEDULE,
    cpu=(8, 64),
    memory=(16384, 65536),
    timeout=24 * 3600,  # the budget, not the timeout, bounds a scheduled tick; this is for backfills
    max_containers=1,  # serialize every commit to main: ingest and expiry never race
    **COMMON,
)
def tick(origin: str | None = None, budget_seconds: float = TICK_BUDGET_SECONDS) -> dict:
    """Ingest every complete cycle not yet committed, oldest first, then expire aged-out slots.

    `origin` seeds an empty repo: that cycle becomes slot 0 forever (pinned in root attrs), so pick one
    with a few hours of margin before it ages out of the bucket. Ignored once the repo has data.
    """
    from arraylake import Client

    import virtualize_met_office_mogreps_g as mog

    mog.use_model("uk")
    started = time.monotonic()
    ingested = []
    if origin:
        mog.run(mog.parse_args(_ingest_args(origin, origin)))  # no-op if already committed
        ingested.append(origin)
    repo = Client(service_uri=mog.PROD_URI).get_repo(f"{ORG}/{REPO}")
    for cycle in mog.pending_cycles(repo):
        # Check before starting a cycle, never mid-cycle: a cycle is one commit, so abandoning it
        # halfway throws the work away. The next tick resumes from the commit metadata.
        if time.monotonic() - started > budget_seconds:
            print(f"budget spent; {cycle} and later left for the next tick", flush=True)
            break
        mog.run(mog.parse_args(_ingest_args(cycle)))
        ingested.append(cycle)

    remaining = budget_seconds - (time.monotonic() - started)
    freed = 0
    if remaining > 60:
        oldest = mog.available_cycles()[0]
        freed = mog.expire_before(repo, mog.cycle_time(oldest), budget_seconds=remaining)
    result = {"ingested": ingested, "expired_arrays": freed, "minutes": round((time.monotonic() - started) / 60, 1)}
    print(result, flush=True)
    return result


@app.function(
    schedule=HOUSEKEEPING_SCHEDULE,  # Sundays when enabled; ticks queue behind it, not alongside
    timeout=14400,
    cpu=(16, 32),
    memory=(32768, 65536),
    **COMMON,
)
def housekeeping(
    apply: bool = False,
    gc_concurrency: int = 500,
    keep_history_days: int = HISTORY_DAYS,
    skip_gc: bool = False,
    skip_data_expiry: bool = True,  # `tick` owns data expiry here
) -> None:
    """Snapshot expiry and GC, report-only by default. GC is currently broken; see docs/gc-streaming-error.md."""
    from arraylake import Client

    import housekeeping as hk
    import virtualize_met_office_mogreps_g as mog

    mog.use_model("uk")
    repo = Client(service_uri=mog.PROD_URI).get_repo(f"{ORG}/{REPO}")
    hk.run_housekeeping(
        repo,
        apply=apply,
        keep_history_days=keep_history_days,
        gc_concurrency=gc_concurrency,
        skip_gc=skip_gc,
        skip_data_expiry=skip_data_expiry,
        save_config=False,
        rewrite=False,
        commit_fetches=32,
    )


@app.function(timeout=1800, cpu=(16, 32), memory=(16384, 32768), region=["uk", "eu"], cloud="aws")
def dry_run(cycles: int = 3, leads: int | None = None, limit: int | None = None) -> None:
    """Ingest the newest few complete cycles into a throwaway local repo. Touches no Arraylake state.

    The pre-deploy check: proves the image, the region and the per-cycle timing on Modal hardware,
    which is the number that decides whether an hourly tick fits its budget.
    """
    import tempfile

    import virtualize_met_office_mogreps_g as mog

    mog.use_model("uk")
    complete = [c for c in mog.available_cycles()[-(cycles + 4):] if mog.single_level_count(mog.list_cycle(c)) == mog.SINGLE_LEVEL_FILES]
    chosen = complete[-cycles:]
    with tempfile.TemporaryDirectory() as tmp:
        for cycle in chosen:
            started = time.monotonic()
            mog.run(mog.parse_args([
                "--model", "uk", "--cycle", cycle, "--origin", chosen[0], "--dry-run", "--dry-run-path", tmp,
                "--workers", str(WORKERS), *(["--leads", str(leads)] if leads else []), *(["--limit", str(limit)] if limit else []),
            ]))
            print(f"{cycle}: {(time.monotonic() - started) / 60:.1f} min", flush=True)


@app.local_entrypoint()
def start_backfill(origin: str) -> None:
    """Seed the repo at `origin` and catch up to the present, on the *deployed* app. Requires `modal deploy` first.

    A full window is ~780 cycles, more than one 23 h budget at the measured per-cycle time; re-run
    this (origin is ignored once seeded) until a tick reports nothing left, then the cron carries on.
    """
    fn = modal.Function.from_name(APP_NAME, "tick", environment_name=ENV_NAME)
    call = fn.spawn(origin=origin, budget_seconds=BACKFILL_BUDGET_SECONDS)
    print(f"backfill running on the deployed app as {call.object_id}")
    print(f"follow it with: modal app logs {APP_NAME} --env {ENV_NAME}")
