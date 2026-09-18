#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "arraylake[obstore]>=1.2",
#     "icechunk>=2.2.2,<3",
#     "virtualizarr[hdf,icechunk]>=2.7",
#     "obstore",
#     "obspec-utils",
#     "xarray",
#     "numpy",
#     "zarr>=3",
# ]
# ///
"""Expire aged-out data and reclaim unreachable storage for metoffice/mogreps-g.

Three separate things get called "expiry"; this runs all of them in the order they depend on:

1. data expiry     -- slots whose source files have aged out of the Met Office bucket lose their
                      chunks (and with them their manifest shard), keep their coordinate, and are
                      flagged `unavailable` in the status arrays.
2. snapshot expiry -- prunes commit history older than `keep_history_days` so GC can reach it. The
                      root snapshot and the branch tip are never expired.
3. garbage collect -- deletes objects no longer reachable from any branch or tag. This reclaims the
                      bulk: a `--fresh` reset only moves the branch pointer, so an abandoned
                      layout's snapshots, manifests and transaction logs sit in the bucket until GC.

Dry run by default; nothing mutates without --apply. Importable so the Modal job and the CLI share
one implementation rather than drifting apart.

Run it from Modal, not a laptop. GC must stream every reachable manifest (tens of GB at this repo's
size) and a long-haul connection truncates mid-stream long before it finishes.

DO NOT apply while an ingest is writing. `gc_grace_hours` is a second line of defence -- objects
written more recently than that are never deleted regardless of reachability -- but the safe order
is still: pause ingest, reclaim, resume.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime, timedelta

ORG_REPO = "metoffice/mogreps-g"


def load_layout():
    """The ingest script carries the layout knowledge: slot arithmetic, status flags, data expiry."""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).parent / "virtualize_met_office_mogreps_g.py"
    spec = importlib.util.spec_from_file_location("mog", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules["mog"] = module
    spec.loader.exec_module(module)
    return module


def manifest_footprint(repo) -> tuple[int, int]:
    """Cheaper and far more reliable than chunk_storage_stats(), which walks every chunk ref."""
    files = repo.list_manifest_files(repo.lookup_branch("main"))
    return len(files), sum(f.size_bytes for f in files)


def run_housekeeping(
    repo,
    *,
    apply: bool = False,
    keep_history_days: int = 7,
    gc_grace_hours: int = 6,
    gc_concurrency: int = 500,
    gc_mem_mb: int = 512,
    skip_data_expiry: bool = False,
    skip_gc: bool = False,
    save_config: bool = False,
    rewrite: bool = False,
    commit_fetches: int = 32,
) -> None:
    mog = sys.modules.get("mog") or load_layout()
    now = datetime.now(UTC)
    print(f"housekeeping at {now:%Y-%m-%d %H:%M}Z  ({'APPLY' if apply else 'DRY RUN'})\n", flush=True)

    count, size = manifest_footprint(repo)
    snapshots = sum(1 for _ in repo.ancestry(branch="main"))
    print(f"before: {snapshots} snapshots on main, {count} manifest shards, {size / 1e9:.2f} GB reachable\n", flush=True)

    if save_config:
        # rewrite_manifests applies whatever splitting is *currently* configured, so the repo has to
        # adopt the new config before the migration, not after. Mutating the fetched config rather
        # than building a fresh one: a config merge replaces whole sections instead of extending them.
        print("0a. adopting the current manifest splitting config", flush=True)
        cfg = repo.config
        cfg.manifest = mog.manifest_config(commit_fetches=commit_fetches)
        repo = repo.reopen(config=cfg)
        if apply:
            repo.save_config()
            print("    saved; every later writer and reader inherits it\n", flush=True)
        else:
            print("    (dry run: not saved)\n", flush=True)

    if rewrite:
        print("0b. rewriting existing manifests under the new splitting", flush=True)
        if apply:
            snap = repo.rewrite_manifests(
                f"re-split manifests: {mog.DATA_SPLIT_CYCLES} init times per shard, coords unsplit",
                branch="main",
            )
            after_n, after_b = manifest_footprint(repo)
            print(f"    {snap}: {count} -> {after_n} shards, {size / 1e9:.2f} -> {after_b / 1e9:.2f} GB\n", flush=True)
            count, size = after_n, after_b
        else:
            print("    (dry run: rewrite_manifests has no dry-run mode, skipping)\n", flush=True)

    if not skip_data_expiry:
        oldest = mog.cycle_time(mog.available_cycles()[0])
        print(f"1. data expiry: oldest cycle still in the Met Office bucket is {oldest:%Y-%m-%d %H:%M}Z", flush=True)
        if apply:
            print(f"   expired {mog.expire_before(repo, oldest)} arrays whose source has aged out\n", flush=True)
        else:
            import numpy as np

            times = mog.decode_init_coord(repo.readonly_session("main"), "surface")
            cutoff = np.datetime64(oldest.replace(tzinfo=None), "ns")
            stale = [str(t)[:16] for t in times if not np.isnat(t) and t < cutoff]
            print(f"   would expire {len(stale)} slots: {stale or 'none -- nothing has aged out yet'}\n", flush=True)

    cutoff = now - timedelta(days=keep_history_days)
    print(f"2. snapshot expiry: older than {cutoff:%Y-%m-%d %H:%M}Z", flush=True)
    if apply:
        print(f"   expired {len(repo.expire_snapshots(cutoff))} snapshots from history\n", flush=True)
    else:
        # expire_snapshots has no dry-run mode, so report what it would consider instead of calling it
        old = [s for s in repo.ancestry(branch="main") if s.written_at < cutoff]
        print(f"   would consider {len(old)} snapshots older than the cutoff (tip and root are never expired)\n", flush=True)

    if skip_gc:
        print("3. garbage collect: skipped")
        return

    gc_cutoff = now - timedelta(hours=gc_grace_hours)
    print(f"3. garbage collect: unreachable AND older than {gc_cutoff:%Y-%m-%d %H:%M}Z", flush=True)
    print(f"   walking every reachable manifest, concurrency={gc_concurrency} -- this is the slow part", flush=True)
    summary = repo.garbage_collect(
        gc_cutoff,
        dry_run=not apply,
        max_concurrent_manifest_fetches=gc_concurrency,
        max_compressed_manifest_mem_bytes=gc_mem_mb * 1024 * 1024,
    )
    print(f"   {summary}\n", flush=True)

    if apply:
        count2, size2 = manifest_footprint(repo)
        print(f"after:  {count2} manifest shards, {size2 / 1e9:.2f} GB reachable", flush=True)
    else:
        print("nothing was deleted; rerun with apply=True once no ingest is writing", flush=True)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="actually delete; default is a dry run")
    parser.add_argument("--repo", default=ORG_REPO)
    parser.add_argument("--keep-history-days", type=int, default=7)
    parser.add_argument("--gc-grace-hours", type=int, default=6, help="never delete objects newer than this")
    parser.add_argument("--gc-concurrency", type=int, default=500, help="concurrent manifest fetches during GC")
    parser.add_argument("--gc-mem-mb", type=int, default=512)
    parser.add_argument("--skip-data-expiry", action="store_true")
    parser.add_argument("--skip-gc", action="store_true", help="expire only; skip the bulk manifest walk")
    parser.add_argument("--save-config", action="store_true", help="adopt the current manifest splitting config")
    parser.add_argument("--rewrite", action="store_true", help="re-split existing manifests (implies --save-config)")
    parser.add_argument("--commit-fetches", type=int, default=32, help="concurrent manifest fetches during a commit")
    args = parser.parse_args(argv)

    mog = load_layout()
    from arraylake import Client

    repo = Client(service_uri=mog.PROD_URI).get_repo(args.repo)
    print(f"{args.repo}\n", flush=True)
    run_housekeeping(
        repo,
        apply=args.apply,
        keep_history_days=args.keep_history_days,
        gc_grace_hours=args.gc_grace_hours,
        gc_concurrency=args.gc_concurrency,
        gc_mem_mb=args.gc_mem_mb,
        skip_data_expiry=args.skip_data_expiry,
        skip_gc=args.skip_gc,
        save_config=args.save_config or args.rewrite,
        rewrite=args.rewrite,
        commit_fetches=args.commit_fetches,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
