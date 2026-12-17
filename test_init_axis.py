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
"""Ingest three consecutive cycles and assert the init axis behaves.

The property that matters: forecast_reference_time is pre-populated across the whole window, sorted,
and stays sorted regardless of ingest order. The ring buffer this replaced failed exactly here.

    uv run test_init_axis.py              # MOGREPS-G, 6-hourly
    uv run test_init_axis.py --model uk   # MOGREPS-UK, hourly, realization varies per cycle
"""

import argparse
import importlib.util
import shutil
import sys
import tempfile
from pathlib import Path

import numpy as np
import xarray as xr

REPO = Path(__file__).parent
spec = importlib.util.spec_from_file_location("mog", REPO / "virtualize_met_office_mogreps_g.py")
mog = importlib.util.module_from_spec(spec)
sys.modules["mog"] = mog
spec.loader.exec_module(mog)

GROUP, VAR = "surface", "CAPE_mixed_layer_lowest_500m"
HORIZON = 40

# The window is normally derived from wall-clock (`now + horizon`), which makes "does this cycle land
# past the window?" depend on what time the test runs. Pin it instead: three pre-populated slots and
# four cycles, so the last one must grow the axis. Production hit exactly this at slot 129 and failed,
# because the array was only grown after the region write that needed the extra slot.
PRE_POPULATED = 3

# Slot 2 is deliberately skipped. That leaves an un-ingested slot inside the pre-populated window to
# assert the fill-value behaviour against, while slot 3 still lands past the window and forces growth
# -- and it exercises writing a later slot while an earlier one is still empty, which is what happens
# whenever a cycle is missing or a retry runs out of order.
SKIP = 2

# Derived from the bucket rather than hardcoded: the Met Office drops cycles after ~31 days, so any
# fixed date here stops existing within a month. Taken from the *newest* end rather than the oldest --
# the oldest edge is actively being deleted, so a run can start with cycles that vanish underneath it.
# One cycle back from the newest, since the very newest may still be landing.
_available = None


def pick_cycles(mog, n: int = 3) -> list[str]:
    global _available
    _available = _available or mog.available_cycles()
    # Hourly UK cycles take ~1 h to land and arrive ~1 h apart, so the newest two or three prefixes are
    # usually still partial; back off far enough that all n are complete.
    landing = 1 if mog.MODEL.cycle_hours >= 6 else 4
    start = _available[-(n + landing)]
    origin = mog.cycle_index(start)
    want = [mog.cycle_at(origin, i).strftime("%Y/%m/%d/T%H%MZ") for i in range(n)]
    missing = [c for c in want if c not in _available]
    if missing:
        raise SystemExit(f"bucket is missing {missing}; cannot run a consecutive-cycle test")
    mog.ORIGIN_CYCLE = start  # the seeding guard requires the first ingest to be the origin
    return want


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", choices=sorted(mog.MODELS), default="g")
    model = parser.parse_args().model
    mog.use_model(model)
    step = mog.MODEL.cycle_hours
    member, y, x = mog.MEMBER_DIM, mog.Y_DIM, mog.X_DIM
    cycles = pick_cycles(mog, 4)
    mog.window_slots = lambda origin, horizon_hours: PRE_POPULATED
    path = tempfile.mkdtemp(prefix="init-axis-")
    print(f"dry-run repo at {path}, origin {mog.ORIGIN_CYCLE}\n", flush=True)
    try:
        for i, cycle in enumerate(cycles):
            if i == SKIP:
                print(f"(skipping {cycle} to leave slot {i} un-ingested)\n", flush=True)
                continue
            mog.run(mog.parse_args(
                ["--model", model, "--cycle", cycle, "--dry-run", "--dry-run-path", path, "--limit", "2", "--leads", "4",
                 "--workers", "8", "--horizon-hours", str(HORIZON)]
            ))
            print(flush=True)

        repo = mog.dry_run_repo(path)
        store = repo.readonly_session("main").store
        ds = xr.open_zarr(store, group=GROUP, zarr_format=3, consolidated=False)
        t = ds[mog.INIT_DIM].values
        origin = mog.archive_origin(repo)

        # 1. the axis covers the pre-populated window and any growth past it
        slots = int(__import__("zarr").open_group(store, mode="r").attrs["initial_window_slots"])
        assert len(t) >= slots, f"axis is {len(t)} long, expected at least the window of {slots}"
        grew = len(t) - slots
        assert slots == PRE_POPULATED, f"window is {slots}, expected the pinned {PRE_POPULATED}"
        assert grew == len(cycles) - PRE_POPULATED, (
            f"axis grew by {grew}; expected {len(cycles) - PRE_POPULATED} from cycles landing past the window"
        )
        print(f"axis: {slots} pre-populated + {grew} grown = {len(t)} slots, "
              f"{str(t[0])[:16]} -> {str(t[-1])[:16]}")

        # 2. strictly increasing -- the whole point
        deltas = np.diff(t).astype("timedelta64[h]").astype(int)
        assert (deltas == step).all(), f"axis not uniformly {step}-hourly: {sorted(set(deltas.tolist()))}"
        print(f"strictly increasing, uniform {step} h steps across all {len(t)} slots")

        # 3. every slot's coordinate equals what the slot arithmetic says it should
        for slot in (0, 1, 2, len(t) // 2, len(t) - 1):
            want = np.datetime64(mog.cycle_at(origin, slot).replace(tzinfo=None), "ns")
            assert t[slot] == want, f"slot {slot} holds {t[slot]}, expected {want}"
        print("slot arithmetic agrees with the coordinate at first, middle and last slot")

        # 4. data landed in the right slots and nowhere else
        for i, cycle in enumerate(cycles):
            assert mog.slot_of(cycle, origin) == i, f"{cycle} -> slot {mog.slot_of(cycle, origin)}, expected {i}"
        last = len(cycles) - 1
        sample = ds[VAR].isel({mog.INIT_DIM: last, mog.LEAD_DIM: 0, member: 0}).isel(
            {y: slice(0, 64), x: slice(0, 64)}).load()
        assert np.isfinite(sample).all(), f"slot {last} has fill values; the region write did not land"
        empty = ds[VAR].isel({mog.INIT_DIM: SKIP, mog.LEAD_DIM: 0, member: 0}).isel(
            {y: slice(0, 8), x: slice(0, 8)}).load()
        assert np.isnan(empty).all(), f"skipped slot {SKIP} should read as fill value"
        print(f"grown slot {last} populated (mean {float(sample.mean()):.3f}), skipped slot {SKIP} reads NaN")

        # 4b. per-cycle members: each slot carries its own realization numbers, and an empty slot none
        if mog.MODEL.per_cycle_members:
            real = ds["realization"].values
            ingested_rows = [tuple(real[i]) for i in range(len(cycles)) if i != SKIP]
            assert all(np.isfinite(r).all() and min(r) >= 0 for r in ingested_rows), f"ingested slots lack realizations: {real[:len(cycles)]}"
            assert len(set(ingested_rows)) == len(ingested_rows), f"realization repeated across cycles -- written once, not per slot: {ingested_rows}"
            assert np.isnan(real[SKIP]).all(), f"skipped slot {SKIP} should have no realizations, got {real[SKIP]}"
            assert np.isnan(real[len(cycles):]).all(), "pre-populated slots past the ingested ones should have no realizations"
            print(f"realization per slot: {[tuple(int(v) for v in r) for r in ingested_rows]}, skipped slot reads NaN")

        # 5. status distinguishes ingested from pending across the same axis
        st = xr.open_zarr(store, group=f"{GROUP}/{mog.STATUS_GROUP}", zarr_format=3, consolidated=False)
        flags = st[VAR].max(mog.LEAD_DIM).values
        ingested = [i for i in range(len(cycles)) if i != SKIP]
        assert all(flags[i] == mog.STATUS_VALID for i in ingested), f"ingested slots not valid: {flags}"
        assert flags[SKIP] == mog.STATUS_PENDING, f"skipped slot {SKIP} should be not_yet_populated, got {flags[SKIP]}"
        print(f"status: {int((flags == mog.STATUS_VALID).sum())} valid, "
              f"{int((flags == mog.STATUS_PENDING).sum())} not_yet_populated")

        # 6. one commit per init time, so a slot is all-or-nothing
        commits = [s for s in repo.ancestry(branch="main") if (s.metadata or {}).get("cycle")]
        per_cycle = {}
        for s in commits:
            per_cycle.setdefault(s.metadata["cycle"], []).append(s)
        assert all(len(v) == 1 for v in per_cycle.values()), f"expected 1 commit per cycle, got { {k: len(v) for k, v in per_cycle.items()} }"
        assert len(per_cycle) == len(cycles) - 1, f"expected {len(cycles) - 1} cycles committed, got {len(per_cycle)}"
        print(f"{len(per_cycle)} cycles, exactly one commit each")

        # 6b. 1-D coordinates are one contiguous chunk and never virtual
        import zarr as _zarr

        grp = _zarr.open_group(store, path=GROUP, mode="r")
        sess = repo.readonly_session("main")
        for name, arr in sorted(grp.arrays()):
            if name == "realization" and arr.ndim == 2:
                assert arr.chunks[0] >= arr.shape[0], f"realization is {arr.shape} in chunks of {arr.chunks}, want one chunk"
                continue
            if arr.ndim != 1:
                continue
            nchunks = -(-arr.shape[0] // arr.chunks[0])
            assert nchunks == 1, f"{name} is {arr.shape} in chunks of {arr.chunks} -> {nchunks} chunks, want 1"
            kind = str(sess.chunk_type(f"/{GROUP}/{name}", (0,)))
            assert "virtual" not in kind.lower(), f"{name} is {kind}, coordinates must not be virtual"
        print("every 1-D coordinate is a single contiguous, non-virtual chunk")

        # 6c. the tiny arrays are not split: one manifest each, not one per init time
        before = repo.list_manifest_files(repo.lookup_branch("main"))
        singles = [m for m in before if m.num_chunk_refs <= 2]
        assert len(singles) < len(cycles) * 10, (
            f"{len(singles)} near-empty manifest shards for {len(cycles)} cycles -- "
            "the no-split rule is not taking effect"
        )
        print(f"manifest shards holding <=2 refs: {len(singles)} (was one per array per init time)")

        print(f"\nmanifest shards at tip: {len(before)}, {sum(m.num_chunk_refs for m in before)} refs")

        # 7. expiring a slot frees its chunks and its manifest, but keeps the axis intact
        # Arraylake attributes commits through the repo's default commit metadata; expiry reopens the
        # repo with its own config, and a bare reopen silently drops it.
        repo.set_default_commit_metadata({"author_email": "test@example.com"})
        freed = mog.expire_before(repo, mog.cycle_at(origin, 1))
        tip = next(iter(repo.ancestry(branch="main")))
        assert tip.metadata.get("author_email") == "test@example.com", f"expiry commit lost its author: {tip.metadata}"
        store = repo.readonly_session("main").store
        after = repo.list_manifest_files(repo.lookup_branch("main"))
        # With DATA_SPLIT_CYCLES > 1 a shard spans several init times, so expiring one slot rewrites
        # that shard rather than dropping it -- the object only disappears once every slot it covers
        # has expired. What must fall either way is the reference count.
        refs_before = sum(m.num_chunk_refs for m in before)
        refs_after = sum(m.num_chunk_refs for m in after)
        assert refs_after < refs_before, f"expiry freed no chunk references ({refs_before} -> {refs_after})"
        ds2 = xr.open_zarr(store, group=GROUP, zarr_format=3, consolidated=False)
        gone = ds2[VAR].isel({mog.INIT_DIM: 0, mog.LEAD_DIM: 0, member: 0}).isel(
            {y: slice(0, 8), x: slice(0, 8)}).load()
        assert np.isnan(gone).all(), "expired slot should read as fill value"
        kept = ds2[VAR].isel({mog.INIT_DIM: last, mog.LEAD_DIM: 0, member: 0}).isel(
            {y: slice(0, 8), x: slice(0, 8)}).load()
        assert np.isfinite(kept).all(), "expiry damaged a slot it should not have touched"
        t2 = ds2[mog.INIT_DIM].values
        assert (np.diff(t2).astype("timedelta64[h]").astype(int) == step).all(), "axis lost monotonicity on expiry"
        st2 = xr.open_zarr(store, group=f"{GROUP}/{mog.STATUS_GROUP}", zarr_format=3, consolidated=False)
        assert (st2[VAR].values[0] == mog.STATUS_UNAVAILABLE).all(), "expired slot not flagged unavailable"
        print(f"expired slot 0: freed {freed} arrays, {refs_before} -> {refs_after} refs "
              f"({len(before)} -> {len(after)} shards), reads NaN, flagged unavailable, "
              f"axis still {step}-hourly and slot {last} intact")
        print("\nPASS")
    finally:
        shutil.rmtree(path, ignore_errors=True)


if __name__ == "__main__":
    main()
