#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "arraylake[obstore]>=1.2",
#     "icechunk>=2.2,<3",
#     "virtualizarr[hdf,icechunk]>=2.7",
#     "obstore",
#     "obspec-utils",
#     "xarray",
#     "numpy",
#     "zarr>=3",
# ]
# ///
"""Virtualize one MOGREPS-G cycle from s3://met-office-global-ensemble-model-data into an Arraylake repo.

uv run scripts/virtualize_met_office_mogreps_g.py --cycle 2026/09/10/T0000Z --plan
uv run scripts/virtualize_met_office_mogreps_g.py --cycle 2026/09/10/T0000Z --dry-run --limit 3 --leads 8
"""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from concurrent.futures import Executor, ProcessPoolExecutor
from dataclasses import dataclass
from functools import cache
from itertools import groupby

import icechunk as ic
import xarray as xr
import zarr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import S3Store
from virtualizarr import open_virtual_dataset
from virtualizarr.parsers import HDFParser

BUCKET_NAME = "met-office-global-ensemble-model-data"
BUCKET_URL = f"s3://{BUCKET_NAME}/"
REGION = "eu-west-2"
ROOT_PREFIX = "global-ensemble"
PROD_URI = "https://api.earthmover.io"
KEY_RE = re.compile(r"^(?P<valid>\d{8}T\d{4}Z)-PT(?P<hours>\d{4})H(?P<minutes>\d{2})M-(?P<slug>.+)\.nc$")
WINDOW_RE = re.compile(r"-(PT\d{2}H)$")
INIT_DIM = "forecast_reference_time"
LEAD_DIM = "forecast_period"
PER_LEAD = frozenset({LEAD_DIM, "time"})
GRID_DIMS = frozenset({"realization", "latitude", "longitude"})
ROOT_MESSAGE_SUFFIX = "root attributes"


@dataclass(frozen=True)
class SourceFile:
    key: str
    slug: str
    lead_minutes: int


@dataclass(frozen=True)
class Diagnostic:
    slug: str
    files: tuple[SourceFile, ...]

    @property
    def window(self) -> str:
        match = WINDOW_RE.search(self.slug)
        return match[1] if match else ""

    @property
    def schedule(self) -> tuple[int, ...]:
        return tuple(f.lead_minutes for f in self.files)

    @property
    def name(self) -> str:
        return self.slug.replace("-", "_")

    @property
    def is_level(self) -> bool:
        return self.slug.endswith("_levels")


@dataclass(frozen=True)
class Inspection:
    loadable: tuple[str, ...]
    first: xr.Dataset


@dataclass(frozen=True)
class Placement:
    diagnostic: Diagnostic
    loadable: tuple[str, ...]
    signature: str
    group: str
    grid: str


def parse_key(key: str) -> SourceFile | None:
    match = KEY_RE.match(key.rsplit("/", 1)[-1])
    if match is None:
        return None
    return SourceFile(key=key, slug=match["slug"], lead_minutes=int(match["hours"]) * 60 + int(match["minutes"]))


@cache
def source_store() -> S3Store:
    return S3Store(BUCKET_NAME, region=REGION, skip_signature=True)


@cache
def registry() -> ObjectStoreRegistry:
    return ObjectStoreRegistry({BUCKET_URL: source_store()})


def list_cycle(cycle: str) -> list[Diagnostic]:
    pages = source_store().list(prefix=f"{ROOT_PREFIX}/{cycle}/")
    files = sorted(
        filter(None, (parse_key(obj["path"]) for page in pages for obj in page)),
        key=lambda f: (f.slug, f.lead_minutes),
    )
    return [Diagnostic(slug, tuple(group)) for slug, group in groupby(files, key=lambda f: f.slug)]


def open_virtual(key: str, loadable: Sequence[str] | None) -> xr.Dataset:
    return open_virtual_dataset(
        url=BUCKET_URL + key,
        parser=HDFParser(),
        registry=registry(),
        loadable_variables=None if loadable is None else list(loadable),
    )


def is_per_lead(name: str, var: xr.Variable) -> bool:
    return name in PER_LEAD or var.dims == ("bnds",)


def as_lead_slice(vds: xr.Dataset) -> xr.Dataset:
    per_lead = {name: var for name, var in vds.variables.items() if is_per_lead(name, var)}
    main = {name for name, var in vds.data_vars.items() if var.ndim >= 3}
    static_small = [name for name in vds.data_vars if name not in main and name not in per_lead]
    init = vds[INIT_DIM].values
    lead = int(vds[LEAD_DIM].values)
    expanded = {
        name: ((INIT_DIM, LEAD_DIM, *var.dims), var.values[None, None, ...], var.attrs)
        for name, var in per_lead.items()
        if name != LEAD_DIM
    }
    out = (
        vds.drop_vars([*per_lead, INIT_DIM])
        .set_coords(static_small)
        .expand_dims({INIT_DIM: [init], LEAD_DIM: [lead]})
        .assign_coords(expanded)
    )
    out[LEAD_DIM].attrs = vds[LEAD_DIM].attrs
    out[INIT_DIM].attrs = vds[INIT_DIM].attrs
    return out


def inspect_first(key: str) -> Inspection:
    probe = open_virtual(key, None)
    loadable = tuple(name for name, var in probe.variables.items() if var.ndim < 3)
    return Inspection(loadable=loadable, first=as_lead_slice(open_virtual(key, loadable)))


def parse_one(args: tuple[str, tuple[str, ...]]) -> xr.Dataset:
    key, loadable = args
    return as_lead_slice(open_virtual(key, loadable))


def concat_leads(slices: Sequence[xr.Dataset]) -> xr.Dataset:
    return xr.concat(
        slices,
        dim=LEAD_DIM,
        data_vars="minimal",
        coords="minimal",
        compat="override",
        join="exact",
        combine_attrs="override",
    )


def shared_coords(ds: xr.Dataset) -> dict[str, xr.DataArray]:
    return {name: coord for name, coord in ds.coords.items() if coord.ndim >= 1 and INIT_DIM not in coord.dims}


def level_dims(ds: xr.Dataset) -> list[str]:
    return sorted(d for d in ds.dims if d not in GRID_DIMS and d not in (INIT_DIM, LEAD_DIM, "bnds"))


def grid_label(ds: xr.Dataset) -> str:
    levels = "".join(f" {d}={ds.sizes[d]}" for d in level_dims(ds))
    return f"{ds.sizes['latitude']}x{ds.sizes['longitude']} members={ds.sizes['realization']}{levels}"


def signature(diagnostic: Diagnostic, first: xr.Dataset) -> str:
    digest = hashlib.sha1()
    digest.update(repr(diagnostic.schedule).encode())
    digest.update(diagnostic.window.encode())
    for name, coord in sorted(shared_coords(first).items()):
        digest.update(name.encode())
        digest.update(repr(coord.dims).encode())
        digest.update(coord.values.tobytes())
    return digest.hexdigest()[:10]


def base_group_name(diagnostic: Diagnostic, first: xr.Dataset) -> str:
    levels = level_dims(first)
    base = "surface" if not levels else "_".join(f"{d}_levels" for d in levels)
    return f"{base}_{diagnostic.window}" if diagnostic.window else base


def place(diagnostics: Sequence[Diagnostic], inspections: Sequence[Inspection]) -> list[Placement]:
    sigs = [signature(d, i.first) for d, i in zip(diagnostics, inspections)]
    bases = [base_group_name(d, i.first) for d, i in zip(diagnostics, inspections)]
    sig_count_per_base = {base: len({s for s, b in zip(sigs, bases) if b == base}) for base in set(bases)}
    majority_sig = {base: Counter(s for s, b in zip(sigs, bases) if b == base).most_common(1)[0][0] for base in set(bases)}
    candidates = {
        s: b if sig_count_per_base[b] == 1 or s == majority_sig[b] else f"{b}_{len(d.schedule)}leads"
        for d, s, b in zip(diagnostics, sigs, bases)
    }
    owners = Counter(candidates.values())
    names = {s: c if owners[c] == 1 else f"{c}_{s[:6]}" for s, c in candidates.items()}
    return [
        Placement(diagnostic=d, loadable=i.loadable, signature=s, group=names[s], grid=grid_label(i.first))
        for d, i, s in zip(diagnostics, inspections, sigs)
    ]


def demote_scalars(ds: xr.Dataset, targets: Iterable[str]) -> xr.Dataset:
    scalars = {
        name: coord for name, coord in ds.coords.items() if coord.ndim == 0 and name != INIT_DIM and "grid_mapping_name" not in coord.attrs
    }
    out = ds.drop_vars(list(scalars))
    for target in targets:
        for name, coord in scalars.items():
            out[target].attrs[name] = coord.values.item()
            if "units" in coord.attrs:
                out[target].attrs[f"{name}_units"] = coord.attrs["units"]
    return out


def finalize(ds: xr.Dataset, diagnostic: Diagnostic) -> xr.Dataset:
    main = [name for name, var in ds.data_vars.items() if var.ndim >= 5]
    renames = {name: diagnostic.name if len(main) == 1 else f"{diagnostic.name}__{name}" for name in main}
    for name in main:
        ds[name].attrs["source_variable"] = name
        ds[name].attrs["source_diagnostic"] = diagnostic.slug
    return demote_scalars(ds, main).rename(renames)


def build_variable(pool: Executor, placement: Placement, leads: int | None) -> xr.Dataset:
    files = placement.diagnostic.files[:leads] if leads else placement.diagnostic.files
    slices = list(pool.map(parse_one, ((f.key, placement.loadable) for f in files)))
    return finalize(concat_leads(slices), placement.diagnostic)


def root_attrs(cycle: str) -> dict[str, str]:
    return {
        "title": "MOGREPS-G Model Forecast on Global 20 km Standard Grid (virtualized)",
        "source": BUCKET_URL + f"{ROOT_PREFIX}/{cycle}/",
        "institution": "Met Office",
        "license": "British Crown copyright, Met Office, CC BY-SA 4.0",
        "registry": "https://registry.opendata.aws/met-office-global-ensemble/",
        "layout": (
            "diagnostics that share a lead-time schedule, grid, member list and level axis are merged into one group; "
            "dims forecast_reference_time, forecast_period, realization, [level,] latitude, longitude"
        ),
        "note": "chunk manifests only; source files expire from the Met Office bucket after 30 days",
    }


def group_attrs(placements: Sequence[Placement]) -> dict[str, object]:
    first = placements[0]
    return {
        "lead_time_minutes": list(first.diagnostic.schedule),
        "window": first.diagnostic.window or "instantaneous",
        "grid": first.grid,
        "coordinate_signature": first.signature,
        "diagnostics": [p.diagnostic.slug for p in placements],
    }


def existing_arrays(repo: ic.Repository) -> dict[str, set[str]] | None:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return None
    return {name: set(group.array_keys()) for name, group in root.groups()}


def write_root(repo: ic.Repository, cycle: str) -> None:
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs.update(root_attrs(cycle))
    session.commit(f"MOGREPS-G {cycle}: {ROOT_MESSAGE_SUFFIX}")


def write_variable(repo: ic.Repository, placement: Placement, members: Sequence[Placement], ds: xr.Dataset, cycle: str) -> str:
    session = repo.writable_session("main")
    ds.vz.to_icechunk(session.store, group=placement.group, mode="a")
    zarr.open_group(session.store, path=placement.group, mode="a").attrs.update(group_attrs(members))
    return session.commit(f"MOGREPS-G {cycle}: {placement.group}/{placement.diagnostic.name}")


def reset_to_root(repo: ic.Repository) -> None:
    snapshots = [s for s in repo.ancestry(branch="main") if s.message.endswith(ROOT_MESSAGE_SUFFIX)]
    if not snapshots:
        raise SystemExit("no root-attributes snapshot on main; refusing to reset")
    repo.reset_branch("main", snapshots[-1].id)
    print(f"reset main to {snapshots[-1].id}", flush=True)


def read_probe(repo: ic.Repository, group: str, name: str) -> str:
    ds = xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False, zarr_format=3)
    started = time.perf_counter()
    sample = ds[name].isel({INIT_DIM: 0, LEAD_DIM: 0, "realization": 0}).isel(latitude=slice(0, 128), longitude=slice(0, 128)).load()
    return f"{group}/{name}: {ds[name].shape}, {len(ds.data_vars)} variables in group, one chunk read in {time.perf_counter() - started:.2f}s, mean {float(sample.mean()):.3f}"


def dry_run_repo() -> ic.Repository:
    config = ic.RepositoryConfig.default()
    config.set_virtual_chunk_container(ic.VirtualChunkContainer(BUCKET_URL, ic.s3_store(region=REGION, anonymous=True)))
    credentials = ic.Credentials.S3(ic.S3Credentials.Anonymous())
    return ic.Repository.create(ic.in_memory_storage(), config=config, authorize_virtual_chunk_access={BUCKET_URL: credentials})


def prod_repo(org: str, repo_name: str, nickname: str, cycle: str) -> ic.Repository:
    from arraylake import Client

    client = Client(service_uri=PROD_URI)
    if nickname not in {b.nickname for b in client.list_bucket_configs(org)}:
        client.create_bucket_config(org=org, nickname=nickname, uri=BUCKET_URL, region_name=REGION, auth_config={"method": "anonymous"})
        print(f"created bucket config {org}/{nickname}", flush=True)
    try:
        client.set_virtual_chunk_access_policy(org, bucket_nickname=nickname, subprefix="", public=True)
        print(f"set public virtual chunk access policy on {nickname}", flush=True)
    except Exception as exc:
        print(f"virtual chunk access policy not changed: {exc}", flush=True)
    full_name = f"{org}/{repo_name}"
    if repo_name in {r.name for r in client.list_repos(org)}:
        return client.get_repo(full_name)
    repo = client.create_repo(
        full_name,
        description=f"Met Office MOGREPS-G global ensemble, cycle {cycle}, virtualized from AWS Open Data",
        metadata={"type": ["weather", "ensemble", "virtual"], "source": [BUCKET_URL]},
        authorize_virtual_chunk_access={BUCKET_URL: nickname},
    )
    print(f"created repo {full_name}", flush=True)
    return repo


def select(diagnostics: Sequence[Diagnostic], only: Sequence[str], include_levels: bool, limit: int | None) -> list[Diagnostic]:
    wanted = [d for d in diagnostics if (not only or d.slug in only) and (include_levels or not d.is_level)]
    return wanted[:limit] if limit else wanted


def print_plan(placements: Sequence[Placement]) -> None:
    by_group = groupby(sorted(placements, key=lambda p: (p.group, p.diagnostic.slug)), key=lambda p: p.group)
    for group, members in by_group:
        members = list(members)
        first = members[0]
        print(
            f"{group}: {len(members)} diagnostics, {len(first.diagnostic.schedule)} leads, {first.grid}, window={first.diagnostic.window or 'none'}",
            flush=True,
        )
        for p in members:
            print(f"    {p.diagnostic.slug}", flush=True)


def run(args: argparse.Namespace) -> int:
    started = time.perf_counter()
    diagnostics = select(list_cycle(args.cycle), args.variables, args.include_levels, args.limit)
    total_files = sum(min(len(d.files), args.leads or sys.maxsize) for d in diagnostics)
    print(f"cycle {args.cycle}: {len(diagnostics)} diagnostics selected, {total_files} files", flush=True)
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        inspections = list(pool.map(inspect_first, (d.files[0].key for d in diagnostics)))
        placements = place(diagnostics, inspections)
        print_plan(placements)
        if args.plan:
            return 0
        repo = dry_run_repo() if args.dry_run else prod_repo(args.org, args.repo, args.bucket_nickname, args.cycle)
        if args.fresh and not args.dry_run:
            reset_to_root(repo)
        present = existing_arrays(repo)
        if present is None:
            write_root(repo, args.cycle)
            present = {}
        todo = [
            p
            for p in sorted(placements, key=lambda p: (p.group, p.diagnostic.slug))
            if p.diagnostic.name not in present.get(p.group, set())
        ]
        print(f"{len(placements) - len(todo)} variables already present, {len(todo)} to build with {args.workers} workers", flush=True)
        members_by_group = {g: list(ms) for g, ms in groupby(sorted(placements, key=lambda p: p.group), key=lambda p: p.group)}
        for index, placement in enumerate(todo, 1):
            t0 = time.perf_counter()
            ds = build_variable(pool, placement, args.leads)
            snapshot = write_variable(repo, placement, members_by_group[placement.group], ds, args.cycle)
            n = min(len(placement.diagnostic.files), args.leads or sys.maxsize)
            elapsed = time.perf_counter() - t0
            print(
                f"[{index}/{len(todo)}] {placement.group}/{placement.diagnostic.name}: {n} files -> {snapshot} in {elapsed:.0f}s ({elapsed / n:.2f}s/file)",
                flush=True,
            )
    if todo:
        print(read_probe(repo, todo[0].group, todo[0].diagnostic.name), flush=True)
    print(f"finished in {(time.perf_counter() - started) / 60:.1f} min", flush=True)
    return 0


def parse_args(argv: Sequence[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cycle", required=True, help="YYYY/MM/DD/THHMMZ, e.g. 2026/09/10/T0000Z")
    parser.add_argument("--org", default="earthmover")
    parser.add_argument("--repo", default="samantha-met-office-global-ensemble-model-data")
    parser.add_argument("--bucket-nickname", default="met-office-global-ensemble")
    parser.add_argument("--workers", type=int, default=24)
    parser.add_argument("--variables", type=lambda s: s.split(","), default=[], help="comma-separated diagnostic slugs; default all")
    parser.add_argument("--include-levels", action="store_true", help="also build the pressure/height/soil level diagnostics")
    parser.add_argument("--limit", type=int, default=None, help="build at most this many diagnostics")
    parser.add_argument("--leads", type=int, default=None, help="use at most this many lead times per diagnostic")
    parser.add_argument("--plan", action="store_true", help="print the group assignment and exit")
    parser.add_argument("--dry-run", action="store_true", help="write to an in-memory repo instead of Arraylake")
    parser.add_argument("--fresh", action="store_true", help="reset main to the root-attributes snapshot before building")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(run(parse_args(sys.argv[1:])))
