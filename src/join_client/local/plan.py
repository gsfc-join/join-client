"""The Dask task graph for a local run: which `join_core.tasks` function runs
for each source and date, and what waits on what.

    per source:  find files ─┐
                 prepare each date (virtualize / fetch) ──► regrid that date ──┐
                 build ESMF weights (alongside preparing) ──┘                  ├──► stack per date
    all sources at once ───────────────────────────────────────────────────────┘

A date starts regridding as soon as its own data and the weights are ready.
Some kinds of task are capped so they don't overwhelm a service (LIMITS). A
failed task is recorded and skipped; the other dates still finish, as in the
cloud. Each step returns {"value": ...} or {"error": ...}; it never raises.
"""

import logging
from typing import Optional

log = logging.getLogger(__name__)

#: At most this many of each kind of task at once, across all workers.
LIMITS = {
    "sftp": 3,       # G-Portal refuses connections beyond ~8 at once
    "esmf": 1,       # ESMF weight building already uses several cores
    "icechunk": 1,   # local stores are plain folders, which aren't safe for concurrent commits
}


def plan(run, run_id: str, github_token: str | None = None) -> dict:
    """Dask tasks for a run (a `join_core.runs.Run`):

    - "prepared": one task per (source, date) that gets the date's data ready;
    - "regrids":  one task per (source, date) that regrids it;
    - "stack":    the task that combines every source per date.

    As in the cloud, regridded files go to the source's folder in the cache
    (`join_core.cache`), and dates already there are reused instead of
    prepared and regridded again; SlideRule's points go to a folder that later
    runs over the same area reuse (`join_core.tasks.sliderule_fetch.points_folder`).
    """
    from dask import delayed
    from join_core.cache import cached_dates

    prepared, regrids = [], []
    for s in run.sources:
        cached = cached_dates(s.regrid_folder, run.dates) if run.use_cache and not s.overwrite else {}
        todo = [d for d in run.dates if d not in cached]
        for date, uri in cached.items():
            prepared.append(delayed(reused_prepare_step, pure=False)())
            regrids.append(delayed(reused_regrid_step, pure=False)(s.name, date, uri))
        if not todo:
            log.info("Planned %s: every date reused", s.name)
            continue
        found = delayed(find_step, pure=False)(s, todo, run.grid) if s.source.found_by_search() else None
        weights = delayed(weights_step, pure=False)(s, run.grid) if s.regridder.name == "esmf" else None
        points = delayed(points_step, pure=False)(s, run.grid) if s.source.access.kind == "sliderule" else None
        for date in todo:
            ready = delayed(prepare_step, pure=False)(s, run.grid, date, found, run_id, github_token,
                                                      points=points, use_cache=run.use_cache)
            prepared.append(ready)
            regrids.append(delayed(regrid_step, pure=False)(s, run.grid, date, ready, weights, found, run_id,
                                                            points=points))
        log.info("Planned %s: %s access, %s regridder, %d dates (%d reused)",
                 s.name, s.source.access.kind, s.regridder.name, len(todo), len(cached))
    return {"prepared": prepared, "regrids": regrids, "stack": delayed(stack_step, pure=False)(run, regrids)}


# -- one function per kind of task -------------------------------------------------

def find_step(s, dates, grid):
    """The files on each date, for sources found by an Earthdata search."""
    from join_core.tasks import earthdata_search

    return attempt(lambda: earthdata_search(s.name, dates, grid, earthdata_token(s)))


def weights_step(s, grid):
    """ESMF weights for the source and grid (built once, or reused)."""
    from join_core.tasks import build_weights

    return attempt(lambda: build_weights(s.name, grid, s.weights_prefix, method=s.regrid_options.method,
                                          overwrite=s.overwrite, n_cores=1), limit="esmf")


def reused_prepare_step():
    """Nothing to prepare for a date whose regridded file is reused."""
    return {"value": None}


def reused_regrid_step(source, date, uri):
    """A date whose regridded file an earlier run made."""
    return {"source": source, "date": date, "output_uri": uri}


def points_step(s, grid):
    """The folder a SlideRule source's points are kept in, shared by runs over the same area."""
    from join_core.tasks.sliderule_fetch import points_folder

    return attempt(lambda: points_folder(s.cache_prefix, s.name, grid,
                                         getattr(s.access_options, "atl06_parms", None)))


def prepare_step(s, grid, date, found, run_id, github_token=None, points=None, use_cache=True):
    """Get one date's data ready: virtualize (Icechunk) or fetch (SlideRule,
    unless its points are kept already); nothing for sources read directly (SFTP)."""
    from join_core.tasks import sliderule_fetch, virtualize

    for dependency in (found, points):
        if failed(dependency):
            return dependency
    kind = s.source.access.kind
    if kind == "icechunk":
        if found is not None and not files_on(found, date):
            return {"value": None}   # the search found nothing for this date: no data, not a failure
        return attempt(lambda: virtualize(s.name, date, s.store_uri, token=earthdata_token(s),
                                          uris=files_on(found, date), overwrite=s.overwrite), limit="icechunk")
    if kind == "sliderule":
        return attempt(lambda: sliderule_fetch(s.name, date, grid, points["value"],
                                               getattr(s.access_options, "atl06_parms", None),
                                               github_token=github_token, use_cache=use_cache))
    return {"value": None}


def regrid_step(s, grid, date, prepared, weights, found, run_id, points=None):
    """Regrid one date once its data (and weights) are ready.
    Returns {source, date, output_uri} or {source, date, error}."""
    from join_core.tasks import point_cloud_regrid, pyresample_regrid, sparse_regrid

    for dependency in (found, weights, points, prepared):
        if failed(dependency):
            return {"source": s.name, "date": date, "error": dependency["error"]}
    if found is not None and not files_on(found, date):
        return {"source": s.name, "date": date, "output_uri": None}   # no data for this date

    out = f"{s.regrid_folder}/{date}.nc"
    common = dict(store_uri=s.store_uri, token=earthdata_token(s), options=s.options.model_dump())
    limit = "sftp" if s.source.access.kind == "sftp" else None
    if s.regridder.name == "esmf":
        result = attempt(lambda: sparse_regrid(s.name, date, grid, weights["value"], out, **common), limit=limit)
    elif s.regridder.name == "pyresample":
        result = attempt(lambda: pyresample_regrid(
            s.name, date, grid, out, method=s.regrid_options.method,
            radius_of_influence=s.regrid_options.radius_of_influence,
            tiled=s.regrid_options.tiled,
            uris=files_on(found, date), **common), limit=limit)
    else:
        result = attempt(lambda: point_cloud_regrid(s.name, f"{points['value']}/{date}.parquet", grid, out))
    if failed(result):
        return {"source": s.name, "date": date, "error": result["error"]}
    return {"source": s.name, "date": date, "output_uri": result["value"]}


def stack_step(run, regrids):
    """Combine every source's outputs per date, as stack-outputs does."""
    from join_core.tasks import stack

    by_source = {s.name: [] for s in run.sources}
    for r in regrids:
        by_source[r["source"]].append(r.get("output_uri"))
    results = [{"dataset": name, "output_uris": uris} for name, uris in by_source.items()]
    return stack(results, run.output_prefix, output_nodata=run.output_nodata)


# -- helpers -------------------------------------------------------------------------

def attempt(fn, limit: Optional[str] = None) -> dict:
    """Run `fn` (under a concurrency limit); return {"value": ...} or {"error": ...}.

    Any Dask work inside a task (e.g. pyresample) runs on threads in this
    worker: otherwise Dask would send it to the whole cluster, and some of it
    (pyresample's search tree) can't be sent between processes.
    """
    import dask

    try:
        with dask.config.set(scheduler="threads"):
            if limit is None:
                return {"value": fn()}
            from distributed import Semaphore

            with Semaphore(max_leases=LIMITS[limit], name=limit):
                return {"value": fn()}
    except Exception as exc:  # noqa: BLE001 — a failed task is recorded, not fatal
        log.exception("Task failed")
        return {"error": f"{type(exc).__name__}: {exc}"}


def failed(result) -> bool:
    """Whether a step's result is an error."""
    return isinstance(result, dict) and "error" in result


def files_on(found, date):
    """The files a search found for `date` (None for sources that don't search)."""
    if found is None:
        return None
    return next((item["uris"] for item in found["value"] if item["date"] == date), [])


def earthdata_token(s):
    """The source's Earthdata token, if its access needs one."""
    return getattr(s.access_options, "earthdata_token", None)
