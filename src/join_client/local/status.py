"""A local run's status, worked out from its Dask tasks (the cloud reads it
from DynamoDB instead). Same `RunStatus` either way."""

from pathlib import Path

from ..models import RunStatus


def run_status(run_id: str, entry: dict) -> RunStatus:
    """Work out a local run's status.

    Args:
        run_id: The run.
        entry: What `LocalClient` keeps per run: the `Run`, when it was
            created, and the futures of its prepare, regrid and stack tasks.

    Returns:
        The status, with each source's stage: "Prepare" until all its dates
        are prepared, then "Regrid", then "done". Progress counts steps:
        each date's prepare (for sources that prepare) and regrid.
    """
    run = entry["run"]
    names = [s.name for s in run.sources]
    per_source = len(run.dates)

    finished = [result_of(f) for f in entry["regrids"] if f.done()]
    date_results = {}
    for r in finished:
        date_results.setdefault(r["source"], {})[r["date"]] = (
            {"status": "failed", "error": r["error"]} if "error" in r else {"status": "success"})

    # One step per date to prepare it (for sources that do) and one to regrid
    # it, as the cloud counts them.
    prepared_by_source = {}
    for s, future in zip((s for s in run.sources for _ in run.dates), entry["prepared"]):
        prepared_by_source.setdefault(s.name, []).append(future.done())

    progress, steps_done, steps_total = {}, 0, 0
    for s in run.sources:
        prepared = prepared_by_source.get(s.name, [])
        regridded = len(date_results.get(s.name, {}))
        if s.source.prepares_each_date():
            done, total = sum(prepared) + regridded, 2 * per_source
        else:
            done, total = regridded, per_source
        if regridded == per_source:
            stage = "done"
        elif all(prepared):
            stage = "Regrid"
        else:
            stage = "Prepare"
        progress[s.name] = {"stage": stage, "percent": round(100 * done / total, 1)}
        steps_done, steps_total = steps_done + done, steps_total + total

    status, failed, outputs = "running", {}, []
    stack = entry["stack"]
    if stack.done():
        if stack.status == "error":
            status = "failed"
            failed["stack"] = str(stack.exception())
        else:
            outputs = stack.result()
            for name in names:
                if not any(v["status"] == "success" for v in date_results.get(name, {}).values()):
                    failed[name] = "no date succeeded"
            status = "partial" if failed else "complete"

    return RunStatus(
        run_id=run_id, status=status, start_date=run.dates[0], end_date=run.dates[-1], sources=names,
        date_results=date_results, failed_sources=failed,
        percent_complete=round(100 * steps_done / max(steps_total, 1), 1),
        source_progress=progress, download_urls={date_of(p): p for p in outputs},
        created_at=entry["created_at"],
    )


def result_of(future) -> dict:
    """A finished regrid task's result; a task that crashed is reported as an error."""
    return future.result() if future.status == "finished" else {"source": "?", "date": "?", "error": str(future.exception())}


def date_of(path: str) -> str:
    """`.../join_20190115.nc` → "2019-01-15"."""
    digits = Path(path).stem.rsplit("_", 1)[-1]
    return f"{digits[:4]}-{digits[4:6]}-{digits[6:]}"
