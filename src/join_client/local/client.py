"""`LocalClient`: the same methods as `JoinClient`, run on this machine."""

import logging
import os
import secrets
import shutil
from datetime import datetime
from pathlib import Path
from typing import Optional, Union

from ..base import BaseClient
from ..exceptions import BadRequestError, NotFoundError
from ..models import RunStatus, SubmitResponse
from .plan import plan
from .status import run_status

log = logging.getLogger(__name__)


class LocalClient(BaseClient):
    """Run JOIN on this machine, in parallel with Dask. Same methods as `JoinClient`.

    Create it with `JoinClient.local(...)`. Close it, or use it in a `with`
    block, to stop the Dask workers it started.

        with JoinClient.local(workdir="./join-data") as client:
            run = client.submit(grid, "2019-01-15", sources=["esa_cci_swe"])

    Args:
        workdir: Where stores, cached weights and outputs are kept.
        workers: How many Dask worker processes to start.
        cluster: An existing Dask cluster or scheduler address to use instead.
        github_token: Your GitHub token, for ICESat-2 (SlideRule needs a login).
            Defaults to SLIDERULE_GITHUB_TOKEN. Only passed to SlideRule; never
            logged or kept with a run.
    """

    def __init__(self, workdir: Union[str, Path] = "./join-data", workers: int = 4, cluster=None,
                 github_token: Optional[str] = None):
        self.workdir = Path(workdir).resolve()
        self._github_token = github_token or os.environ.get("SLIDERULE_GITHUB_TOKEN") or None
        self.workers = workers
        self._cluster = cluster
        self._dask = None
        self._runs = {}

    @property
    def dask(self):
        """The Dask client, started on first use."""
        if self._dask is None:
            from distributed import Client, LocalCluster

            target = self._cluster or LocalCluster(n_workers=self.workers, threads_per_worker=1)
            self._dask = Client(target)
            log.info("Dask dashboard: %s", self._dask.dashboard_link)
        return self._dask

    def close(self):
        """Shut down the Dask workers this client started."""
        if self._dask is not None:
            cluster = self._dask.cluster if self._cluster is None else None
            self._dask.close()
            if cluster is not None:
                cluster.close()
            self._dask = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # -- runs ------------------------------------------------------------------

    def _start(self, body: dict) -> SubmitResponse:
        from join_core.runs import BadRequest, parse_run

        try:
            run = parse_run(body, local_defaults(self.workdir))
        except BadRequest as exc:
            raise BadRequestError(str(exc)) from exc

        if self._github_token is None and any(s.source.access.kind == "sliderule" for s in run.sources):
            from join_core.tasks.sliderule_fetch import NO_TOKEN

            raise BadRequestError(NO_TOKEN)

        run_id = f"local-{run.dates[0].replace('-', '')}-{secrets.token_hex(3)}"
        tasks = plan(run, run_id, github_token=self._github_token)
        # Separate computes share the same tasks; nothing runs twice.
        self._runs[run_id] = {
            "run": run,
            "created_at": datetime.now().isoformat(timespec="seconds"),
            "prepared": self.dask.compute(tasks["prepared"]),
            "regrids": self.dask.compute(tasks["regrids"]),
            "stack": self.dask.compute(tasks["stack"]),
        }
        return SubmitResponse(run_id=run_id)

    def get_status(self, run_id: str) -> RunStatus:
        """Get a run's current status, from its Dask tasks.

        Raises:
            NotFoundError: If this client didn't start such a run.
        """
        entry = self._runs.get(run_id)
        if entry is None:
            raise NotFoundError(f"No local run {run_id!r}")
        return run_status(run_id, entry)

    def sources(self) -> list[dict]:
        """List the sources JOIN can combine (see `JoinClient.sources`)."""
        from join_core.sources import describe_sources

        return describe_sources()

    def find_files(self, source: str, dates: list, grid: dict, earthdata_token: str) -> list[dict]:
        """Find the files covering a grid on each date, for sources found by an
        Earthdata search (see `JoinClient.find_files`)."""
        from join_core.tasks import earthdata_search

        return earthdata_search(source, list(dates), grid, earthdata_token)

    def download_outputs(self, run_id: str, dest_dir: Union[str, Path] = ".",
                         dates: Optional[list] = None) -> dict:
        """Copy a finished run's combined files into a folder.

        Args:
            run_id: The run.
            dest_dir: The folder (created if needed).
            dates: Only these dates (`YYYY-MM-DD`). Defaults to all.

        Returns:
            `{date: path}` of each copied file.

        Raises:
            NotFoundError: If the run has no outputs yet.
        """
        paths = self.get_status(run_id).download_urls
        if not paths:
            raise NotFoundError(f"{run_id} has no outputs yet")
        dest_dir = Path(dest_dir)
        dest_dir.mkdir(parents=True, exist_ok=True)
        chosen = {d: p for d, p in paths.items() if not dates or d in dates}
        return {d: Path(shutil.copy(p, dest_dir / Path(p).name)) for d, p in sorted(chosen.items())}


def local_defaults(workdir: Path):
    """The defaults for local runs: every source, with everything kept under `workdir`.

    `workdir/results` holds the combined files; `workdir/stores`,
    `workdir/weights` and `workdir/outputs` hold each source's store, cached
    weights and regridded files; `workdir/cache` holds what later runs can
    reuse (SlideRule's points).
    """
    from join_core.runs import Defaults, Storage
    from join_core.sources import SOURCES

    return Defaults(
        sources=list(SOURCES),
        output_prefix=str(workdir / "results"),
        cache_prefix=str(workdir / "cache"),
        storage={
            name: Storage(store_uri=str(workdir / "stores" / name),
                          weights_prefix=str(workdir / "weights" / name),
                          output_prefix=str(workdir / "outputs" / name))
            for name in SOURCES
        },
    )
