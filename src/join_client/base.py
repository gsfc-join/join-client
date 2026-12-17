"""What the cloud and local clients share: submitting a run and waiting for it."""

import json
import time
from typing import Callable, Optional, Union

from .auth import earthdata_token as earthdata_login
from .models import RunStatus, SubmitResponse


class BaseClient:
    """Submit runs and follow them. `JoinClient` runs them in the cloud and
    `JoinClient.local(...)` on this machine, with the same methods."""

    def submit(
        self,
        grid: Union[dict, str],
        start_date: str,
        end_date: Optional[str] = None,
        sources: Union[list, dict, None] = None,
        *,
        earthdata_token: Optional[str] = None,
        output_nodata: Optional[str] = None,
        max_date_concurrency: Optional[int] = None,
        output_prefix: Optional[str] = None,
        use_cache: bool = True,
    ) -> SubmitResponse:
        """Start a run: regrid several sources onto one grid over a date range,
        and combine them into one file per date.

            client.submit(grid, "2019-01-15", "2019-01-21", sources={
                "viirs": {"regrid": {"radius_of_influence": 5000}},
                "amsr2": {"options": {"output_units": "raw"}},
            })

        Args:
            grid: The output grid, from `lis_grid`, `projected_grid` or
                `grid_spec_from_lis_file`.
            start_date: The first date, `YYYY-MM-DD`.
            end_date: The last date, inclusive. Defaults to `start_date`.
            sources: Which sources to combine: a list of names, or a dict of
                names to settings. Defaults to every source (see `sources()`).
                Each source's settings are all optional:

                - "regridder": a regridder to use instead of the source's own.
                - "options": settings about the data, e.g. `{"output_units": "raw"}`.
                - "regrid": the regridder's settings, e.g. `{"method": "patch"}`
                  or `{"radius_of_influence": 5000}`.
                - "access": settings for fetching the data, e.g. `{"atl06_parms": {...}}`.
                - "overwrite": rebuild stored data and weights.
            earthdata_token: A NASA Earthdata token, for sources that need one.
                If a source needs one and none is given, you're logged in
                automatically (see `earthdata_token`).
            output_nodata: How missing values are written: "-9999" (default) or "nan".
            max_date_concurrency: How many dates the cloud processes at once (default 5).
            output_prefix: Write the combined files somewhere else.
            use_cache: Reuse what earlier runs fetched, if it's still kept
                (ICESat-2's points from SlideRule). False fetches again.

        Returns:
            The new run's id.

        Raises:
            BadRequestError: If the request is invalid; the message names the field.
        """
        available = {s["name"]: s for s in self.sources()}
        if sources is None:
            sources = list(available)
        if isinstance(sources, (list, tuple)):
            sources = {name: {} for name in sources}
        sources = {name: dict(settings or {}) for name, settings in sources.items()}

        # Sources that need an Earthdata token and weren't given one get it here.
        needs_token = [
            name for name, settings in sources.items()
            if available.get(name, {}).get("needs_earthdata_token")
            and not (settings.get("access") or {}).get("earthdata_token")
        ]
        if needs_token:
            token = earthdata_token or earthdata_login()
            for name in needs_token:
                sources[name]["access"] = {**(sources[name].get("access") or {}), "earthdata_token": token}

        if isinstance(grid, str):
            grid = json.loads(grid)
        body = {"start_date": start_date, "grid": grid, "sources": sources}
        optional = {"end_date": end_date, "output_nodata": output_nodata,
                    "max_date_concurrency": max_date_concurrency, "output_prefix": output_prefix}
        body.update({k: v for k, v in optional.items() if v is not None})
        if not use_cache:
            body["use_cache"] = False
        return self._start(body)

    def wait_for_completion(
        self,
        run_id: str,
        poll_interval: float = 10.0,
        timeout: Optional[float] = None,
        on_update: Optional[Callable[[RunStatus], None]] = None,
    ) -> RunStatus:
        """Wait until a run is over (complete, partial or failed).

        Args:
            run_id: The run.
            poll_interval: Seconds between status checks.
            timeout: Give up after this many seconds.
            on_update: Called with each status, e.g. to show progress
                (`join_client.progress.track_progress` draws progress bars).

        Returns:
            The final status.

        Raises:
            TimeoutError: If `timeout` passes first.
        """
        started = time.monotonic()
        while True:
            status = self.get_status(run_id)
            if on_update is not None:
                on_update(status)
            if status.is_terminal:
                return status
            if timeout is not None and time.monotonic() - started >= timeout:
                raise TimeoutError(f"{run_id} didn't finish within {timeout}s (last status: {status.status})")
            time.sleep(poll_interval)

    # -- each client implements these -----------------------------------------

    def _start(self, body: dict) -> SubmitResponse:
        raise NotImplementedError

    def get_status(self, run_id: str) -> RunStatus:
        """Get a run's current status."""
        raise NotImplementedError

    def download_outputs(self, run_id: str, dest_dir=".", dates: Optional[list] = None) -> dict:
        """Save a finished run's combined files into `dest_dir`; returns `{date: path}`."""
        raise NotImplementedError

    def sources(self) -> list[dict]:
        """List the sources JOIN can combine, with their settings and output variables."""
        raise NotImplementedError

    def find_files(self, source: str, dates: list, grid: dict, earthdata_token: str) -> list[dict]:
        """Find the files covering a grid on each date, for sources found by an Earthdata search."""
        raise NotImplementedError
