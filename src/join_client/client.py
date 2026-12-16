"""`JoinClient`: runs in the cloud, through the JOIN API."""

from pathlib import Path
from typing import Optional, Union
from urllib.parse import unquote, urlparse

import requests

from .base import BaseClient
from .grid import coordinates_file, is_local_file_grid
from .exceptions import BadRequestError, JoinAPIError, NotFoundError, ServerError
from .models import RunStatus, SubmitResponse

#: The JOIN API's address.
DEFAULT_BASE_URL = "https://aah0g0z18e.execute-api.us-west-2.amazonaws.com"


class JoinClient(BaseClient):
    """Run JOIN in the cloud, through the JOIN API.

    The API is reachable only from the NASA network (e.g. over the NASA VPN).
    For runs on your own machine, use `JoinClient.local(...)`; it has the same methods.

        client = JoinClient()
        run = client.submit(grid, "2019-01-15", sources=["amsr2", "viirs"])

    Args:
        base_url: The API's address. Defaults to the JOIN API.
        session: A `requests.Session` to reuse.
        timeout: Seconds to wait for each HTTP request.
    """

    def __init__(self, base_url: str = DEFAULT_BASE_URL, session: Optional[requests.Session] = None,
                 timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.timeout = timeout

    @staticmethod
    def local(workdir: Union[str, Path] = "./join-data", workers: int = 4, cluster=None,
              github_token: Optional[str] = None):
        """A client that runs JOIN on this machine instead, in parallel with Dask.

        Needs the `local` extra (ESMF, pyresample, Icechunk and so on). It has
        the same methods as `JoinClient`.

        Args:
            workdir: Where stores, cached weights and outputs are kept.
            workers: How many Dask worker processes to start.
            cluster: An existing Dask cluster or scheduler address to use instead.
            github_token: Your GitHub token, for ICESat-2 (SlideRule needs a
                login). Defaults to SLIDERULE_GITHUB_TOKEN.

        Returns:
            A `LocalClient`. Close it (or use it in a `with` block) to stop its workers.
        """
        from .local import LocalClient

        return LocalClient(workdir=workdir, workers=workers, cluster=cluster, github_token=github_token)

    # -- runs ------------------------------------------------------------------

    def _start(self, body: dict) -> SubmitResponse:
        if is_local_file_grid(body.get("grid", {})):
            body = {**body, "grid": self._upload_grid(body["grid"])}
        return SubmitResponse.from_dict(self._request("POST", "/runs", json=body).json())

    def _upload_grid(self, spec: dict) -> dict:
        """Upload a local LIS file's coordinates (once per grid), and refer to them by id.

        Only the file's lat and lon are sent, compressed (about 20 MB for a
        1 km CONUS-sized grid). A grid already on the service isn't sent again.
        """
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "coordinates.nc"
            grid_id = coordinates_file(spec["uri"], path)
            started = self._request("POST", "/grids", json={"grid_id": grid_id}).json()
            if not started.get("stored"):
                upload = started["upload"]
                with open(path, "rb") as f:
                    sent = self.session.post(upload["url"], data=upload["fields"],
                                             files={"file": ("coordinates.nc", f)}, timeout=self.timeout)
                if not sent.ok:
                    raise JoinAPIError(f"Uploading the grid's coordinates failed ({sent.status_code})",
                                       sent.status_code, sent.text)
                self._request("POST", f"/grids/{grid_id}/confirm")
        return {"type": "lis_file", "grid_id": grid_id, "params": spec["params"]}

    def get_status(self, run_id: str) -> RunStatus:
        """Get a run's current status.

        Raises:
            NotFoundError: If there's no such run.
        """
        return RunStatus.from_dict(self._request("GET", f"/runs/{run_id}").json())

    def sources(self) -> list[dict]:
        """List the sources JOIN can combine.

        Returns:
            One dict per source: its name, how its data is reached, whether it
            needs an Earthdata token, its default regridder, its settings with
            their defaults, and the variables it adds to the output.
        """
        return self._request("GET", "/sources").json()

    def find_files(self, source: str, dates: list, grid: dict, earthdata_token: str) -> list[dict]:
        """Find the files covering a grid on each date, for sources found by an
        Earthdata search (e.g. viirs).

        Args:
            source: The source's name.
            dates: `YYYY-MM-DD` dates.
            grid: The output grid.
            earthdata_token: Your NASA Earthdata token (see `earthdata_token`).

        Returns:
            `[{"date": ..., "uris": [...]}, ...]`.
        """
        import json

        params = {"dates": json.dumps(list(dates)), "target_grid_spec": json.dumps(grid),
                  "token": earthdata_token}
        return self._request("GET", f"/sources/{source}/files", params=params).json()

    def download_outputs(self, run_id: str, dest_dir: Union[str, Path] = ".",
                         dates: Optional[list] = None) -> dict:
        """Download a finished run's combined files.

        Args:
            run_id: The run.
            dest_dir: The folder to save them in (created if needed).
            dates: Only these dates (`YYYY-MM-DD`). Defaults to all.

        Returns:
            `{date: path}` of each downloaded file.

        Raises:
            NotFoundError: If the run has no outputs yet, or none for a requested date.
        """
        urls = self._download_urls(run_id, dates)
        dest_dir = Path(dest_dir)
        return {
            date: self._stream_to(url, dest_dir, into_folder=True)
            for date, url in sorted(urls.items())
        }

    def download_output(self, run_id: str, dest_path: Union[str, Path], date: Optional[str] = None) -> Path:
        """Download one date's combined file.

        Args:
            run_id: The run.
            dest_path: Where to save the file.
            date: Which date (`YYYY-MM-DD`). May be left out if the run has only one.

        Returns:
            `dest_path`.

        Raises:
            ValueError: If `date` is left out and the run has several outputs.
            NotFoundError: If there's no output for the date.
        """
        urls = self._download_urls(run_id, [date] if date else None)
        if len(urls) != 1:
            raise ValueError(f"{run_id} has {len(urls)} outputs ({sorted(urls)}); pass date=...")
        return self._stream_to(next(iter(urls.values())), Path(dest_path))

    # -- helpers ---------------------------------------------------------------

    def _download_urls(self, run_id: str, dates: Optional[list]) -> dict:
        """The run's download links, for `dates` if given."""
        status = self.get_status(run_id)
        urls = status.download_urls or {}
        if not urls:
            raise NotFoundError(f"{run_id} has no downloadable outputs (status: {status.status})")
        if dates:
            missing = [d for d in dates if d not in urls]
            if missing:
                raise NotFoundError(f"No output for {missing}; available: {sorted(urls)}")
            urls = {d: urls[d] for d in dates}
        return urls

    def _stream_to(self, url: str, dest: Path, into_folder: bool = False) -> Path:
        """Stream a file to disk through a `.part` file, so an interrupted download leaves nothing behind.

        A download link redirects to the file itself; with `into_folder`, `dest` is a
        folder and the file keeps its own name (e.g. `join_20190115.nc`).
        """
        response = self.session.get(url, stream=True, timeout=self.timeout)
        response.raise_for_status()
        if into_folder:
            dest = dest / unquote(urlparse(response.url).path.rsplit("/", 1)[-1])
        dest.parent.mkdir(parents=True, exist_ok=True)
        part = dest.with_name(dest.name + ".part")
        with open(part, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)
        part.replace(dest)
        return dest

    def _request(self, method: str, path: str, **kwargs) -> requests.Response:
        """Call the API, turning an error response into the matching `JoinAPIError`."""
        response = self.session.request(method, f"{self.base_url}{path}", timeout=self.timeout, **kwargs)
        if response.ok:
            return response
        try:
            message = response.json().get("error", response.text)
        except ValueError:
            message = response.text
        error = {400: BadRequestError, 404: NotFoundError}.get(response.status_code)
        if error is None:
            error = ServerError if response.status_code >= 500 else JoinAPIError
        raise error(message, response.status_code, response.text)
