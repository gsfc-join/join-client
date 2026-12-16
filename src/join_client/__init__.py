"""Python client for JOIN: combine observations from several sources on one grid.

    from join_client import JoinClient, lis_grid

    client = JoinClient()                                   # in the cloud, through the JOIN API
    client = JoinClient.local(workdir="./join-data")        # on this machine, with Dask

    run = client.submit(lis_grid(...), start_date="2019-01-15", sources=["amsr2", "viirs"])
    client.wait_for_completion(run.run_id)
    client.download_outputs(run.run_id, "./outputs")
"""

from .auth import earthdata_token
from .client import DEFAULT_BASE_URL, JoinClient
from .exceptions import BadRequestError, JoinAPIError, NotFoundError, ServerError
from .grid import grid_spec_from_lis_file, grid_spec_from_wps, lis_grid, projected_grid
from .models import RunStatus, SubmitResponse

__all__ = [
    "JoinClient", "DEFAULT_BASE_URL", "earthdata_token",
    "lis_grid", "projected_grid", "grid_spec_from_lis_file", "grid_spec_from_wps",
    "RunStatus", "SubmitResponse",
    "JoinAPIError", "BadRequestError", "NotFoundError", "ServerError",
]
