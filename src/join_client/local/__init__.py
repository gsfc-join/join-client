"""Run the pipeline on this machine, in parallel with Dask. A request is
checked exactly as the API checks it (`join_core.runs.parse_run`), and each
step is the same function the cloud services call (`join_core.tasks`).

- client.py: `LocalClient`: starts Dask, submits runs, reports status, copies outputs.
- plan.py:   the Dask task graph for a run: which task runs for each source and date.
- status.py: a run's status, worked out from its Dask tasks.
"""

from .client import LocalClient, local_defaults

__all__ = ["LocalClient", "local_defaults"]
