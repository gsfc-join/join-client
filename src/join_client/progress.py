"""Progress bars for a run (needs the `progress` extra, for `tqdm`)."""

from typing import Optional

from .base import BaseClient
from .models import RunStatus


def track_progress(
    client: BaseClient,
    run_id: str,
    poll_interval: float = 10.0,
    timeout: Optional[float] = None,
) -> RunStatus:
    """Wait for a run like `wait_for_completion`, drawing progress bars: one
    for the whole run, and one per source showing its stage.

    Works with `JoinClient` and `JoinClient.local(...)`.

    Args:
        client: The client the run was submitted with.
        run_id: The run.
        poll_interval: Seconds between status checks.
        timeout: Give up after this many seconds.

    Returns:
        The final status.

    Raises:
        TimeoutError: If `timeout` passes first.
    """
    try:
        from tqdm import tqdm
    except ImportError as exc:
        raise ImportError(
            "track_progress requires tqdm — install with "
            '`pip install "join-client[progress]"`'
        ) from exc

    overall_bar = tqdm(total=100, unit="%", desc=run_id, position=0)
    source_bars: dict = {}

    try:
        def _on_update(status: RunStatus) -> None:
            target = status.percent_complete if status.percent_complete is not None else 0.0
            if status.is_terminal and status.percent_complete is None:
                target = 100.0
            overall_bar.update(target - overall_bar.n)
            overall_bar.set_postfix(status=status.status)

            # A bar appears for each source the first time it reports progress.
            for source, info in status.source_progress.items():
                if source not in source_bars:
                    source_bars[source] = tqdm(
                        total=100, unit="%", desc=f"  {source}",
                        position=len(source_bars) + 1,
                    )
                bar = source_bars[source]
                percent = info.get("percent")
                bar.update((percent if percent is not None else 0.0) - bar.n)
                bar.set_postfix(stage=info.get("stage"))

        return client.wait_for_completion(
            run_id,
            poll_interval=poll_interval,
            timeout=timeout,
            on_update=_on_update,
        )
    finally:
        for bar in source_bars.values():
            bar.close()
        overall_bar.close()
