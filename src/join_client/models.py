"""What submitting a run and checking on it return."""

from dataclasses import dataclass, field, fields
from typing import Optional


def _from_dict(cls, data: dict):
    """Build `cls` from a response, ignoring fields it doesn't have."""
    known = {f.name for f in fields(cls)}
    return cls(**{k: v for k, v in data.items() if k in known})


@dataclass
class SubmitResponse:
    """What `submit` returns."""

    run_id: str
    """The new run's id, for `get_status`, `wait_for_completion` and `download_outputs`."""

    @classmethod
    def from_dict(cls, data: dict) -> "SubmitResponse":
        """Build it from the API's response."""
        return _from_dict(cls, data)


#: Statuses that mean the run is over.
TERMINAL_STATUSES = ("complete", "partial", "failed")


@dataclass
class RunStatus:
    """A run's status."""

    run_id: str
    """The run's id."""

    status: str
    """"running", "complete" (every source succeeded), "partial" (some
    failed; the outputs hold the rest) or "failed"."""

    start_date: Optional[str] = None
    """The first date."""

    end_date: Optional[str] = None
    """The last date."""

    sources: list = field(default_factory=list)
    """The sources requested."""

    date_results: dict = field(default_factory=dict)
    """`{source: {date: {"status": "success" | "failed", "error": ...}}}` for
    each date finished so far."""

    failed_sources: dict = field(default_factory=dict)
    """`{source: reason}` for sources with no successful date."""

    percent_complete: Optional[float] = None
    """0-100, over every source and date."""

    source_progress: dict = field(default_factory=dict)
    """`{source: {"stage": ..., "percent": ...}}`: each source's current
    stage ("Prepare", "Regrid" or "done") and progress."""

    download_urls: dict = field(default_factory=dict)
    """`{date: link}` to each date's combined file, once the run is over.
    The links don't expire. For local runs, these are file paths."""

    created_at: Optional[str] = None
    """When the run was submitted."""

    updated_at: Optional[str] = None
    """When the status last changed."""

    @property
    def is_terminal(self) -> bool:
        """Whether the run is over (complete, partial or failed)."""
        return self.status in TERMINAL_STATUSES

    @classmethod
    def from_dict(cls, data: dict) -> "RunStatus":
        """Build it from the API's response."""
        return _from_dict(cls, {k: v for k, v in data.items() if v is not None})
