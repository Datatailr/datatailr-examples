"""The two platform calls of the orchestrator: list the runs of a workflow, and start it."""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Any

from .store import current_environment

# While a workflow has a run in one of these states, Datatailr refuses to start it.
# It also refuses after an expired run, but an older expired run changes nothing.
ACTIVE_STATES = {"pending", "starting", "running"}
SUCCESS_STATES = {"completed"}
FAILED_STATES = {"failed", "failed_after", "out_of_memory", "stopped", "expired"}

# Datatailr's answer when it did not start the workflow because of the state it is in.
_REFUSALS = ("already starting, running",)


class StartRefused(Exception):
    """Datatailr answered that it did not start the workflow. It is safe to try again."""


@dataclass(frozen=True)
class Run:
    id: int
    state: str
    submitted: datetime.datetime | None = None
    is_rerun: bool = False


class DatatailrJobs:
    def __init__(self, environment: str | None = None):
        self._environment = environment or current_environment()

    def _workflow(self, job: str) -> Any:
        from datatailr import Environment, Workflow

        return Workflow(name=job, environment=Environment(self._environment), get_existing=True)

    def runs(self, job: str) -> list[Run]:
        return [
            Run(
                id=int(run["run_id"]),
                state=str(run["state"]).lower(),
                submitted=run.get("submit_time") if isinstance(run.get("submit_time"), datetime.datetime) else None,
                is_rerun=run.get("original_run_id") not in (None, -1, run["run_id"]),
            )
            for run in self._workflow(job).runs(refresh=True)
        ]

    def start(self, job: str, run_date: str | None) -> None:
        """Start one run. Any exception except ``StartRefused`` leaves the result unknown."""
        started, answer = self._workflow(job).start(trigger_now=True, run_date=run_date, quiet=True)
        if not started:
            if any(text in str(answer) for text in _REFUSALS):
                raise StartRefused(str(answer))
            raise RuntimeError(str(answer))
