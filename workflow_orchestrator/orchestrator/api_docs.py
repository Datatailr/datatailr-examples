"""The text and the response models of the service's API page (Swagger)."""

from __future__ import annotations

from typing import Any, Literal

from fastapi import FastAPI
from fastapi.openapi.docs import get_swagger_ui_html
from pydantic import BaseModel, Field

DESCRIPTION = """
This service starts a workflow when the workflows that it waits for are finished.

Each workflow announces its result in a message. A rule, also called a trigger, says which messages a workflow waits for.
The service reads new messages and rules every few seconds.

You cannot start a workflow or change a rule through this API. The endpoints only show what the service does.
To change a rule, use the Workflow Rules app.

## Connect a workflow

1. In the last task of your workflow, call `publish`. Use the exact name of the workflow.

   ```python
   from workflow_orchestrator.orchestrator import publish

   publish("build_features-daily", date="2026-01-31", product="gas")
   ```

2. Add a rule in the Workflow Rules app. Select the workflow to start and the workflows that it waits for.

3. In the workflow that the service starts, call `current_request`. It returns the values of this run.

   ```python
   from workflow_orchestrator.orchestrator import current_request

   key = current_request("predict-daily")["key"]
   # {"date": "2026-01-31", "product": "gas"}
   ```

## When a workflow starts

A rule has a run key, for example `date` and `product`. The run key is the list of message fields that identify one run.
The workflow starts one time for each combination of these values. A repeated message does not start it again.

If a rule names several workflows, all of them must finish with the same run key values.

Datatailr runs one instance of a workflow at a time. If the workflow is busy, the next run waits in a queue.

## Run status

| Status | Meaning | What you do |
|---|---|---|
| `waiting` | Some workflows are not finished. | Nothing. |
| `queued` | The run is ready, but the workflow is busy. | Nothing. |
| `starting` | The service asked Datatailr to start the run. | Nothing. |
| `running` | The run is active in Datatailr. | Nothing. |
| `completed` | The run finished. | Nothing. |
| `failed` | The run failed. Later workflows do not start. | Correct the cause, then use `rerun`. |
| `unknown` | The service cannot tell if the run started. | Look at the runs in Datatailr, then use `rerun` or `dismiss`. |
| `dismissed` | A person decided that this run is not necessary. | Nothing. |

## Decide about a run

Copy the `id` of the run from `/status`. Then use one of these commands in the folder of the example:

```bash
python manage.py rerun <id>      # start the run again
python manage.py dismiss <id>    # do not start it, or accept its failure
```

Do not use `rerun` for an `unknown` run before you look at its runs in Datatailr. The workflow can run twice.
"""

TAGS = [
    {"name": "Runs", "description": "What the service started, and what waits."},
    {"name": "Health", "description": "For monitoring."},
]


class RuleSummary(BaseModel):
    job_to_start: str = Field(description="The workflow that this rule starts.", examples=["predict-daily"])
    waits_for: list[str] = Field(
        description="The workflows that must finish first.",
        examples=[["build_features-daily", "compute_volatility-daily"]],
    )


class RunSummary(BaseModel):
    id: str = Field(
        description="The name of this run in `manage.py`.",
        examples=["predict-daily__2026-01-31_gas__972ef228b95b"],
    )
    job: str = Field(description="The workflow.", examples=["predict-daily"])
    key: dict[str, Any] = Field(
        description="The run key values.", examples=[{"date": "2026-01-31", "product": "gas"}]
    )
    status: Literal["waiting", "queued", "starting", "running", "completed", "failed", "unknown", "dismissed"] = Field(
        description="See the table of statuses at the top of this page."
    )
    run_id: int | None = Field(description="The run number in Datatailr. Empty before the start.", examples=[4078])
    attempt: int = Field(description="Starts at 1. Each `rerun` adds 1.", examples=[1])
    updated_at: str = Field(description="The time of the last change, in UTC.", examples=["2026-01-31T08:15:02+00:00"])
    error: str | None = Field(description="Why the run failed or is unknown.", examples=[None])


class RunProblem(BaseModel):
    id: str = Field(description="The name of this run in `manage.py`.")
    status: Literal["failed", "unknown"]
    error: str | None = Field(description="Why the run failed or is unknown.")


class FailedInput(BaseModel):
    job: str = Field(description="A workflow that a rule waits for.", examples=["load_prices-daily"])
    run_id: int = Field(description="The run number in Datatailr.", examples=[4073])
    state: str = Field(description="The final state in Datatailr.", examples=["failed"])


class Status(BaseModel):
    environment: str = Field(description="The Datatailr environment.", examples=["dev"])
    standby: bool = Field(description="True if a newer instance of this service took over. This one does nothing.")
    error: str | None = Field(description="Why the last cycle failed. Empty if it succeeded.", examples=[None])
    problems: dict[str, str] = Field(
        description="Subject and description of each current problem, for example an invalid rule.", examples=[{}]
    )
    failed_inputs: list[FailedInput] = Field(
        description="Failed runs of the last 24 hours that the service did not start itself."
    )
    triggers: list[RuleSummary] = Field(description="The rules that the service uses now.")
    runs_to_look_at: list[RunProblem] = Field(description="All runs that failed or are unknown.")
    total_runs: int = Field(description="The number of runs that the service knows.", examples=[8])
    runs: list[RunSummary] = Field(description="The 200 most recent runs. Open runs come first.")


def add_docs_page(app: FastAPI) -> None:
    """Serve /docs with a relative link, because Datatailr serves a job below /job/<env>/<name>/."""

    @app.get("/docs", include_in_schema=False)
    def docs():
        return get_swagger_ui_html(openapi_url="openapi.json", title=app.title)
