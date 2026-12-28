"""The web app. The orchestrator service reads a changed rule in its next cycle."""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from workflow_orchestrator.orchestrator.api_docs import add_docs_page
from workflow_orchestrator.orchestrator.store import BlobStore, current_environment
from workflow_orchestrator.orchestrator.triggers import TriggerError

from .rules import Conflict, NotFound, Rules

log = logging.getLogger("workflow_rules")

STATIC = Path(__file__).resolve().parent / "static"

DESCRIPTION = """
This app shows and changes the rules of the Workflow Orchestrator service.
A rule says which workflow to start, and which workflows must finish first.
The service uses a changed rule in its next cycle, after a few seconds.

A change does not affect runs that are already queued or started.
"""


class Condition(BaseModel):
    field: str = Field(description="A message field. Use a dot for a nested field.", examples=["details.library"])
    value: str = Field(description='The value. Write "5" with quotation marks for text.', examples=["options"])


class RuleInput(BaseModel):
    job: str = Field(description="A workflow that must finish first.", examples=["build_features-daily"])
    conditions: list[Condition] = Field(
        description="What its message must contain.", examples=[[{"field": "status", "value": "finished"}]]
    )


class Rule(BaseModel):
    job_to_start: str = Field(description="The workflow to start.", examples=["predict-daily"])
    run_key: list[str] = Field(
        description="The message fields that identify one run. The workflow starts one time for each combination.",
        examples=[["date", "product"]],
    )
    when_all_finished: list[RuleInput] = Field(description="All of these workflows must finish first.")


class SavedRule(BaseModel):
    file: str = Field(description="The name of the rule file.", examples=["predict-daily.json"])
    revision: str = Field(description="Changes each time that the rule changes. Send it back with an update.")
    rule: Rule | None = Field(description="Empty if the file is not valid.")
    error: str | None = Field(description="Why the service cannot use this file.")


class Change(BaseModel):
    at: str = Field(description="The time in UTC.")
    user: str = Field(description="The person who made the change.")
    action: str = Field(description="`added`, `changed` or `deleted`.")
    job: str = Field(description="The workflow that the rule starts.")
    before: dict | None = Field(description="The rule before the change.")
    after: dict | None = Field(description="The rule after the change.")


class Overview(BaseModel):
    environment: str = Field(description="The Datatailr environment.", examples=["dev"])
    rules: list[SavedRule]
    changes: list[Change] = Field(description="The ten most recent changes, the newest first.")


def user_name(request: Request) -> str:
    """Datatailr puts the signed-in user in this header. On a laptop there is none."""
    try:
        name = json.loads(request.headers.get("x-datatailr-user", "null")).get("name")
    except (ValueError, AttributeError):
        return "local"
    return name if isinstance(name, str) and name else "local"


def deployed_workflows() -> list[str]:
    from datatailr import Workflow

    jobs = Workflow.ls(environment=current_environment())
    return sorted({job.get("display_name") or job["name"] for job in jobs})


def create_app(rules: Rules | None = None, workflows: Callable[[], list[str]] = deployed_workflows) -> FastAPI:
    app = FastAPI(title="Workflow Rules", description=DESCRIPTION, docs_url=None, redoc_url=None)
    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    add_docs_page(app)

    def current() -> Rules:
        nonlocal rules
        if rules is None:
            rules = Rules(BlobStore())
        return rules

    for error, code in ((TriggerError, 422), (Conflict, 409), (NotFound, 404)):
        app.add_exception_handler(error, lambda _, e, code=code: JSONResponse({"detail": str(e)}, status_code=code))

    @app.get("/", include_in_schema=False)
    def index(request: Request):
        base = request.scope.get("root_path", "").rstrip("/") + "/"
        return HTMLResponse((STATIC / "index.html").read_text().replace("__BASE__", base))

    @app.get("/health", response_class=PlainTextResponse, summary="Show if the app works")
    def health():
        return "OK\n"

    @app.get("/api/rules", summary="Show all rules and the recent changes")
    def list_rules() -> Overview:
        return Overview(environment=current_environment(), rules=current().all(), changes=current().changes())

    @app.get("/api/workflows", summary="List the names of the deployed workflows")
    def list_workflows() -> list[str]:
        try:
            return workflows()
        except Exception as error:
            log.exception("cannot list the workflows")
            raise HTTPException(502, "Datatailr did not return the list of workflows.") from error

    @app.post("/api/rules", summary="Add a rule", status_code=201)
    def add_rule(rule: Rule, request: Request) -> SavedRule:
        """Refuses the rule if one exists for this workflow, or if workflows would wait for each other."""
        return SavedRule(**current().create(rule.model_dump(), user_name(request)))

    @app.put("/api/rules/{file}", summary="Change a rule")
    def change_rule(file: str, revision: str, rule: Rule, request: Request) -> SavedRule:
        """Send the `revision` that you received with the rule. If somebody else changed it, the answer is 409."""
        return SavedRule(**current().update(file, rule.model_dump(), revision, user_name(request)))

    @app.delete("/api/rules/{file}", summary="Delete a rule", status_code=204)
    def delete_rule(file: str, request: Request, revision: str = "") -> None:
        """The workflow no longer starts by itself. Runs that are already queued still start."""
        current().delete(file, revision, user_name(request))

    return app


app = create_app()
