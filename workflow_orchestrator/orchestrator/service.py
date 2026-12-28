"""The Datatailr service: runs the orchestrator in a thread and shows its state.

The service receives no messages over HTTP. The endpoints are read-only:

    /         a status page
    /status   the same data as JSON
    /health   fails if the orchestrator stopped making progress
    /docs     the API page, with an explanation of the service (see api_docs.py)
"""

from __future__ import annotations

import html
import logging
import os
import threading
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, PlainTextResponse

from . import api_docs
from .engine import OPEN, NotOwner, Orchestrator
from .jobs import DatatailrJobs
from .store import BlobStore, current_environment

log = logging.getLogger("workflow_orchestrator")

SHOWN_RECORDS = 200


class Runner:
    """Repeats ``step`` for ever. An error ends one cycle and not the service."""

    def __init__(self, orchestrator: Orchestrator, poll_seconds: float = 5, stale_seconds: float = 300, handover_seconds: float = 15):
        self.orchestrator = orchestrator
        self.poll_seconds = poll_seconds
        self.stale_seconds = stale_seconds
        # Longer than one save, so that the last save of an older instance is not missed.
        self.handover_seconds = handover_seconds
        self.standby = False
        self.error: str | None = None
        self.last_success = time.monotonic()
        self._claimed = False
        self._loaded = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="orchestrator", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=30)

    def cycle(self) -> None:
        try:
            if not self._claimed:
                self.orchestrator.claim()
                self._claimed = True
                self._stop.wait(self.handover_seconds)
            if not self._loaded:
                self.orchestrator.load()
                self._loaded = True
            self.orchestrator.step()
        except NotOwner as error:
            # Do not claim again: two instances would take turns for ever.
            log.warning("standby: %s", error)
            self.standby = True
        except Exception as error:
            log.exception("ALERT this cycle failed, the next one tries again")
            self.error = f"{type(error).__name__}: {error}"
        else:
            self.error = None
            self.last_success = time.monotonic()

    def _run(self) -> None:
        while not self._stop.is_set() and not self.standby:
            self.cycle()
            self._stop.wait(self.poll_seconds)

    def healthy(self) -> bool:
        if self.standby:
            return True
        return self._thread.is_alive() and time.monotonic() - self.last_success < self.stale_seconds

    def status(self) -> dict:
        records = list(self.orchestrator.records.values())
        records.sort(key=lambda r: (r["status"] in OPEN, r["updated_at"]), reverse=True)
        return {
            "environment": current_environment(),
            "standby": self.standby,
            "error": self.error,
            "problems": dict(self.orchestrator.problems),
            "failed_inputs": list(self.orchestrator.failures.values()),
            "triggers": [
                {"job_to_start": t.job_to_start, "waits_for": [i.job for i in t.inputs]}
                for t in list(self.orchestrator.triggers)
            ],
            "runs_to_look_at": [
                {k: r[k] for k in ("id", "status", "error")} for r in records if r["status"] in ("failed", "unknown")
            ],
            "total_runs": len(records),
            "runs": [
                {
                    k: r[k]
                    for k in ("id", "job", "key", "status", "run_id", "attempt", "updated_at", "error")
                }
                for r in records[:SHOWN_RECORDS]
            ],
        }


def create_app(runner: Runner) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI):
        runner.start()
        yield
        runner.stop()

    app = FastAPI(
        title="Workflow Orchestrator",
        description=api_docs.DESCRIPTION,
        openapi_tags=api_docs.TAGS,
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    api_docs.add_docs_page(app)

    @app.get(
        "/health",
        tags=["Health"],
        summary="Show if the service works",
        response_class=PlainTextResponse,
        responses={
            200: {"content": {"text/plain": {"example": "OK\n"}}},
            503: {
                "description": "No cycle succeeded in the last five minutes. The text gives the last error.",
                "content": {"text/plain": {"example": "no successful cycle: RuntimeError: timeout\n"}},
            },
        },
    )
    def health():
        """Returns `OK` if the service read its messages and rules in the last five minutes.

        A failed workflow does not change this result. To find failed workflows, use `/status`.
        """
        if runner.healthy():
            return PlainTextResponse("OK\n")
        return PlainTextResponse(f"no successful cycle: {runner.error}\n", status_code=503)

    @app.get("/status", tags=["Runs"], summary="Show all rules, runs and problems")
    def status() -> api_docs.Status:
        """Returns the current state of the service.

        Look at `error`, `problems`, `failed_inputs` and `runs_to_look_at` first.
        If all four are empty, no action is necessary.
        """
        return runner.status()

    @app.get("/", tags=["Runs"], summary="Open the status page", response_class=HTMLResponse)
    def index():
        """Shows the same data as `/status` on a page for the browser. The page reloads every 10 seconds."""
        return HTMLResponse(render(runner.status()))

    return app


def render(status: dict) -> str:
    def cell(value) -> str:
        return f"<td>{html.escape('' if value is None else str(value))}</td>"

    def table(columns: list[str], rows: list[list], empty: str) -> str:
        if not rows:
            return f"<p>{empty}</p>"
        head = "".join(f"<th>{c}</th>" for c in columns)
        body = "".join("<tr>" + "".join(map(cell, row)) + "</tr>" for row in rows)
        return f"<div class=scroll><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>"

    problems = [[subject, text] for subject, text in status["problems"].items()]
    if status["error"]:
        problems.insert(0, ["orchestrator", status["error"]])
    problems += [[f["job"], f"run {f['run_id']} is {f['state']}"] for f in status["failed_inputs"]]
    problems += [[r["id"], f"{r['status']}: {r['error']}"] for r in status["runs_to_look_at"]]
    runs = [
        [
            r["job"],
            ", ".join(f"{k}={v}" for k, v in r["key"].items()),
            r["status"],
            r["run_id"],
            r["attempt"],
            r["updated_at"][:19].replace("T", " "),
            r["error"],
            r["id"],
        ]
        for r in status["runs"]
    ]
    standby = "<p>This instance is on standby, because a newer one took over.</p>" if status["standby"] else ""
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<meta http-equiv="refresh" content="10"><title>Workflow Orchestrator</title>
<style>
body {{ font: 15px/1.5 system-ui, sans-serif; margin: 2rem; color: #1f2328; background: #f4f5f7; }}
a {{ color: #2563eb; }}
h1 {{ font-size: 1.4rem; }} h2 {{ font-size: 1.1rem; margin-top: 2rem; }}
.scroll {{ overflow-x: auto; }}
table {{ border-collapse: collapse; background: #fff; }}
th, td {{ text-align: left; padding: .45rem .9rem; border: 1px solid #d9dde3; white-space: nowrap; }}
th {{ background: #e9ecf0; }}
tbody tr:hover {{ background: #f8f9fb; }}
</style></head><body>
<h1>Workflow Orchestrator ({html.escape(status["environment"])})</h1>{standby}
<h2>Problems</h2>{table(["Subject", "Problem"], problems, "No problems.")}
<h2>Runs</h2>{table(["Workflow", "Run key", "Status", "Run", "Attempt", "Updated (UTC)", "Detail", "Record"], runs, "No runs yet.")}
<h2>Rules</h2><p><a href="../workflow-rules/">Change the rules</a></p>{table(["Start", "When these finished"], [[t["job_to_start"], ", ".join(t["waits_for"])] for t in status["triggers"]], "No rules yet.")}
</body></html>"""


def main(port) -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    orchestrator = Orchestrator(
        BlobStore(),
        DatatailrJobs(),
        confirm_seconds=float(os.environ.get("ORCHESTRATOR_CONFIRM_SECONDS", "120")),
    )
    runner = Runner(orchestrator, poll_seconds=float(os.environ.get("ORCHESTRATOR_POLL_SECONDS", "5")))
    uvicorn.run(create_app(runner), host="0.0.0.0", port=int(port), log_level="warning")
