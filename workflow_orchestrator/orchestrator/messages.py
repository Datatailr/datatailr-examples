"""The functions that workflows call: announce a result, and read why they were started."""

from __future__ import annotations

import datetime
import json
import os
import time
import uuid
from typing import Any

from .store import BlobStore
from .triggers import record_prefix

PUBLISH_ATTEMPTS = 3
COMMAND_SUFFIX = "-command.json"  # marks a message from manage.py


def publish(job: str, *, status: str = "finished", store: Any = None, **fields: Any) -> str:
    """Announce that ``job`` finished. Call this in the last task of the workflow.

    ``fields`` describe the result, for example ``date="2026-01-31"`` and
    ``product="gas"``. Triggers match on them. The message is a new file, so it
    waits in blob storage while the orchestrator is down. If the file cannot be
    written, this function raises and the task fails, which makes the problem
    visible in the workflow.
    """
    message = {
        "job": job,
        "status": status,
        **fields,
        "run_id": os.environ.get("DATATAILR_BATCH_RUN_ID"),
        "sent_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    if "date" in fields:
        # The date becomes the run date of the next workflow.
        message["date"] = datetime.date.fromisoformat(str(fields["date"])).isoformat()
    json.dumps(message)  # fail before any retry if a field is not JSON
    return send(message, store)


def send(message: dict, store: Any = None) -> str:
    """Write one message file. A retry writes the same file, so it adds no second message."""
    store = store or BlobStore()
    suffix = COMMAND_SUFFIX if "command" in message else ".json"
    name = f"messages/{time.time_ns()}-{uuid.uuid4().hex}{suffix}"
    for attempt in range(1, PUBLISH_ATTEMPTS + 1):
        try:
            store.write(name, message)
            return name
        except Exception:
            if attempt == PUBLISH_ATTEMPTS:
                raise
            time.sleep(attempt)
    raise AssertionError("unreachable")


def current_request(job: str, store: Any = None) -> dict:
    """Why the orchestrator started this run of ``job``.

    Returns ``{"key": {...}, "messages": [...]}``: the run key values, and the
    messages that the run waited for. A Datatailr start carries no parameters
    except the run date, so the workflow reads the rest from its run record.
    Raises ``LookupError`` if the orchestrator did not start this run.
    """
    store = store or BlobStore()
    run_id = os.environ.get("DATATAILR_BATCH_RUN_ID", "")
    # The first run, when a person reruns a run of this workflow. Otherwise -1.
    original_id = os.environ.get("DATATAILR_BATCH_ARG_ORIGINAL_RUN_ID", "-1")
    if original_id in ("", "-1"):
        original_id = run_id
    names = [n for n in store.list("runs") if n.startswith(f"runs/{record_prefix(job)}")]
    for name in reversed(names):  # the newest change first
        record = store.read(name)
        if record["job"] != job:
            continue
        if record["run_id"] is not None:
            if str(record["run_id"]) in (run_id, original_id):
                return _request(record)
        elif record["status"] in ("starting", "unknown") and original_id == run_id:
            # The orchestrator learns the run id a moment after the start. It
            # starts one run of a job at a time, so one record can be in this state.
            if run_id.isdigit() and int(run_id) > record["last_run_before"]:
                return _request(record)
    raise LookupError(f"the orchestrator has no run record for this run of {job}")


def _request(record: dict) -> dict:
    return {"key": record["key"], "messages": list(record["inputs"].values())}
