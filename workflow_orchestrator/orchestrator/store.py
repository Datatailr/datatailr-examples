"""JSON files in Datatailr blob storage.

Layout, below ``<root>/<environment>/``:

    triggers/    one file per trigger, written by the Workflow Rules app and deploy.py
    rule_changes/  one file per change in the app
    messages/    one new file per message, written by workflows and manage.py
    runs/        one file per workflow and run key, written by the orchestrator only
    processed/   messages that the orchestrator handled
    rejected/    messages that it could not use, with the reason
    owner.json   the orchestrator instance that is allowed to write
"""

from __future__ import annotations

import json
import os
from typing import Any

DEFAULT_ROOT = "workflow_orchestrator"


def current_environment() -> str:
    return (os.environ.get("DATATAILR_JOB_ENVIRONMENT") or "dev").lower()


class BlobStore:
    """The file operations that the orchestrator uses."""

    def __init__(self, environment: str | None = None, root: str | None = None, blob: Any = None):
        if blob is None:
            from datatailr import Blob

            blob = Blob()
        root = root or os.environ.get("ORCHESTRATOR_ROOT") or DEFAULT_ROOT
        self._blob = blob
        self._prefix = f"{root.strip('/')}/{environment or current_environment()}"

    def list(self, folder: str) -> list[str]:
        """The JSON files of a folder, oldest first. A missing folder is empty."""
        return list(self.versions(folder))

    def versions(self, folder: str) -> dict[str, tuple]:
        """The same files, each with a value that changes when the file changes.

        The time has a resolution of one second, so two writes in the same
        second can have the same value.
        """
        entries = [e for e in self._blob.ls(f"{self._prefix}/{folder}/") if e["is_file"]]
        entries.sort(key=lambda e: (e["last_modified"], e["name"]))
        return {
            f"{folder}/{e['name'].rsplit('/', 1)[-1]}": (e["last_modified"], e["size"])
            for e in entries
            if e["name"].endswith(".json")
        }

    def read(self, name: str) -> Any:
        return json.loads(self._blob.get(f"{self._prefix}/{name}"))

    def write(self, name: str, value: Any) -> None:
        self._blob.put(f"{self._prefix}/{name}", json.dumps(value, indent=2, sort_keys=True))

    def delete(self, name: str) -> None:
        self._blob.delete(f"{self._prefix}/{name}")
