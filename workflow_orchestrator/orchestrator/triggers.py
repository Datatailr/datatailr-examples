"""Triggers: which workflow to start, and which finished messages it waits for."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_MISSING = object()


class TriggerError(ValueError):
    """A trigger file that the orchestrator cannot use."""


@dataclass(frozen=True)
class Input:
    job: str
    match: dict

    @property
    def label(self) -> str:
        """Identifies this input in a run record, whatever its position in the file."""
        return f"{self.job} {json.dumps(self.match, sort_keys=True)}"

    def accepts(self, message: dict) -> bool:
        return message.get("job") == self.job and _contains(message, self.match)


@dataclass(frozen=True)
class Trigger:
    job_to_start: str
    run_key: tuple[str, ...]
    inputs: tuple[Input, ...]

    def key_of(self, message: dict) -> dict[str, Any]:
        """The run key values of a message. Raises ``TriggerError`` if one is missing."""
        key = {}
        for field in self.run_key:
            value = _lookup(message, field)
            if value is _MISSING or value is None or isinstance(value, (dict, list)):
                raise TriggerError(
                    f"the message has no single value for the run_key field {field!r} of {self.job_to_start}"
                )
            key[field] = value
        return key


def record_id(job: str, key: dict[str, Any]) -> str:
    """A readable and unique file name for one workflow and one run key, in any order of the fields."""
    digest = hashlib.sha256(json.dumps([job, key], sort_keys=True).encode()).hexdigest()[:12]
    values = "_".join(_slug(str(value)) for _, value in sorted(key.items()))
    return f"{_slug(job)}__{values[:80]}__{digest}"


def record_prefix(job: str) -> str:
    return f"{_slug(job)}__"


def parse_trigger(data: Any, source: str) -> Trigger:
    def fail(problem: str):
        raise TriggerError(f"{source}: {problem}")

    if not isinstance(data, dict):
        fail("a trigger must be a JSON object")
    unknown = set(data) - {"job_to_start", "run_key", "when_all_finished"}
    if unknown:
        fail(f"unknown fields {sorted(unknown)}")
    job = data.get("job_to_start")
    if not isinstance(job, str) or not job:
        fail("job_to_start must be the name of a workflow")
    run_key = data.get("run_key")
    if not isinstance(run_key, list) or not run_key or not all(isinstance(f, str) and f for f in run_key):
        fail("run_key must be a list of message fields")
    if len(set(run_key)) != len(run_key):
        fail("run_key names a field twice")
    raw_inputs = data.get("when_all_finished")
    if not isinstance(raw_inputs, list) or not raw_inputs:
        fail("when_all_finished must be a list with at least one input")
    inputs = []
    for raw in raw_inputs:
        if not isinstance(raw, dict) or set(raw) - {"job", "match"}:
            fail("each input must be an object with the fields job and match")
        if not isinstance(raw.get("job"), str) or not raw["job"]:
            fail("each input needs the name of a job")
        if raw["job"] == job:
            fail(f"{job} cannot wait for itself")
        match = raw.get("match", {"status": "finished"})
        if not isinstance(match, dict):
            fail("match must be an object")
        inputs.append(Input(raw["job"], match))
    if len({i.label for i in inputs}) != len(inputs):
        fail("when_all_finished names an input twice")
    return Trigger(job, tuple(run_key), tuple(inputs))


def check_unique(triggers: list[Trigger]) -> list[Trigger]:
    """One workflow has one trigger, because the run key decides that it starts once."""
    seen = set()
    for trigger in triggers:
        if trigger.job_to_start in seen:
            raise TriggerError(f"two trigger files start {trigger.job_to_start}")
        seen.add(trigger.job_to_start)
    return triggers


def load_directory(path: Path) -> dict[str, dict]:
    """Read and validate the trigger files of the repo. Returns file name -> content."""
    files = {}
    for file in sorted(path.glob("*.json")):
        try:
            files[file.name] = json.loads(file.read_text())
        except ValueError as error:
            raise TriggerError(f"{file.name}: {error}") from error
    check_unique([parse_trigger(data, name) for name, data in files.items()])
    return files


def _slug(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9.-]+", "-", text)


def _lookup(message: dict, field: str) -> Any:
    value: Any = message
    for part in field.split("."):
        if not isinstance(value, dict) or part not in value:
            return _MISSING
        value = value[part]
    return value


def _contains(message: Any, match: Any) -> bool:
    if isinstance(match, dict):
        return isinstance(message, dict) and all(
            key in message and _contains(message[key], value) for key, value in match.items()
        )
    return type(message) is type(match) and message == match
