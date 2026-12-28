"""Read and change the trigger files. The app shows a trigger as a rule."""

from __future__ import annotations

import datetime
import hashlib
import json
import logging
import re
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from workflow_orchestrator.orchestrator.triggers import TriggerError, check_unique, parse_trigger

log = logging.getLogger("workflow_rules")

SHOWN_CHANGES = 10


class Conflict(Exception):
    """Another person changed the rule after this one was loaded."""


class NotFound(LookupError):
    """The rule does not exist."""


class Rules:
    def __init__(self, store: Any):
        self._store = store
        self._lock = threading.Lock()  # one change at a time in this app

    # --- read -------------------------------------------------------------

    def all(self) -> list[dict]:
        """Every rule file, also the ones that the service cannot use."""
        names = self._store.list("triggers")
        with ThreadPoolExecutor(max_workers=8) as pool:
            rules = list(pool.map(self._read, names))
        seen: dict[str, str] = {}
        for rule in rules:
            job = (rule["rule"] or {}).get("job_to_start")
            if job in seen:
                rule["error"] = f"Another rule already starts {job}."
            elif job:
                seen[job] = rule["file"]
        return sorted(rules, key=lambda r: (r["rule"] or {}).get("job_to_start", r["file"]))

    def _read(self, name: str) -> dict:
        file = name.rsplit("/", 1)[-1]
        try:
            data = self._store.read(name)
        except ValueError as error:
            return {"file": file, "revision": "", "rule": None, "error": f"The file is not valid JSON: {error}"}
        rule = {"file": file, "revision": revision(data), "rule": None, "error": None}
        try:
            parse_trigger(data, file)
            return {**rule, "rule": to_form(data)}
        except TriggerError as error:
            return {**rule, "error": str(error)}

    def changes(self) -> list[dict]:
        names = self._store.list("rule_changes")[-SHOWN_CHANGES:]
        with ThreadPoolExecutor(max_workers=8) as pool:
            return list(pool.map(self._store.read, reversed(names)))

    # --- change -----------------------------------------------------------

    def create(self, form: dict, user: str) -> dict:
        with self._lock:
            data = from_form(form)
            job = data["job_to_start"]
            file = f"{re.sub(r'[^A-Za-z0-9.-]+', '-', job)}.json"
            current = self.all()
            taken = {normalized((r["rule"] or {}).get("job_to_start", "")) for r in current}
            if normalized(job) in taken or any(r["file"] == file for r in current):
                raise TriggerError(f"A rule for {job} exists already. Change that rule.")
            return self._write(file, data, None, current, user, "added")

    def update(self, file: str, form: dict, expected: str, user: str) -> dict:
        with self._lock:
            data = from_form(form)
            current = self.all()
            before = self._expect(file, expected, current)
            if before["rule"] and before["rule"]["job_to_start"] != data["job_to_start"]:
                raise TriggerError("A rule cannot change the workflow that it starts. Add a new rule.")
            return self._write(file, data, before["rule"], current, user, "changed")

    def delete(self, file: str, expected: str, user: str) -> None:
        with self._lock:
            before = self._expect(file, expected, self.all())
            self._store.delete(f"triggers/{file}")
            self._record("deleted", file, before["rule"], None, user)

    def _expect(self, file: str, expected: str, current: list[dict]) -> dict:
        found = next((r for r in current if r["file"] == file), None)
        if found is None:
            raise NotFound("This rule does not exist any more. Somebody deleted it.")
        if found["revision"] != expected:
            raise Conflict("Somebody else changed this rule after you opened it. Open it again to see the change.")
        return found

    def _write(self, file: str, data: dict, before: dict | None, current: list, user: str, action: str) -> dict:
        trigger = parse_trigger(data, "The rule")
        others = [
            parse_trigger(from_form(r["rule"]), r["file"]) for r in current if r["rule"] and r["file"] != file
        ]
        check_unique([trigger, *others])
        loop = find_loop({t.job_to_start: [i.job for i in t.inputs] for t in [*others, trigger]}, trigger.job_to_start)
        if loop:
            raise TriggerError(f"These workflows would wait for each other: {' → '.join(loop)}.")
        self._store.write(f"triggers/{file}", data)
        after = to_form(data)
        self._record(action, file, before, after, user)
        return {"file": file, "revision": revision(data), "rule": after, "error": None}

    def _record(self, action: str, file: str, before: dict | None, after: dict | None, user: str) -> None:
        now = datetime.datetime.now(datetime.timezone.utc)
        change = {
            "at": now.isoformat(),
            "user": user,
            "action": action,
            "job": (after or before or {}).get("job_to_start", file),
            "before": from_form(before) if before else None,
            "after": from_form(after) if after else None,
        }
        try:
            self._store.write(f"rule_changes/{now:%Y%m%dT%H%M%S%f}-{uuid.uuid4().hex[:8]}.json", change)
        except Exception:
            # The rule is saved, so do not tell the person that it failed.
            log.exception("could not record this change: %s", change)


def revision(data: Any) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()[:16]


def normalized(job: str) -> str:
    """Datatailr treats names as equal if they differ only in case and punctuation."""
    return re.sub(r"[^a-z0-9]+", "-", job.lower()).strip("-")


def find_loop(waits_for: dict[str, list[str]], start: str) -> list[str]:
    """The path from ``start`` back to itself, or an empty list."""
    stack, visited = [[start]], set()
    while stack:
        path = stack.pop()
        for job in waits_for.get(path[-1], []):
            if job == start:
                return [*path, start][::-1]
            if job not in visited:
                visited.add(job)
                stack.append([*path, job])
    return []


# --- the form ---------------------------------------------------------------
# A trigger holds nested JSON in "match". The form shows it as a list of
# conditions, for example details.library = options.


def to_form(data: dict) -> dict:
    return {
        "job_to_start": data["job_to_start"],
        "run_key": data["run_key"],
        "when_all_finished": [
            {
                "job": i["job"],
                "conditions": [
                    {"field": field, "value": _to_text(value)}
                    for field, value in _flatten(i.get("match", {"status": "finished"}))
                ],
            }
            for i in data["when_all_finished"]
        ],
    }


def from_form(form: dict) -> dict:
    inputs = []
    for item in form["when_all_finished"]:
        match: dict = {}
        for condition in item["conditions"]:
            _set(match, condition["field"].strip(), _from_text(condition["value"].strip()))
        inputs.append({"job": item["job"].strip(), "match": match})
    return {
        "job_to_start": form["job_to_start"].strip(),
        "run_key": [field.strip() for field in form["run_key"]],
        "when_all_finished": inputs,
    }


def _flatten(match: dict, prefix: str = "") -> list[tuple[str, Any]]:
    result = []
    for key, value in match.items():
        if "." in key:
            raise TriggerError(f"The field name {key!r} contains a dot. Change this rule in its file.")
        if isinstance(value, dict) and value:
            result += _flatten(value, f"{prefix}{key}.")
        else:
            result.append((f"{prefix}{key}", value))
    return result


def _set(match: dict, field: str, value: Any) -> None:
    *parents, last = field.split(".")
    if not all([*parents, last]):
        raise TriggerError("Each condition needs a field name.")
    for parent in parents:
        match = match.setdefault(parent, {})
        if not isinstance(match, dict):
            raise TriggerError(f"The conditions for {field} contradict each other.")
    if last in match:
        raise TriggerError(f"Two conditions use the field {field}.")
    match[last] = value


def _to_text(value: Any) -> str:
    """Text stays as it is. Text that looks like a number gets quotation marks."""
    if isinstance(value, str) and value and value == value.strip() and _from_text(value) == value:
        return value
    return json.dumps(value)


def _from_text(text: str) -> Any:
    """``5`` and ``true`` are JSON values, as they are in a message. Other text is text."""
    if not text:
        raise TriggerError("Each condition needs a value.")
    try:
        return json.loads(text)
    except ValueError:
        return text
