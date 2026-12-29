"""The orchestrator: turns messages into run records, and run records into starts.

A run record moves through these states:

    waiting   some inputs are not finished
    queued    all inputs are finished, the workflow can start
    starting  saved before the start call, so a crash cannot hide a start
    running   the Datatailr run is known
    completed, failed, dismissed   final
    unknown   nobody can tell if the workflow started, a person decides

Each step can stop at any point and run again. Nothing is started from the
state "starting" or "unknown", so one record never starts two runs by itself.
"""

from __future__ import annotations

import datetime
import logging
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .jobs import ACTIVE_STATES, FAILED_STATES, SUCCESS_STATES, Run, StartRefused
from .messages import COMMAND_SUFFIX
from .triggers import Trigger, TriggerError, check_unique, parse_trigger, record_id

log = logging.getLogger("workflow_orchestrator")

IN_FLIGHT = ("starting", "running", "unknown")
OPEN = ("waiting", "queued", *IN_FLIGHT)

# Blob storage gives the time of a change in full seconds. A file that is read
# this long after its version was first seen cannot change without a new version.
SETTLE = datetime.timedelta(seconds=2)


class NotOwner(Exception):
    """A newer orchestrator instance took over."""


def _now() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


class Orchestrator:
    def __init__(
        self,
        store: Any,
        jobs: Any,
        *,
        clock: Callable[[], datetime.datetime] = _now,
        confirm_seconds: float = 120,
        watch_seconds: float = 60,
        failure_window_hours: float = 24,
    ):
        self._store = store
        self._jobs = jobs
        self._clock = clock
        self._confirm = datetime.timedelta(seconds=confirm_seconds)
        self._watch_every = datetime.timedelta(seconds=watch_seconds)
        self._failure_window = datetime.timedelta(hours=failure_window_hours)
        self._last_watch: datetime.datetime | None = None
        self._id = uuid.uuid4().hex
        self.records: dict[str, dict] = {}
        self.triggers: list[Trigger] = []
        self._cache: dict[str, dict] = {}  # the trigger files that were read before
        self._applied: list[Trigger] | None = None  # the triggers that the waiting records were compared with
        self.problems: dict[str, str] = {}
        self.failures: dict[tuple[str, int], dict] = {}
        self._failed_at: dict[tuple[str, int], datetime.datetime | None] = {}

    # --- one instance -----------------------------------------------------

    def claim(self) -> None:
        """Become the only writer. An older instance stops before its next save."""
        self._store.write("owner.json", {"id": self._id, "since": self._clock().isoformat()})

    def load(self) -> None:
        """Load the run records. Wait after ``claim``, because an older instance can still finish one save."""
        names = self._store.list("runs")
        with ThreadPoolExecutor(max_workers=8) as pool:
            records = list(pool.map(self._store.read, names))
        self.records = {record["id"]: record for record in records}

    def _check_owner(self) -> None:
        if self._store.read("owner.json")["id"] != self._id:
            raise NotOwner("a newer orchestrator instance took over")

    # --- one cycle --------------------------------------------------------

    def step(self) -> None:
        self._check_owner()
        if self._load_triggers():
            self._apply_changed_triggers()
            self._handle_messages()
        else:
            self._handle_messages(COMMAND_SUFFIX)  # the decisions of a person do not wait
        jobs = sorted({r["job"] for r in self.records.values() if r["status"] in OPEN})
        self._forget_problems("job ", jobs)
        for job in jobs:
            try:
                self._advance(job)
                self._problem(f"job {job}", None)
            except NotOwner:
                raise
            except Exception as error:
                # One broken job must not stop the others. The next cycle tries again.
                self._problem(f"job {job}", f"{type(error).__name__}: {error}")
        self._watch_sources()

    def _load_triggers(self) -> bool:
        """Load the triggers. If one is invalid, the messages of workflows wait, so that none is lost."""
        try:
            self.triggers = check_unique(self._read_triggers())
        except ValueError as error:
            self._problem("triggers", f"messages wait until this is fixed: {error}")
            return False
        self._problem("triggers", None)
        return True

    def _read_triggers(self) -> list[Trigger]:
        """Read only the files that are new or changed since the last cycle."""
        now = self._clock()
        versions = self._store.versions("triggers")
        self._cache = {n: c for n, c in self._cache.items() if versions.get(n) == c["version"]}

        def read(name: str) -> None:
            seen = self._cache.get(name, {}).get("seen", now)
            trigger = parse_trigger(self._store.read(name), name)
            self._cache[name] = {
                "version": versions[name],
                "trigger": trigger,
                "seen": seen,
                "settled": now - seen >= SETTLE,
            }

        changed = [n for n in versions if not self._cache.get(n, {}).get("settled")]
        if changed:
            with ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(read, changed))  # list() raises the first error
        return [self._cache[name]["trigger"] for name in versions]

    def _apply_changed_triggers(self) -> None:
        """Compare the waiting records with the new triggers, because no message may arrive for them."""
        if self.triggers == self._applied:
            return
        triggers = {t.job_to_start: t for t in self.triggers}
        for record in [r for r in self.records.values() if r["status"] == "waiting" and r["job"] in triggers]:
            trigger = triggers[record["job"]]
            if set(record["key"]) == set(trigger.run_key):
                self._complete(record, trigger, list(record["inputs"].values()))
            else:
                self._move(record, trigger)
        self._applied = self.triggers

    def _move(self, record: dict, trigger: Trigger) -> None:
        """The run key changed, so the messages of this record belong to another record."""
        try:
            moves = [
                (trigger.key_of(message), accepted, message)
                for message in record["inputs"].values()
                if (accepted := [i for i in trigger.inputs if i.accepts(message)])
            ]
        except TriggerError:
            return  # a message has no value for the new run key, a person decides
        if not moves:
            return
        for key, accepted, message in moves:
            self._add_inputs(trigger, key, accepted, message)
        self._check_owner()
        self._store.delete(f"runs/{record['id']}.json")
        del self.records[record["id"]]

    # --- messages ---------------------------------------------------------

    def _handle_messages(self, suffix: str = "") -> None:
        for name in self._store.list("messages"):
            if not name.endswith(suffix):
                continue
            try:
                message = self._store.read(name)
            except ValueError as error:
                self._archive(name, None, f"not JSON: {error}")
                continue
            self._archive(name, message, self._handle(message, name))

    def _handle(self, message: Any, name: str) -> str | None:
        """Apply one message. Returns the reason if a part of it could not be used."""
        if not isinstance(message, dict):
            return "a message must be a JSON object"
        if "command" in message:
            return self._command(message, name)
        reasons = []
        for trigger in self.triggers:
            accepted = [i for i in trigger.inputs if i.accepts(message)]
            if not accepted:
                continue
            try:
                key = trigger.key_of(message)
            except TriggerError as error:
                reasons.append(str(error))
                continue
            self._add_inputs(trigger, key, accepted, message)
        return "; ".join(reasons) or None

    def _add_inputs(self, trigger: Trigger, key: dict, accepted: list, message: dict) -> None:
        rid = record_id(trigger.job_to_start, key)
        record = self.records.get(rid) or {
            "id": rid,
            "job": trigger.job_to_start,
            "key": key,
            "inputs": {},
            "status": "waiting",
            "attempt": 1,
            "run_id": None,
            "last_run_before": None,
            "created_at": self._clock().isoformat(),
            "queued_at": None,
            "started_at": None,
            "error": None,
            "person_decides": False,
            "commands": [],
            "past_attempts": [],
        }
        if record["status"] != "waiting":
            log.info("%s is already %s, a repeated message changes nothing", rid, record["status"])
            return
        inputs = {**record["inputs"], **{i.label: message for i in accepted}}
        self._complete({**record, "inputs": inputs}, trigger, [])

    def _complete(self, record: dict, trigger: Trigger, messages: list[dict]) -> None:
        """Save the record. If all inputs are there, the workflow can start.

        ``messages`` arrived for older versions of the trigger. A message that
        no input accepts now stays in the record while it waits, because the
        trigger can change again.
        """
        found = {i.label: message for i in trigger.inputs for message in messages if i.accepts(message)}
        inputs = {**found, **record["inputs"]}
        labels = [i.label for i in trigger.inputs]
        if all(label in inputs for label in labels):
            record = {**record, "status": "queued", "queued_at": self._clock().isoformat()}
            inputs = {label: inputs[label] for label in labels}
        elif inputs == self.records.get(record["id"], {}).get("inputs"):
            return
        self._save({**record, "inputs": inputs})

    def _command(self, message: dict, name: str) -> str | None:
        """``rerun`` and ``dismiss``, sent by a person with manage.py."""
        command, record = message["command"], self.records.get(str(message.get("record")))
        if record is None:
            return f"no run record {message.get('record')!r}"
        if name in record["commands"]:
            return None  # applied before a crash, the file was not archived yet
        change: dict[str, Any] = {"commands": [*record["commands"], name], "error": None}
        if command == "rerun" and record["status"] not in ("queued", "starting", "running"):
            attempt = {k: record[k] for k in ("attempt", "status", "run_id", "started_at")}
            change |= {
                "status": "queued",
                "queued_at": self._clock().isoformat(),
                "attempt": record["attempt"] + 1,
                "past_attempts": [*record["past_attempts"], attempt],
                "run_id": None,
                "last_run_before": None,
                "started_at": None,
                "person_decides": False,
            }
        elif command == "dismiss" and record["status"] in ("waiting", "queued", "unknown", "failed"):
            change |= {"status": "dismissed"}
        else:
            return f"cannot {command} {record['id']}, its status is {record['status']}"
        log.info("%s: %s", command, record["id"])
        self._save({**record, **change})
        return None

    def _archive(self, name: str, message: Any, reason: str | None) -> None:
        file = name.rsplit("/", 1)[-1]
        if reason is None:
            self._store.write(f"processed/{file}", message)
        else:
            log.error("ALERT message %s was rejected: %s", file, reason)
            self._store.write(f"rejected/{file}", {"reason": reason, "message": message})
        self._store.delete(name)

    # --- starts -----------------------------------------------------------

    def _advance(self, job: str) -> None:
        records = [r for r in self.records.values() if r["job"] == job]
        in_flight = [r for r in records if r["status"] in IN_FLIGHT]
        queued = [r for r in records if r["status"] == "queued"]
        if not in_flight and not queued:
            return
        runs = self._jobs.runs(job)
        for record in in_flight:
            self._reconcile(record, runs)
        if any(self.records[r["id"]]["status"] in IN_FLIGHT for r in in_flight):
            return  # one run of a workflow at a time, the others stay queued
        # A new start is the only way to learn if an expired run still blocks the workflow.
        if queued and not any(run.state in ACTIVE_STATES for run in runs):
            self._start(min(queued, key=lambda r: (r["queued_at"], r["id"])), runs)

    def _start(self, record: dict, runs: list[Run]) -> None:
        last = max((run.id for run in runs), default=0)
        record = {
            **record,
            "status": "starting",
            "last_run_before": last,
            "started_at": self._clock().isoformat(),
            "error": None,
        }
        self._save(record)
        date = record["key"].get("date") or next(
            (m["date"] for m in record["inputs"].values() if m.get("date")), None
        )
        try:
            self._jobs.start(record["job"], date)
        except StartRefused as error:
            if any(run.id > last for run in self._jobs.runs(record["job"])):
                # Datatailr refused, but a new run exists. It can be this start
                # after a retry, or a run that a person started.
                self._unknown(record, f"a new run appeared while Datatailr refused the start: {error}", True)
            else:
                self._save({**record, "status": "queued", "started_at": None, "error": str(error)})
                newest = max(runs, key=lambda run: run.id, default=None)
                if newest and newest.state == "expired":
                    # This does not end by itself, so show it as a problem.
                    raise StartRefused(f"run {newest.id} is expired, and Datatailr starts no new run: {error}") from None
            return
        except Exception as error:
            log.warning("the start of %s gave no clear answer: %s", record["id"], error)
            self._save({**record, "error": str(error)})
            return
        log.info("started %s", record["id"])

    def _reconcile(self, record: dict, runs: list[Run]) -> None:
        """Compare a record that is in flight with the actual runs of the workflow."""
        if record["run_id"] is None:
            if record["person_decides"]:
                return
            new = [run for run in runs if run.id > record["last_run_before"] and not run.is_rerun]
            if len(new) > 1:
                self._unknown(record, f"several new runs exist: {sorted(run.id for run in new)}", True)
                return
            if not new:
                age = self._clock() - datetime.datetime.fromisoformat(record["started_at"])
                if record["status"] == "starting" and age > self._confirm:
                    self._unknown(record, record["error"] or "the start was not confirmed and no run exists")
                return
            record = {**record, "run_id": new[0].id, "status": "running", "error": None}
            self._save(record)
        run = next((run for run in runs if run.id == record["run_id"]), None)
        if run is None:
            if record["status"] != "unknown":
                self._unknown(record, f"run {record['run_id']} does not exist any more")
        elif run.state in SUCCESS_STATES:
            self._save({**record, "status": "completed", "error": None})
        elif run.state in FAILED_STATES:
            log.error("ALERT %s failed: run %s is %s", record["id"], run.id, run.state)
            self._save({**record, "status": "failed", "error": f"run {run.id} is {run.state}"})
        elif record["status"] != "running":
            self._save({**record, "status": "running", "error": None})

    def _unknown(self, record: dict, reason: str, person_decides: bool = False) -> None:
        log.error("ALERT %s needs a decision: %s", record["id"], reason)
        self._save({**record, "status": "unknown", "error": reason, "person_decides": person_decides})

    # --- failures of workflows that somebody else starts --------------------

    def _watch_sources(self) -> None:
        """A crashed workflow sends no message, so look at the runs of each input."""
        now = self._clock()
        if self._last_watch is not None and now - self._last_watch < self._watch_every:
            return
        self._last_watch = now
        known = {
            (record["job"], run_id)
            for record in self.records.values()
            for run_id in (record["run_id"], *(attempt["run_id"] for attempt in record["past_attempts"]))
        }
        jobs = sorted({i.job for t in self.triggers for i in t.inputs})
        self._forget_problems("input ", jobs)
        for key, submitted in list(self._failed_at.items()):
            old = submitted is not None and now - submitted >= self._failure_window
            if old or key[0] not in jobs:
                del self._failed_at[key], self.failures[key]
        for job in jobs:
            try:
                runs = self._jobs.runs(job)
            except Exception as error:
                self._problem(f"input {job}", f"{type(error).__name__}: {error}")
                continue
            self._problem(f"input {job}", None)
            for run in runs:
                recent = run.submitted is None or now - run.submitted < self._failure_window
                seen = (job, run.id) in known or (job, run.id) in self.failures
                if run.state in FAILED_STATES and recent and not seen:
                    log.error("ALERT %s failed: run %s is %s", job, run.id, run.state)
                    self._failed_at[job, run.id] = run.submitted
                    self.failures[job, run.id] = {"job": job, "run_id": run.id, "state": run.state}

    # --- helpers ----------------------------------------------------------

    def _save(self, record: dict) -> None:
        self._check_owner()
        record = {**record, "updated_at": self._clock().isoformat()}
        self._store.write(f"runs/{record['id']}.json", record)
        self.records[record["id"]] = record

    def _forget_problems(self, prefix: str, jobs: list[str]) -> None:
        """Remove the problems of workflows that nobody looks at any more."""
        for subject in list(self.problems):
            if subject.startswith(prefix) and subject.removeprefix(prefix) not in jobs:
                self._problem(subject, None)

    def _problem(self, subject: str, text: str | None) -> None:
        if text is None:
            self.problems.pop(subject, None)
        elif self.problems.get(subject) != text:
            log.error("ALERT %s: %s", subject, text)
            self.problems[subject] = text
