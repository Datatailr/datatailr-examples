"""In-memory stand-ins for blob storage and for the Datatailr scheduler."""

from __future__ import annotations

import datetime

from workflow_orchestrator.orchestrator.jobs import ACTIVE_STATES, Run, StartRefused


class Crash(BaseException):
    """The process stops here. Not an Exception, so no handler can catch it."""


class CrashPoint:
    """Stops the process before or after the n-th operation that has an effect."""

    def __init__(self):
        self.count, self.at, self.after = 0, None, False

    def around(self, effect):
        self.count += 1
        hit = self.count == self.at
        if hit and not self.after:
            raise Crash
        result = effect()
        if hit:
            raise Crash
        return result


class FakeBlob:
    def __init__(self, crash=None):
        self.files: dict[str, tuple[int, bytes]] = {}
        self.tick = 0
        self.same_second = False  # writes get the time of the write before
        self.reads: list[str] = []
        self.crash = crash or CrashPoint()
        self.failures = 0  # the next n writes fail

    def ls(self, prefix):
        return [
            {"name": name, "is_file": True, "last_modified": modified, "size": len(data)}
            for name, (modified, data) in self.files.items()
            if name.startswith(prefix)
        ]

    def get(self, name):
        self.reads.append(name)
        if name not in self.files:
            raise RuntimeError(f"no blob {name}")
        return self.files[name][1]

    def put(self, name, data):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("blob storage is down")

        def write():
            self.tick += not self.same_second
            self.files[name] = (self.tick, data.encode())

        self.crash.around(write)

    def delete(self, name):
        self.crash.around(lambda: self.files.pop(name, None))


class FakeJobs:
    """Follows the scheduler: one active run for each workflow, increasing run ids."""

    def __init__(self, crash=None):
        self.all: dict[str, list[Run]] = {}
        self.starts: list[tuple[str, str | None]] = []
        self.next_id = 100
        self.crash = crash or CrashPoint()
        self.lose_answer = False
        self.lose_request = False
        self.broken: set[str] = set()

    def runs(self, job):
        if job in self.broken:
            raise RuntimeError(f"cannot list {job}")
        return list(self.all.get(job, []))

    def start(self, job, run_date):
        runs = self.all.get(job, [])
        if any(run.state in ACTIVE_STATES for run in runs) or (runs and runs[-1].state == "expired"):
            raise StartRefused("already starting, running, pending or expired")
        if self.lose_request:
            raise RuntimeError("timeout")

        def begin():
            self.starts.append((job, run_date))
            self.add(job, "running")

        self.crash.around(begin)
        if self.lose_answer:
            raise RuntimeError("timeout")

    def add(self, job, state, **fields):
        self.next_id += 1
        self.all.setdefault(job, []).append(Run(self.next_id, state, **fields))
        return self.next_id

    def finish(self, job, state="completed"):
        self.all[job] = [
            Run(r.id, state, r.submitted, r.is_rerun) if r.state in ACTIVE_STATES else r for r in self.all[job]
        ]


class Clock:
    def __init__(self):
        self.now = datetime.datetime(2026, 1, 31, 8, tzinfo=datetime.timezone.utc)

    def __call__(self):
        return self.now

    def forward(self, seconds):
        self.now += datetime.timedelta(seconds=seconds)
