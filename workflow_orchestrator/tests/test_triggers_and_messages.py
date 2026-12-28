import json

import pytest

from workflow_orchestrator.orchestrator import messages
from workflow_orchestrator.orchestrator.jobs import DatatailrJobs, StartRefused
from workflow_orchestrator.orchestrator.messages import publish
from workflow_orchestrator.orchestrator.store import BlobStore
from workflow_orchestrator.orchestrator.triggers import (
    TriggerError,
    load_directory,
    parse_trigger,
    record_id,
)

from .fakes import FakeBlob

GOOD = {"job_to_start": "b", "run_key": ["date"], "when_all_finished": [{"job": "a", "match": {"status": "finished"}}]}


@pytest.mark.parametrize(
    "change",
    [
        {"job_to_start": ""},
        {"run_key": []},
        {"run_key": "date"},
        {"run_key": ["date", "date"]},
        {"when_all_finished": []},
        {"when_all_finished": [{"job": "b"}]},
        {"when_all_finished": [{"job": "a"}, {"job": "a"}]},
        {"when_all_finished": [{"job": "a", "matches": {}}]},
        {"when_any_finished": []},
    ],
)
def test_invalid_triggers_are_refused(change):
    parse_trigger(GOOD, "good.json")
    with pytest.raises(TriggerError, match="bad.json"):
        parse_trigger({**GOOD, **change}, "bad.json")


def test_two_files_cannot_start_the_same_workflow(tmp_path):
    for name in ("one.json", "two.json"):
        (tmp_path / name).write_text(json.dumps(GOOD))
    with pytest.raises(TriggerError, match="two trigger files"):
        load_directory(tmp_path)


def test_match_looks_into_nested_fields():
    data = {**GOOD, "when_all_finished": [{"job": "a", "match": {"details": {"library": "options"}}}]}
    (wanted,) = parse_trigger(data, "t").inputs
    assert wanted.accepts({"job": "a", "details": {"library": "options", "rows": 3}})
    assert not wanted.accepts({"job": "a", "details": {"library": "futures"}})
    assert not wanted.accepts({"job": "other", "details": {"library": "options"}})


def test_record_ids_are_safe_and_differ():
    a, b = record_id("j", {"p": "a/b c"}), record_id("j", {"p": "a_b c"})
    assert a != b and "/" not in a and " " not in a


def test_publish_retries_with_the_same_file(monkeypatch):
    monkeypatch.setattr(messages.time, "sleep", lambda _: None)
    blob = FakeBlob()
    blob.failures = 2
    publish("a", store=BlobStore("dev", blob=blob), date="2026-01-31")
    assert len(blob.files) == 1


def test_publish_fails_when_the_message_cannot_be_stored(monkeypatch):
    monkeypatch.setattr(messages.time, "sleep", lambda _: None)
    blob = FakeBlob()
    blob.failures = 3
    with pytest.raises(RuntimeError):
        publish("a", store=BlobStore("dev", blob=blob))


def test_publish_refuses_a_date_that_is_not_a_date():
    with pytest.raises(ValueError):
        publish("a", store=BlobStore("dev", blob=FakeBlob()), date="31/01/2026")


@pytest.mark.parametrize(
    ("answer", "error"),
    [("The job(s) x are building/failed to build or are already starting, running, pending", StartRefused), ("timed out", RuntimeError)],
)
def test_only_a_clear_refusal_counts_as_refused(monkeypatch, answer, error):
    class Workflow:
        def start(self, **_):
            return False, answer

    monkeypatch.setattr(DatatailrJobs, "_workflow", lambda self, job: Workflow())
    with pytest.raises(error):
        DatatailrJobs("dev").start("x", "2026-01-31")


def test_the_order_of_the_run_key_fields_does_not_make_another_run():
    assert record_id("b", {"date": "2026-01-31", "product": "gas"}) == record_id(
        "b", {"product": "gas", "date": "2026-01-31"}
    )
