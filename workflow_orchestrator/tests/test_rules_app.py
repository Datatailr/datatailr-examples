import json

import pytest
from fastapi.testclient import TestClient

from workflow_orchestrator.orchestrator.store import BlobStore
from workflow_orchestrator.rules_app.app import create_app
from workflow_orchestrator.rules_app.rules import Rules, from_form, to_form

from .fakes import FakeBlob

DANA = {"x-datatailr-user": json.dumps({"name": "dana"})}


def rule(job, *inputs, **changes):
    finished = [{"field": "status", "value": "finished"}]
    return {
        "job_to_start": job,
        "run_key": ["date"],
        "when_all_finished": [{"job": i, "conditions": finished} for i in inputs],
        **changes,
    }


@pytest.fixture
def store():
    return BlobStore("dev", blob=FakeBlob())


@pytest.fixture
def client(store):
    return TestClient(create_app(Rules(store), workflows=lambda: ["a", "b"]))


def add(client, *args, **kwargs):
    answer = client.post("/api/rules", json=rule(*args, **kwargs), headers=DANA)
    assert answer.status_code == 201, answer.text
    return answer.json()


def test_an_added_rule_is_a_trigger_file_that_the_service_reads(client, store):
    add(client, "b", "a")
    assert store.read("triggers/b.json") == {
        "job_to_start": "b",
        "run_key": ["date"],
        "when_all_finished": [{"job": "a", "match": {"status": "finished"}}],
    }


def test_every_change_records_who_made_it_and_the_old_rule(client):
    saved = add(client, "b", "a")
    url = f"/api/rules/{saved['file']}"
    changed = client.put(url, params={"revision": saved["revision"]}, json=rule("b", "a", "c"), headers=DANA).json()
    assert client.delete(url, params={"revision": changed["revision"]}, headers=DANA).status_code == 204
    overview = client.get("/api/rules").json()
    assert overview["rules"] == []
    assert [(c["action"], c["user"]) for c in overview["changes"]] == [
        ("deleted", "dana"),
        ("changed", "dana"),
        ("added", "dana"),
    ]
    assert len(overview["changes"][0]["before"]["when_all_finished"]) == 2


@pytest.mark.parametrize("method", ["put", "delete"])
def test_a_change_of_another_person_is_not_overwritten(client, store, method):
    saved = add(client, "b", "a")
    store.write("triggers/b.json", from_form(rule("b", "other")))
    body = {"json": rule("b", "a")} if method == "put" else {}
    answer = client.request(method, "/api/rules/b.json", params={"revision": saved["revision"]}, **body)
    assert answer.status_code == 409 and "Somebody else" in answer.json()["detail"]
    assert store.read("triggers/b.json")["when_all_finished"][0]["job"] == "other"


@pytest.mark.parametrize(
    ("bad", "text"),
    [
        (rule("b"), "at least one input"),
        (rule("", "a"), "job_to_start"),
        (rule("b", "b"), "cannot wait for itself"),
        (rule("b", "a", run_key=[]), "run_key"),
        (rule("a_x", "q"), "exists already"),
        (rule("start", "end"), "start → a-x → end → start"),
    ],
)
def test_a_wrong_rule_is_refused_with_the_reason(client, store, bad, text):
    add(client, "a-x", "start")
    add(client, "end", "a-x")
    answer = client.post("/api/rules", json=bad)
    assert answer.status_code == 422 and text in answer.json()["detail"], answer.text
    assert len(store.list("triggers")) == 2


def test_a_broken_file_is_shown_and_can_be_deleted(client, store):
    store.write("triggers/bad.json", {"job_to_start": "x"})
    store._blob.put("workflow_orchestrator/dev/triggers/worse.json", "{")
    rules = client.get("/api/rules").json()["rules"]
    assert all(r["error"] and r["rule"] is None for r in rules) and len(rules) == 2
    for r in rules:
        assert client.delete(f"/api/rules/{r['file']}", params={"revision": r["revision"]}).status_code == 204
    assert not store.list("triggers")


def test_conditions_keep_the_type_and_the_nesting():
    match = {"status": "finished", "details": {"rows": 5, "code": "5", "full": True, "tags": ["a"], "note": None}}
    data = {"job_to_start": "b", "run_key": ["date"], "when_all_finished": [{"job": "a", "match": match}]}
    form = to_form(data)
    assert {"field": "details.rows", "value": "5"} in form["when_all_finished"][0]["conditions"]
    assert {"field": "details.code", "value": '"5"'} in form["when_all_finished"][0]["conditions"]
    assert from_form(form) == data


def test_the_page_uses_the_prefix_of_the_platform(client):
    assert '<base href="/">' in client.get("/").text
    prefixed = TestClient(create_app(), root_path="/job/dev/workflow-rules")
    assert '<base href="/job/dev/workflow-rules/">' in prefixed.get("/").text


def test_a_failed_workflow_list_gives_a_clear_error(store):
    def broken():
        raise RuntimeError("secret detail")

    answer = TestClient(create_app(Rules(store), workflows=broken)).get("/api/workflows")
    assert answer.status_code == 502 and "secret" not in answer.text
