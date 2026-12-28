import pytest
from fastapi.testclient import TestClient

from workflow_orchestrator.orchestrator.engine import IN_FLIGHT, Orchestrator
from workflow_orchestrator.orchestrator.messages import publish
from workflow_orchestrator.orchestrator.service import Runner, create_app, render
from workflow_orchestrator.orchestrator.store import BlobStore

from .fakes import FakeBlob, FakeJobs

TRIGGER = {"job_to_start": "b", "run_key": ["product"], "when_all_finished": [{"job": "a"}]}


@pytest.fixture
def store():
    store = BlobStore("dev", blob=FakeBlob())
    store.write("triggers/b.json", TRIGGER)
    return store


def test_the_pages_show_the_state_and_escape_it(store):
    runner = Runner(Orchestrator(store, FakeJobs()), poll_seconds=60)
    publish("a", store=store, product="<script>")
    runner.cycle()
    with TestClient(create_app(runner)) as client:
        assert client.get("/health").text == "OK\n"
        assert client.get("/status").json()["runs"][0]["job"] == "b"
        page = client.get("/").text
    assert "&lt;script&gt;" in page and "<script>" not in page


def test_a_failed_run_is_listed_as_a_problem(store):
    jobs = FakeJobs()
    runner = Runner(Orchestrator(store, jobs))
    publish("a", store=store, product="gas")
    runner.cycle()
    assert "No problems." in render(runner.status())
    runner.cycle()
    jobs.finish("b", "failed")
    runner.cycle()
    page = render(runner.status())
    assert "No problems." not in page and "failed: run 101 is failed" in page


def test_the_api_page_describes_every_endpoint_and_field(store):
    app = create_app(Runner(Orchestrator(store, FakeJobs()), poll_seconds=60))
    with TestClient(app) as client:
        schema = client.get("/openapi.json").json()
        assert 'url: \'openapi.json\'' in client.get("/docs").text  # relative, for the /job/<env>/<name>/ prefix
    for status in ("waiting", "queued", *IN_FLIGHT, "completed", "failed", "dismissed"):
        assert f"| `{status}` |" in schema["info"]["description"]
    for path, methods in schema["paths"].items():
        assert methods["get"]["summary"] and methods["get"]["description"], path
    for name, model in schema["components"]["schemas"].items():
        for field, details in model["properties"].items():
            assert "description" in details or (name, field) == ("RunProblem", "status"), (name, field)


def test_an_error_ends_the_cycle_and_health_reports_no_progress(store):
    runner = Runner(Orchestrator(store, FakeJobs()), poll_seconds=0.01, stale_seconds=0)
    good, store._blob.ls = store._blob.ls, lambda prefix: 1 / 0
    runner.cycle()
    assert "ZeroDivisionError" in runner.error
    with TestClient(create_app(runner)) as client:
        assert client.get("/health").status_code == 503
    store._blob.ls = good
    runner.cycle()
    assert runner.error is None


def test_an_old_instance_goes_to_standby(store):
    old, new = (Runner(Orchestrator(store, FakeJobs())) for _ in range(2))
    old.cycle()
    new.cycle()
    old.cycle()
    assert old.standby and old.healthy() and not new.standby
