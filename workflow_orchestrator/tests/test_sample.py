"""Runs the sample workflows locally with the Datatailr SDK, started by the orchestrator."""

import json
from types import SimpleNamespace
from uuid import UUID

import pytest

datatailr = pytest.importorskip("datatailr")

from workflow_orchestrator.deploy import HERE  # noqa: E402
from workflow_orchestrator.orchestrator.engine import Orchestrator  # noqa: E402
from workflow_orchestrator.orchestrator.store import BlobStore  # noqa: E402
from workflow_orchestrator.orchestrator.triggers import load_directory  # noqa: E402

from .fakes import FakeBlob, FakeJobs  # noqa: E402


def test_the_sample_chain_predicts_both_products_and_reports_once(monkeypatch):
    from datatailr.scheduler import batch

    from workflow_orchestrator.workflows import sample

    blob = FakeBlob()
    monkeypatch.setattr(datatailr, "Blob", lambda: blob)
    monkeypatch.setattr(sample, "Blob", lambda: blob)
    store = BlobStore("dev", blob=blob)
    for name, content in load_directory(HERE / "triggers").items():
        store.write(f"triggers/{name}", content)

    sample.load_prices_daily(local_run=True, run_date="2026-01-31")
    jobs = FakeJobs()
    orchestrator = Orchestrator(store, jobs)
    orchestrator.claim()
    orchestrator.load()
    functions = {"sample_" + "_".join(f.__name__.split("_")[:-1]) + "-daily": f for f in sample.WORKFLOWS}
    done = 0
    for _ in range(20):
        orchestrator.step()
        for job, run_date in jobs.starts[done:]:
            # A local run invents a run id. On Datatailr it is the id that runs() shows.
            run_id = SimpleNamespace(hex=str(jobs.all[job][-1].id))
            monkeypatch.setattr(batch, "uuid", SimpleNamespace(uuid4=lambda: run_id, UUID=UUID))
            functions[job](local_run=True, run_date=run_date)
            jobs.finish(job)
            done += 1
    assert done == 7
    predictions = [name.rsplit("/", 1)[-1] for name in blob.files if "/predictions/" in name]
    assert sorted(predictions) == ["2026-01-31_gas.json", "2026-01-31_oil.json"]
    reports = [data for name, (_, data) in blob.files.items() if name.endswith("/reports/2026-01-31.json")]
    assert len(reports) == 1 and sorted(json.loads(reports[0])) == ["gas", "oil"]
    assert {r["status"] for r in orchestrator.records.values()} == {"completed"}
