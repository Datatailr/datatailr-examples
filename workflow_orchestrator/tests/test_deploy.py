import json

from workflow_orchestrator.deploy import HERE, deploy_triggers, pull_triggers
from workflow_orchestrator.orchestrator.store import BlobStore

from .fakes import FakeBlob


def test_a_deploy_keeps_the_changes_of_the_app_unless_told_otherwise(tmp_path):
    store = BlobStore("dev", blob=FakeBlob())
    deploy_triggers(store=store)
    names = {f.name for f in (HERE / "triggers").glob("*.json")}
    assert {n.split("/")[1] for n in store.list("triggers")} == names

    changed = store.read("triggers/sample_predict-daily.json") | {"run_key": ["date"]}
    extra = changed | {"job_to_start": "extra"}
    store.write("triggers/sample_predict-daily.json", changed)
    store.write("triggers/extra.json", extra)
    deploy_triggers(store=store)
    assert store.read("triggers/sample_predict-daily.json") == changed and store.read("triggers/extra.json") == extra

    (tmp_path / "old.json").write_text("{}")
    pull_triggers(store=store, folder=tmp_path)
    assert {f.name for f in tmp_path.iterdir()} == names | {"extra.json"}
    assert json.loads((tmp_path / "sample_predict-daily.json").read_text()) == changed

    deploy_triggers(store=store, replace=True)
    assert len(store.list("triggers")) == len(names) and store.read("triggers/sample_predict-daily.json") != changed
