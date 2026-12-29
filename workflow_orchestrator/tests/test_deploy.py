import json

import pytest

from workflow_orchestrator.deploy import HERE, access, deploy_triggers, pull_triggers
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


def test_only_the_deploying_user_has_access_unless_a_group_is_named(monkeypatch):
    datatailr = pytest.importorskip("datatailr")
    owner, group = datatailr.User.__new__(datatailr.User), datatailr.Group.__new__(datatailr.Group)
    monkeypatch.setattr(datatailr.User, "signed_user", staticmethod(lambda: owner))
    monkeypatch.setattr(datatailr.Group, "get", staticmethod({"research": group}.__getitem__))
    assert access({}) == access({"ORCHESTRATOR_GROUP": " "}) == {}

    permissions = access({"ORCHESTRATOR_GROUP": "research"})["acl"].permissions
    opened = {permission.value for permission, who in permissions.items() if any(w is group for w in who)}
    assert opened == {"read", "access"} and len(permissions) == 5
    assert all(any(w is owner for w in who) for who in permissions.values())
    with pytest.raises(KeyError):
        access({"ORCHESTRATOR_GROUP": "reserch"})
