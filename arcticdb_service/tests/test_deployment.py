"""Check access and build real job definitions without submitting them."""

from contextlib import nullcontext
from unittest.mock import Mock

import datatailr
import pytest
from datatailr import Group, User
from datatailr._remote_client.utils import Config
from datatailr.scheduler import Job, Workflow
from datatailr.utils import list_to_env_vars
from fastapi.testclient import TestClient

import deploy
from arctic_service import service
from arctic_service.arctic_client import ArcticClient
from arctic_service.service import make_app, storage
from arctic_service.settings import storage_bucket


def test_environment_specific_store():
    assert storage_bucket("arcticdb-5", "dev") == "arcticdb-5-dev"
    assert storage_bucket("team", "prod") == "team-prod"
    with pytest.raises(ValueError):
        storage_bucket("../private", "dev")
    with pytest.raises(ValueError):
        storage_bucket("team", "test")


def test_cross_environment_read(monkeypatch):
    monkeypatch.setenv("DATATAILR_JOB_NAME", "workstation")
    monkeypatch.setenv("DATATAILR_JOB_ENVIRONMENT", "dev")
    config = Mock()
    config.get_base_url.return_value = "https://example.org"
    config.get_jwt_cookie.return_value = "test"
    monkeypatch.setattr(Config, "load", lambda: config)
    db = ArcticClient(service="arcticdb-5", environment="prod")
    assert db.url == "https://example.org/job/prod/arcticdb-5/"
    db.session.request = Mock()
    with pytest.raises(PermissionError):
        db.retain_live(apply=True, libraries=["quotes_live"])
    db.session.request.assert_not_called()
    assert ArcticClient(service="arcticdb-5").url == "http://arcticdb-5/"


def test_reader_writer_and_owner(monkeypatch, tmp_path):
    monkeypatch.setenv("ARCTIC_READ_GROUP", "research")
    monkeypatch.setenv("ARCTIC_WRITE_GROUP", "feeds")
    monkeypatch.setenv("ARCTIC_LIVE_LIBRARIES", "quotes_live")
    memberships = {"writer": ["feeds"], "reader": ["research"], "other": []}
    monkeypatch.setattr(datatailr, "User", lambda name: Mock(groups=memberships[name]))
    with (
        storage("shared", str(tmp_path), seed=False) as (db, gateway),
        TestClient(make_app(db, "owner", gateway)) as api,
    ):
        url = "/libraries/quotes_live/JAN"
        body = {"rows": [{"ts": "2000-01-01T00:00:00Z", "price": 10.0}]}
        api.headers["X-Datatailr-User"] = '{"name":"other","groups":["feeds"]}'
        assert api.get("/").status_code == 403
        api.headers["X-Datatailr-User"] = '{"name":"reader"}'
        assert api.get("/").status_code == 200
        assert api.post(url, json=body).status_code == 403
        api.headers["X-Datatailr-User"] = '{"name":"writer"}'
        assert api.post(url, json=body).status_code == 200
        assert api.get(url).status_code == 200
        assert api.post(url + "?mode=replace", json=body).status_code == 409
        policy = {"apply": True, "libraries": ["quotes_live"]}
        assert api.post("/retention", json=policy).status_code == 403
        api.headers["X-Datatailr-User"] = '{"name":"owner"}'
        assert api.post("/retention", json=policy).json()["applied"]
        assert api.get(url).status_code == 404


def test_deployment(monkeypatch):
    owner = User(name="demo", id=42, first_name="Demo", last_name="User", email="demo@example.org", groups=[])
    monkeypatch.setattr(User, "signed_user", lambda: owner)
    monkeypatch.setattr(
        datatailr, "Group", lambda name: Group(name, members=[], group_id=1 if name == "feeds" else 2)
    )
    monkeypatch.setenv("ARCTIC_READ_GROUP", "research")
    monkeypatch.setenv("ARCTIC_WRITE_GROUP", "feeds")
    monkeypatch.setenv("ARCTIC_LIVE_LIBRARIES", "quotes_live")
    monkeypatch.setenv("ARCTIC_PREFIX", "sandbox")
    jobs = []

    def capture(job, **kwargs):
        job.to_dict()
        jobs.append(job)
        return True, "dry run"

    monkeypatch.setattr(Job, "__run_command__", Mock(side_effect=AssertionError("Unexpected submission")))
    monkeypatch.setattr(Job, "run", capture)
    monkeypatch.setattr(Workflow, "run", capture)
    for target in ("all", "verify", "retention"):
        deploy.deploy(target)
    service, app, verify, retention = jobs
    assert list_to_env_vars(service.to_dict()["env"])["ARCTIC_PREFIX"] == "sandbox"
    assert app.app_section == "ArcticDB"
    assert all(job.environment.value == "dev" for job in jobs)
    for job in (service, app):
        groups = job.acl.to_cli_command()["groups"]
        assert set(groups.split(",")) == {"research:r", "feeds:r", "research:a", "feeds:a"}
    assert not verify.to_dict()["schedule"] and retention.to_dict()["schedule"] == "0 0 0 * * *"


@pytest.mark.parametrize("environment,seed", [("dev", True), ("pre", False), ("prod", False)])
def test_promoted_service_uses_runtime_prefix(monkeypatch, environment, seed):
    monkeypatch.setenv("DATATAILR_JOB_ENVIRONMENT", environment)
    monkeypatch.setenv("ARCTIC_OWNER", "owner")
    monkeypatch.setenv("ARCTIC_PREFIX", "sandbox")
    monkeypatch.setenv("ARCTIC_SEED", "1")
    store = Mock(return_value=nullcontext((Mock(), Mock())))
    monkeypatch.setattr(service, "storage", store)
    monkeypatch.setattr("uvicorn.run", Mock())
    service.main(8100)
    store.assert_called_once_with(f"sandbox-{environment}", seed=seed)
