"""Exercise the destructive paths exclusively against temporary local storage."""

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from arctic_service.retention import retain_live
from arctic_service.service import make_app, storage
from arctic_service.settings import live_libraries


def test_seven_day_boundary_and_restart(tmp_path, monkeypatch):
    monkeypatch.setenv("ARCTIC_LIVE_LIBRARIES", "quotes_live")
    now = pd.Timestamp("2026-01-10T00:00:00Z")
    boundary = now - pd.Timedelta(days=7)
    frame = pd.DataFrame(
        {"value": [1, 2, 3]},
        index=pd.DatetimeIndex([boundary - pd.Timedelta(1, "ns"), boundary, now], name="ts"),
    )
    with storage("feed-test", str(tmp_path), seed=False) as (db, gateway):
        db.create_library("history").write("A", frame)
        lib = db.create_library("quotes_live")
        lib.write("A", frame)
        lib.write("B", frame.iloc[:1])
        with TestClient(make_app(db, "owner", gateway)) as api:
            api.headers["X-Datatailr-User"] = '{"name":"owner"}'
            assert api.post("/retention", json={"apply": True}).status_code == 409
            assert api.post("/retention", json={"apply": True, "libraries": ["history"]}).status_code == 409
            assert api.post("/retention", json={}).json()["applied"] is False
            assert len(db["quotes_live"].read("A").data) == 3
            assert len(retain_live(db, live_libraries(), apply=True, now=now)["changes"]) == 2
            latest = api.get("/libraries/quotes_live/A?page=0").json()
            assert latest["versions"] == [1]
            assert [row["value"] for row in latest["rows"]] == [2, 3]
            assert api.get("/libraries/quotes_live/A?version=0").status_code == 404
            assert api.get("/libraries/quotes_live").json() == ["A"]
            assert retain_live(db, live_libraries(), apply=True, now=now)["changes"] == []
    with storage("feed-test", str(tmp_path), seed=False) as (db, _):
        pd.testing.assert_frame_equal(db["quotes_live"].read("A").data, frame.iloc[1:])
        pd.testing.assert_frame_equal(db["history"].read("A").data, frame)


def test_explicit_live_only(monkeypatch):
    monkeypatch.delenv("ARCTIC_LIVE_LIBRARIES", raising=False)
    assert live_libraries() == []
    monkeypatch.setenv("ARCTIC_LIVE_LIBRARIES", "prices_live,history")
    with pytest.raises(ValueError):
        live_libraries()
