"""End-to-end checks using the real ArcticDB library, local gateway and API."""

import pandas as pd
import pytest
from fastapi.testclient import TestClient

from arctic_demo.backtest import SECTIONS, flatten_positions, restore_positions
from arctic_demo.client import ArcticClient
from arctic_demo.service import make_app, storage


@pytest.fixture
def client(tmp_path):
    with (
        storage("test-data", str(tmp_path), seed=False) as (db, gateway),
        TestClient(make_app(db, None, gateway)) as api,
    ):
        client = ArcticClient(local=True)

        def request(method, url, *, timeout, allow_redirects, params=None, **kwargs):
            # Translate requests' query encoding and redirect option to HTTPX.
            query = {k: v for k, v in (params or {}).items() if v is not None}
            return api.request(method, url, params=query, follow_redirects=allow_redirects, **kwargs)

        client.session.request = request
        yield client


def test_two_pass_backtest(client):
    future = {"contract": "F1", "size": -12}
    call = {"contract": "O1", "size": 50, "strike": 70, "cp": "C"}
    orders = [dict(call, size=-10, price=1.9), dict(future, size=2, price=0)]
    days = pd.DataFrame(
        [
            [[], [], []],
            [[call, future], orders, [dict(call, size=40), dict(future, size=-10)]],
        ],
        columns=SECTIONS,
        index=pd.date_range("2025-01-01", periods=2, tz="UTC", name="ts"),
    )
    client.write("positions", "run1", flatten_positions(days.iloc[:1]))
    saved = client.write("positions", "run1", flatten_positions(days.iloc[1:]), mode="append")
    assert saved["version"] == 1
    pnl = pd.DataFrame({"positions_version": saved["version"], "final_pnl": [0, -400]}, index=days.index)
    client.write("pnl", "run1", pnl)
    version = int(client.read("pnl", "run1").positions_version.iloc[-1])
    result = restore_positions(client.read("positions", "run1", version=version))
    pd.testing.assert_frame_equal(result, days, check_freq=False)
    earlier = restore_positions(client.read("positions", "run1", version=0))
    pd.testing.assert_frame_equal(earlier, days.iloc[:1], check_freq=False)
    call["unknown"] = 5
    with pytest.raises(ValueError, match="Unsupported"):
        flatten_positions(days)


def test_aggregate_strike_shards(client):
    ts = pd.DatetimeIndex(["2025-01-01T00:00:00Z"])
    parts = [pd.DataFrame({"strike": [k], "cp": ["P"], "price": [1.9]}, index=ts) for k in (70, 80)]
    saved = client.write_partitions("options", "JAN", parts, keys=["strike", "cp"])
    assert saved["version"] == 0
    assert list(client.read("options", "JAN").strike) == [70, 80]
    with pytest.raises(ValueError, match="unique"):
        client.write_partitions("options", "JAN", parts + parts, keys=["strike", "cp"], mode="replace")
    assert client.read("options", "JAN").attrs["version"] == 0
