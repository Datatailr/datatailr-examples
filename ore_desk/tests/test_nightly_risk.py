import importlib.util
import sys
from pathlib import Path

import datatailr
import pytest

from ore_desk.common import book
from ore_desk.common.store import LocalStore

WORKFLOW_FILE = Path(__file__).resolve().parents[1] / "workflows" / "nightly_risk.py"


def as_dicts(trades):
    return [trade.model_dump(mode="json") for trade in trades]


@pytest.fixture(scope="module")
def run():
    """One full risk run of the sample book, computed with ORE."""
    pytest.importorskip("ORE")
    from ore_desk.common.constants import COMMODITIES
    from ore_desk.common.scenarios import SCENARIOS
    from ore_desk.workflows import nightly_risk as nr

    trades = as_dicts(book.sample_book())
    return nr.build_run(
        nr.compute_values(trades),
        [nr.compute_sensitivities(trades, name) for name in COMMODITIES],
        [nr.compute_stress(trades, scenario.name) for scenario in SCENARIOS],
        "20250210T220000Z",
    )


def test_run_has_12_trades_3_sensitivities_and_5_stress_rows(run):
    assert (len(run["trades"]), len(run["sensitivities"]), len(run["stress"])) == (12, 3, 5)
    assert run["market_date"] == "2025-02-10" and run["run_time"] == "20250210T220000Z"


def test_total_is_the_sum_of_the_trade_prices(run):
    assert run["total"] == pytest.approx(sum(trade["price"] for trade in run["trades"]))
    assert {"trade_id", "product", "commodity", "price"} <= set(run["trades"][0])


def test_each_sensitivity_has_buckets_that_sum_to_its_delta(run):
    for block in run["sensitivities"]:
        assert block["unit"] in ("MMBtu", "bbl") and len(block["delta_by_expiry"]) >= 6
        assert sum(delta for _, delta in block["delta_by_expiry"]) == pytest.approx(block["delta_total"], rel=0.05)
        assert block["vega"] != 0


def test_stress_pnl_is_the_change_from_the_base_total(run):
    by_name = {row["scenario"]: row for row in run["stress"]}
    assert by_name["Gas up"]["pnl"] != 0
    assert by_name["Gas up"]["pnl"] == pytest.approx(by_name["Gas up"]["total"] - run["total"])
    assert by_name["Gas up"]["pnl"] * by_name["Gas down"]["pnl"] < 0  # the book is not gas neutral


def test_empty_book_gives_an_empty_run():
    from ore_desk.workflows import nightly_risk as nr

    run = nr.build_run(nr.compute_values([]), [], [], "20250210T220000Z")
    assert run["total"] == 0 and run["trades"] == [] and run["sensitivities"] == [] and run["stress"] == []


def test_empty_book_needs_no_ore_for_sensitivities_and_stress():
    from ore_desk.workflows import nightly_risk as nr

    block = nr.compute_sensitivities([], "NYMEX:NG")
    assert (block["delta_total"], block["vega"], block["delta_by_expiry"]) == (0, 0, [])
    assert nr.compute_stress([], "Gas up") == {"scenario": "Gas up", "total": 0, "pnl": 0}


def test_publish_writes_the_run_and_the_latest_copy(tmp_path):
    from ore_desk.workflows import nightly_risk as nr

    store = LocalStore(tmp_path)
    run = nr.build_run([], [], [], "20250210T220000Z")
    key = nr.save_run(store, run)
    assert key == "ore-desk/risk/20250210T220000Z.json"
    assert store.get_json(key) == run and store.get_json(nr.LATEST_KEY) == run


def test_tasks_run_as_plain_functions_in_a_chain(tmp_path, monkeypatch):
    pytest.importorskip("ORE")
    from ore_desk.workflows import nightly_risk as nr

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ORE_DESK_STORE", "local")
    valued = nr.value_book(nr.load_book())
    key = nr.publish(valued, [nr.sensitivities(valued, "ICE:B")], [nr.stress_scenario(valued, "Oil down")])
    saved = LocalStore(tmp_path / ".ore_desk_data").get_json(key)
    assert len(saved["trades"]) == 12 and saved["stress"][0]["scenario"] == "Oil down"


def test_workflow_has_its_name_version_resources_and_requirements(monkeypatch, tmp_path):
    given = {}

    def record(**kwargs):
        given.update(kwargs)
        return lambda function: function

    monkeypatch.setattr(datatailr, "workflow", record)
    monkeypatch.chdir(tmp_path)  # not the repository root
    spec = importlib.util.spec_from_file_location("copy_of_nightly_risk", WORKFLOW_FILE)
    copy = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, copy)
    spec.loader.exec_module(copy)
    given.pop("schedule")  # its repr calls the platform
    assert given["name"] == "ORE Desk Nightly Risk"
    assert given["python_version"] == "3.12"
    assert given["resources"] == datatailr.Resources(memory="4g", cpu=2)
    assert Path(given["python_requirements"]).is_file()
    assert "budget" not in given


# ---- one bad trade must not stop the run

WEEKEND_APO = dict(product="apo", commodity="NYMEX:CL", quantity=1000, option_type="call", position="long",
                   strike=70, start="2025-11-22", end="2025-11-23")  # a valid ticket with no pricing day


def test_a_trade_that_ore_cannot_price_is_reported_and_the_rest_is_valued():
    pytest.importorskip("ORE")
    from ore_desk.workflows import nightly_risk as nr

    trades = as_dicts(book.sample_book())
    trades.append({"trade_id": "BAD-1", "ticket": WEEKEND_APO, "added_by": "t", "added_at": "2025-02-10T00:00:00Z"})
    values = nr.compute_values(trades)
    bad = [row for row in values if row["trade_id"] == "BAD-1"][0]
    assert bad["price"] is None and bad["error"]
    assert sum(row["price"] is not None for row in values) == 12
    priced = nr.priced_trades(trades, values)
    assert len(priced) == 12
    run = nr.build_run(values, [nr.compute_sensitivities(priced, "NYMEX:CL")], [nr.compute_stress(priced, "Oil down")], "20250210T220000Z")
    assert run["failed"] == [{"trade_id": "BAD-1", "error": bad["error"]}]
    assert run["total"] == pytest.approx(sum(row["price"] for row in values if row["price"] is not None))
    assert run["stress"][0]["pnl"] != 0


def test_a_saved_trade_that_no_longer_validates_is_reported_in_the_run(tmp_path, monkeypatch):
    pytest.importorskip("ORE")
    from ore_desk.workflows import nightly_risk as nr

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ORE_DESK_STORE", "local")
    store = LocalStore(tmp_path / ".ore_desk_data")
    trades = as_dicts(book.sample_book())
    trades[0]["ticket"]["expiry"] = "2020-01-01"
    store.put_json(book.BOOK_KEY, trades)
    valued = nr.value_book(nr.load_book())
    saved = store.get_json(nr.publish(valued, [], []))
    assert len(saved["trades"]) == 11
    assert saved["failed"][0]["trade_id"] == "NG-OPT-01" and "market date" in saved["failed"][0]["error"]


def test_a_run_with_no_failure_has_an_empty_failed_list():
    from ore_desk.workflows import nightly_risk as nr

    assert nr.build_run([], [], [], "20250210T220000Z")["failed"] == []
