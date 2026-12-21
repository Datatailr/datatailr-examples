import ast
import inspect
from pathlib import Path

import pytest
from datatailr.excel.type_check import validate_excel_addin_annotations

import valuation_desk
from valuation_desk.common import desk as tools
from valuation_desk.common.prices import SnapshotPrices
from valuation_desk.common.store import MemoryStore
from valuation_desk.excel import valuation_tools

NAMES = ["financials", "price", "price_date", "base_assumptions", "dcf_table", "dcf_value",
         "dcf_sensitivity", "comps_table", "publish_model", "model_versions",
         "model_assumptions", "model_value", "engine_version"]


@pytest.fixture(autouse=True)
def desk(fixture_sec):
    store = MemoryStore()
    sec = fixture_sec(store)
    tools.configure(store, SnapshotPrices(), sec)
    return sec


def test_financials_table():
    table = tools.financials("CAT", 3)
    assert table[0] == ["Fiscal year", "Revenue", "EBIT", "D&A", "Capex", "Tax rate", "Net income"]
    assert len(table) == 4 and table[-1][0] == 2025 and table[-1][1] == pytest.approx(67_590, abs=10)
    assert [row[0] for row in table[1:]] == sorted(row[0] for row in table[1:])
    assert all(len(row) == 7 for row in table)


def test_financials_of_a_company_without_ebit_does_not_crash():
    table = tools.financials(" de ", 3.0)
    assert len(table) == 4 and all(len(row) == 7 for row in table)
    assert table[-1][2] == ""
    assert all(cell is not None for row in table for cell in row)


def test_dcf_from_a_range_matches_the_core():
    rows = tools.base_assumptions("CAT")
    value = tools.dcf_value("CAT", rows)
    assert value == pytest.approx(tools.dcf_table("CAT", rows)[-1][1])
    assert 150 < value < 450


def test_dcf_table_layout():
    rows = tools.base_assumptions("CAT")
    table = tools.dcf_table("CAT", rows)
    assert [r[0] for r in table[:3]] == ["Year", "Revenue", "FCFF"]
    assert len(table[0]) == 6
    assert set(table[3]) == {""}
    assert [r[0] for r in table[4:]] == ["PV of cash flows", "PV of terminal value",
                                         "Enterprise value", "Net debt", "Equity value",
                                         "Shares", "Value per share"]
    assert len({len(r) for r in table}) == 1


def test_publish_list_and_reproduce(monkeypatch):
    monkeypatch.setenv("DATATAILR_USER", "ana")
    rows = tools.base_assumptions("CAT")
    assert tools.publish_model("CAT base", "CAT", rows, "first") == "CAT base v1"
    assert tools.publish_model("CAT base", "CAT", rows, "first") == "CAT base v1"
    versions = tools.model_versions("CAT base")
    assert versions[0] == ["Version", "Author", "Published (UTC)", "Engine", "Note"]
    assert versions[1][:2] == [1, "ana"]
    assert tools.model_value("CAT base", 0) == pytest.approx(tools.dcf_value("CAT", rows))
    assert tools.model_assumptions("CAT base", 1) == rows


def test_unknown_model_lists_the_header_only():
    assert tools.model_versions("nothing") == [
        ["Version", "Author", "Published (UTC)", "Engine", "Note"]]


def test_an_old_version_keeps_its_number_without_sec(desk):
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "first")
    expected = tools.dcf_value("CAT", rows)

    def fail(*args, **kwargs):
        raise AssertionError("model_value must not read SEC data")

    desk.company_facts = fail
    desk.cik = fail
    assert tools.model_value("CAT base", 1.0) == pytest.approx(expected)


def test_float_version_and_years():
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "first")
    assert tools.model_assumptions("CAT base", 1.0) == rows
    assert len(tools.financials("CAT", 5.0)) == 6


def test_comps_table_with_a_peer_that_has_numbers():
    table = tools.comps_table("CAT", [["CMI"]])
    assert table[0] == ["Ticker", "Price", "Market cap", "Enterprise value", "EV/Revenue",
                        "EV/EBITDA", "P/E"]
    assert table[1][0] == "CMI" and table[1][1] == 433.24
    assert isinstance(table[1][3], float)
    assert set(table[2]) == {""}
    assert [r[0] for r in table[3:]] == ["Implied value per share, low",
                                         "Implied value per share, median",
                                         "Implied value per share, high"]
    assert isinstance(table[3][1], float)


def test_comps_table_with_a_peer_without_debt_is_rectangular():
    table = tools.comps_table("CAT", [["CMI"], ["DE"]])
    assert [r[0] for r in table[1:3]] == ["CMI", "DE"]
    assert table[2][3:6] == ["", "", ""]
    assert len({len(r) for r in table}) == 1
    assert all(cell is not None for row in table for cell in row)


def test_comps_table_takes_a_single_cell():
    assert tools.comps_table("CAT", "cmi") == tools.comps_table("CAT", [["CMI"]])


def test_comps_table_unknown_peer_and_missing_price():
    with pytest.raises(ValueError, match="ZZZZ"):
        tools.comps_table("CAT", [["ZZZZ"]])
    with pytest.raises(ValueError, match="No snapshot price for AAPL"):
        tools.comps_table("CAT", [["AAPL"]])


def test_sensitivity_grid_and_a_bad_corner():
    rows = tools.base_assumptions("CAT")
    grid = tools.dcf_sensitivity("CAT", rows, [[0.07], [0.08], [0.09]], [[0.02, 0.03]])
    assert len(grid) == 3 and all(len(r) == 2 for r in grid)
    assert grid[1][0] > grid[2][0]
    bad = tools.dcf_sensitivity("CAT", rows, [0.03, 0.08], [0.03, 0.02])
    assert bad[0][0] == "" and bad[0][1] != ""
    assert bad[1][0] == pytest.approx(tools.dcf_sensitivity("CAT", rows, [0.08], [0.03])[0][0])


def test_price_date_and_engine_version():
    assert tools.price("cat") == 571.11
    assert tools.price_date() == "2026-12-18"
    assert tools.engine_version() == valuation_desk.__version__


def test_every_function_exists_in_both_modules_with_the_same_parameters():
    # The exposed wrapper hides its signature, so read the parameters from the source file.
    tree = ast.parse(Path(valuation_tools.__file__).read_text())
    exposed = {node.name: [a.arg for a in node.args.args]
               for node in tree.body if isinstance(node, ast.FunctionDef)}
    for name in NAMES:
        assert name in exposed and hasattr(valuation_tools, name), name
        assert exposed[name] == list(inspect.signature(getattr(tools, name)).parameters), name


def test_the_addin_passes_the_platform_type_check():
    validate_excel_addin_annotations(valuation_tools.__file__)


def test_an_exposed_wrapper_gives_the_same_number():
    rows = tools.base_assumptions("CAT")
    assert valuation_tools.dcf_value("test-id", ticker="CAT", assumptions=rows) == \
        pytest.approx(tools.dcf_value("CAT", rows))


def test_a_model_name_typed_as_a_number_is_text():
    assert tools.model_versions(2025.0) == [["Version", "Author", "Published (UTC)", "Engine",
                                             "Note"]]
    rows = tools.base_assumptions("CAT")
    assert tools.publish_model(2025.0, "CAT", rows, "first") == "2025 v1"
    assert tools.model_versions("2025")[1][0] == 1


def test_an_empty_model_name_gets_a_plain_sentence():
    with pytest.raises(ValueError, match="Type a name for the model."):
        tools.model_versions(None)


def test_a_bad_number_cell_gets_a_plain_sentence():
    rows = tools.base_assumptions("CAT")
    with pytest.raises(ValueError, match="The number of years must be a number."):
        tools.financials("CAT", "five")
    with pytest.raises(ValueError, match="The version must be a number."):
        tools.model_value("CAT base", "one")
    with pytest.raises(ValueError, match="The version must be a number."):
        tools.model_assumptions("CAT base", None)
    with pytest.raises(ValueError, match="Each WACC must be a number."):
        tools.dcf_sensitivity("CAT", rows, [0.08, "high"], [0.02])
    with pytest.raises(ValueError, match="Each growth rate must be a number."):
        tools.dcf_sensitivity("CAT", rows, [0.08], ["low"])
    with pytest.raises(ValueError, match="The number of years must be a number."):
        tools.financials("CAT", True)
