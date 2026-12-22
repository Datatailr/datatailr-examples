import ast
import inspect
import json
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
         "model_assumptions", "model_value", "engine_version", "facts_date"]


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
    assert [r[0] for r in table[4:]] == ["PV of cash flows", "PV of terminal value (growth method)",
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
    assert tools.engine_version() == "1.1.0"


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


def test_an_exposed_wrapper_gives_the_same_number_in_one_cell():
    rows = tools.base_assumptions("CAT")
    result = valuation_tools.dcf_value("test-id", ticker="CAT", assumptions=rows)
    assert len(result) == 1 and len(result[0]) == 1
    assert result[0][0] == pytest.approx(tools.dcf_value("CAT", rows))


def test_an_error_reaches_the_cell_as_the_sentence_of_the_desk():
    rows = tools.base_assumptions("CAT")
    with pytest.raises(ValueError) as raised:
        tools.dcf_value("ZZZZ", rows)
    sentence = str(raised.value)
    assert valuation_tools.dcf_value("test-id", ticker="ZZZZ", assumptions=rows) == [[sentence]]
    assert valuation_tools.financials("test-id", ticker="ZZZZ", years=3.0)[0][0].endswith(".")
    assert len(valuation_tools.financials("test-id", ticker="ZZZZ", years=3.0)) == 1


def test_an_empty_model_name_gives_the_sentence_as_text():
    result = valuation_tools.publish_model("test-id", name="  ", ticker="CAT",
                                           assumptions=tools.base_assumptions("CAT"), note="")
    assert result == "Type a name for the model."


def test_a_text_function_gives_the_sentence_as_text():
    result = valuation_tools.facts_date("test-id", ticker="ZZZZ")
    assert isinstance(result, str) and result.endswith(".")
    assert valuation_tools.facts_date("test-id", ticker="  ") == "Type a ticker."


def test_a_price_error_is_one_cell_with_a_sentence():
    result = valuation_tools.price("test-id", ticker="ZZZZ")
    assert len(result) == 1 and len(result[0]) == 1
    assert isinstance(result[0][0], str) and result[0][0].endswith(".")


def test_a_price_is_one_cell_with_the_number():
    assert valuation_tools.price("test-id", ticker="CAT") == [[571.11]]


def test_an_error_that_is_not_a_value_error_still_propagates(monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("defect")

    monkeypatch.setattr(tools, "price", broken)
    monkeypatch.setattr(tools, "price_date", broken)
    with pytest.raises(RuntimeError):
        valuation_tools.price("test-id", ticker="CAT")
    with pytest.raises(RuntimeError):
        valuation_tools.price_date("test-id")


def test_a_table_that_is_not_a_list_is_wrapped():
    assert valuation_tools._table(lambda: 7.5) == [[7.5]]
    assert valuation_tools._table(lambda: [["a", 1]]) == [["a", 1]]
    assert valuation_tools._text(lambda: "x") == "x"


def test_the_functions_that_returned_a_number_are_annotated_list():
    tree = ast.parse(Path(valuation_tools.__file__).read_text())
    returns = {node.name: ast.unparse(node.returns) for node in tree.body
               if isinstance(node, ast.FunctionDef) and node.returns is not None}
    for name in ("price", "dcf_value", "model_value"):
        assert returns[name] == "list", name
    assert "float" not in returns.values()
    for name in ("price_date", "publish_model", "engine_version", "facts_date"):
        assert returns[name] == "str", name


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


def test_the_desk_lists_fourteen_functions():
    assert len(NAMES) == 14 and "fourteen" in tools.__doc__


ROWS_KEYS = ["revenue_growth", "ebit_margin", "tax_rate", "da_pct", "capex_pct", "nwc_pct",
             "wacc", "terminal_growth", "years"]
BANK = "^JPM does not report capital expenditure. A DCF does not fit this company.$"


def test_every_dcf_function_refuses_a_bank():
    rows = tools.base_assumptions("CAT")
    for call in (lambda: tools.dcf_value("JPM", rows), lambda: tools.dcf_table("JPM", rows),
                 lambda: tools.dcf_sensitivity("JPM", rows, [0.08], [0.02]),
                 lambda: tools.publish_model("JPM base", "JPM", rows, "")):
        with pytest.raises(ValueError, match=BANK):
            call()
    assert tools.model_versions("JPM base")[1:] == []


def test_facts_date_gives_the_utc_time_of_the_download(fixture_sec):
    store = MemoryStore()
    tools.configure(store, SnapshotPrices(), fixture_sec(store, clock=lambda: 1_700_000_000.0))
    assert tools.facts_date(" cat ") == "2023-11-14T22:13:20Z"
    assert valuation_tools.facts_date("test-id", ticker="CAT") == "2023-11-14T22:13:20Z"


def test_a_peer_without_a_price_gets_a_sentence_that_can_be_followed():
    with pytest.raises(ValueError, match="^No snapshot price for AAPL. Add it to the price file "
                                         "or remove it from the peers.$"):
        tools.comps_table("CAT", [["CMI"], ["AAPL"]])


def test_a_peer_error_names_the_peer():
    with pytest.raises(ValueError, match="^ZZZZ: Ticker ZZZZ is not in the SEC company list.$"):
        tools.comps_table("CAT", [["CMI"], ["ZZZZ"]])
    with pytest.raises(ValueError, match="^OSK: SEC has no filing data for OSK.$"):
        tools.comps_table("CAT", [["OSK"]])


def test_a_blank_cell_in_the_grid_ranges_keeps_its_place():
    rows = tools.base_assumptions("CAT")
    full = tools.dcf_sensitivity("CAT", rows, [[0.07], [0.08], [0.09]], [[0.02, 0.025, 0.03]])
    grid = tools.dcf_sensitivity("CAT", rows, [[0.07], [None], [0.09]], [[0.02, "", 0.03]])
    assert grid[1] == ["", "", ""]
    assert [row[1] for row in grid] == ["", "", ""]
    assert grid[0][0] == pytest.approx(full[0][0]) and grid[2][2] == pytest.approx(full[2][2])
    for waccs, growths in (([[None], [""]], [[0.02]]), ([[0.08]], [[None, " "]]), (None, None)):
        with pytest.raises(ValueError, match="^Give at least one WACC and one growth rate.$"):
            tools.dcf_sensitivity("CAT", rows, waccs, growths)


def test_the_grid_checks_each_rate_and_leaves_only_the_bad_corner_empty():
    rows = tools.base_assumptions("CAT")
    hint = "Type 0.085 for 8.5 percent."
    with pytest.raises(ValueError, match=f"^wacc must be a fraction between -1 and 1. {hint}$"):
        tools.dcf_sensitivity("CAT", rows, [8.5, 0.08], [0.02])
    with pytest.raises(ValueError, match=f"^wacc must be above 0. {hint}$"):
        tools.dcf_sensitivity("CAT", rows, [-0.05, 0.08], [0.02])
    with pytest.raises(ValueError, match="^terminal_growth must be a fraction between -1 and 1."):
        tools.dcf_sensitivity("CAT", rows, [0.08], [2.5])
    with pytest.raises(ValueError, match="^Each WACC must be a number.$"):
        tools.dcf_sensitivity("CAT", rows, [float("nan")], [0.02])
    assert tools.dcf_sensitivity("CAT", rows, [0.02, 0.08], [0.03])[0] == [""]


def test_an_invalid_assumption_reaches_excel_as_a_sentence():
    rows = [["wacc", 8.5] if r[0] == "wacc" else r for r in tools.base_assumptions("CAT")]
    with pytest.raises(ValueError, match="^wacc must be a fraction between -1 and 1."):
        tools.dcf_value("CAT", rows)
    with pytest.raises(ValueError, match="^wacc must be a fraction between -1 and 1."):
        tools.publish_model("CAT base", "CAT", rows, "")


def test_a_missing_note_is_stored_as_empty_text():
    tools.publish_model("CAT base", "CAT", tools.base_assumptions("CAT"), None)
    assert tools.model_versions("CAT base")[1][4] == ""


def test_a_year_count_that_is_not_whole_is_refused():
    with pytest.raises(ValueError, match="^The number of years must be a whole number.$"):
        tools.financials("CAT", 2.5)
    assert len(tools.financials("CAT", 3.0)) == 4


def test_years_below_one_are_refused():
    for years in (0, 0.5, -3):
        with pytest.raises(ValueError, match="^The number of years must be 1 or more.$"):
            tools.financials("CAT", years)


def test_a_version_must_be_a_whole_number():
    tools.publish_model("CAT base", "CAT", tools.base_assumptions("CAT"), "")
    for call in (lambda: tools.model_value("CAT base", 1.5),
                 lambda: tools.model_assumptions("CAT base", 0.2)):
        with pytest.raises(ValueError, match="^The version must be a whole number.$"):
            call()
    for value in (float("inf"), float("nan")):
        with pytest.raises(ValueError, match="^The version must be a number.$"):
            tools.model_value("CAT base", value)
        with pytest.raises(ValueError, match="^The number of years must be a number.$"):
            tools.financials("CAT", value)


def test_the_environment_is_lower_case(monkeypatch, fixture_sec):
    monkeypatch.setenv("DATATAILR_JOB_ENVIRONMENT", "PRE")
    store = MemoryStore()
    tools.configure(store, SnapshotPrices(), fixture_sec(store))
    tools.publish_model("CAT base", "CAT", tools.base_assumptions("CAT"), "")
    assert store.exists("valuation-desk/pre/models/cat-base/v0001.json")
    assert not hasattr(tools, "asdict")


def test_the_exposed_wrappers_take_the_floats_that_excel_sends():
    tools.publish_model("CAT base", "CAT", tools.base_assumptions("CAT"), "")
    assert len(valuation_tools.financials("test-id", ticker="CAT", years=6.0)) == 7
    assert valuation_tools.model_value("test-id", name="CAT base", version=1.0) == \
        [[pytest.approx(tools.model_value("CAT base", 1))]]
    assert valuation_tools.model_assumptions("test-id", name="CAT base", version=0.0) == \
        tools.model_assumptions("CAT base", 1)


def test_the_comps_help_names_the_peer_range_of_the_readme():
    source = Path(valuation_tools.__file__).read_text()
    assert "peers: a range of peer symbols, for example L4:L7." in source
    assert "F4:F6" not in source


def test_model_value_is_the_number_stored_at_publish(monkeypatch):
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "")
    expected = tools.dcf_value("CAT", rows)

    def fail(*args, **kwargs):
        raise AssertionError("model_value must not run the DCF")

    monkeypatch.setattr(tools, "run_dcf", fail)
    assert tools.model_value("CAT base", 1) == pytest.approx(expected)


def test_model_assumptions_read_an_old_record_with_defaults():
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "")
    store = tools._store
    path = "valuation-desk/dev/models/cat-base/v0001.json"
    record = json.loads(store.get_text(path))
    del record["assumptions"]["years"]
    store.put_text(path, json.dumps(record))
    assert tools.model_assumptions("CAT base", 1)[-2:] == [["years", 5], ["exit_multiple", 0.0]]


def test_an_empty_ticker_cell_gets_a_plain_sentence():
    rows = tools.base_assumptions("CAT")
    for call in (lambda: tools.dcf_value(None, rows), lambda: tools.price(""),
                 lambda: tools.financials("  ", 3), lambda: tools.facts_date(None)):
        with pytest.raises(ValueError, match="^Type a ticker.$"):
            call()
    with pytest.raises(ValueError, match="^CAT/X is not a ticker.$"):
        tools.dcf_value("CAT/X", rows)


def test_versions_accept_the_text_that_a_publish_returns(monkeypatch):
    monkeypatch.setenv("DATATAILR_USER", "ana")
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "first")
    changed = [[key, 0.09 if key == "wacc" else value] for key, value in rows]
    assert tools.publish_model("CAT base", "CAT", changed, "second") == "CAT base v2"
    assert len(tools.model_versions("CAT base")) == 3
    assert tools.model_versions("CAT base v2") == tools.model_versions("CAT base")


def test_a_model_that_is_really_named_with_a_version_ending_lists_its_own_versions(monkeypatch):
    monkeypatch.setenv("DATATAILR_USER", "ana")
    rows = tools.base_assumptions("CAT")
    tools.publish_model("Plan", "CAT", rows, "first")
    tools.publish_model("Plan v2", "CAT", rows, "own")
    assert tools.model_versions("Plan v2")[1][4] == "own"
    assert len(tools.model_versions("Plan v2")) == 2


def test_versions_of_an_unknown_name_or_a_sentence_give_the_header_only():
    header = [["Version", "Author", "Published (UTC)", "Engine", "Note"]]
    assert tools.model_versions("nothing v3") == header
    assert tools.model_versions("ZZZZ is not in the built-in company list, and the SEC company "
                                "list is not available. Ask an administrator to set the SEC "
                                "contact of the add-in.") == header


def test_the_version_ending_rule_does_not_apply_to_the_other_model_functions(monkeypatch):
    monkeypatch.setenv("DATATAILR_USER", "ana")
    rows = tools.base_assumptions("CAT")
    tools.publish_model("CAT base", "CAT", rows, "first")
    with pytest.raises(ValueError, match="There is no model named CAT base v1."):
        tools.model_value("CAT base v1", 0)


def test_base_assumptions_have_ten_rows_and_start_with_the_growth_method():
    rows = tools.base_assumptions("CAT")
    assert len(rows) == 10 and rows[-1] == ["exit_multiple", 0.0]


def test_the_dcf_table_names_the_exit_multiple_method():
    rows = tools.base_assumptions("CAT")
    growth = tools.dcf_table("CAT", rows)
    changed = [[key, 10.0 if key == "exit_multiple" else value] for key, value in rows]
    exit_table = tools.dcf_table("CAT", changed)
    assert exit_table[5][0] == "PV of terminal value (exit multiple)"
    assert [len(r) for r in exit_table] == [len(r) for r in growth]
    assert exit_table[5][1] != growth[5][1]
