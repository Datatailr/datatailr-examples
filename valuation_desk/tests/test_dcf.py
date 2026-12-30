from dataclasses import asdict, replace

import pytest

from valuation_desk.common.dcf import (
    Assumptions,
    Inputs,
    NewerRecord,
    assumptions_from_record,
    assumptions_from_rows,
    assumptions_to_rows,
    inputs_from_record,
    run_dcf,
    sensitivity,
)
from valuation_desk.common.fundamentals import annual_history, derive_assumptions, latest_inputs

BASE = Assumptions(0.10, 0.20, 0.25, 0.03, 0.04, 0.0, 0.10, 0.02, years=1)
CO = Inputs("TEST", 2025, revenue=1000.0, net_debt=425.0, shares=100.0)


def test_one_year_dcf_by_hand():
    r = run_dcf(CO, BASE)
    assert r.years == [2026] and r.revenue == pytest.approx([1100.0]) and r.fcff == pytest.approx([154.0])
    assert r.pv_fcff == pytest.approx(140.0) and r.pv_terminal == pytest.approx(1785.0)
    assert (r.enterprise_value, r.equity_value, r.value_per_share) == pytest.approx((1925.0, 1500.0, 15.0))


def test_working_capital_reduces_cash_flow():
    assert run_dcf(CO, replace(BASE, nwc_pct=0.10)).fcff == pytest.approx([144.0])


def test_wacc_must_exceed_terminal_growth():
    with pytest.raises(ValueError, match="WACC must be greater than terminal growth."):
        run_dcf(CO, replace(BASE, wacc=0.02))


def test_sensitivity_shape_and_centre():
    grid = sensitivity(CO, BASE, [0.09, 0.10, 0.11], [0.01, 0.02])
    assert len(grid) == 3 and len(grid[0]) == 2 and grid[1][1] == pytest.approx(15.0)
    assert grid[0][1] > grid[1][1] > grid[2][1]


def test_rows_round_trip_and_bad_keys():
    assert assumptions_from_rows(assumptions_to_rows(BASE)) == BASE
    with pytest.raises(ValueError, match="Unknown assumption: wac."):
        assumptions_from_rows([["wac", 0.1]])
    with pytest.raises(ValueError, match="Missing assumption: wacc."):
        assumptions_from_rows([row for row in assumptions_to_rows(BASE) if row[0] != "wacc"])


def test_multi_year_projection_labels_and_growth():
    r = run_dcf(CO, replace(BASE, years=3))
    assert r.years == [2026, 2027, 2028]
    assert r.revenue == pytest.approx([1100.0, 1210.0, 1331.0])
    assert len(r.fcff) == 3


def test_share_count_must_be_positive():
    with pytest.raises(ValueError, match="The share count must be greater than zero."):
        run_dcf(replace(CO, shares=0.0), BASE)


def test_needs_one_forecast_year():
    with pytest.raises(ValueError, match="^years must be a whole number from 1 to 50.$"):
        run_dcf(CO, replace(BASE, years=0))


def test_rows_follow_field_order():
    assert [row[0] for row in assumptions_to_rows(BASE)] == [
        "revenue_growth", "ebit_margin", "tax_rate", "da_pct", "capex_pct",
        "nwc_pct", "wacc", "terminal_growth", "years", "exit_multiple",
    ]


def test_rows_from_excel_style_input():
    rows = [[" Revenue_Growth ", 0.10], ["EBIT_MARGIN", 0.20], ["", ""], [None, None],
            ["tax_rate", 0.25], ["da_pct", 0.03], ["capex_pct", 0.04], ["nwc_pct", 0.0],
            ["WACC", 0.10], ["terminal_growth ", 0.02], ["years", 1.0]]
    a = assumptions_from_rows(rows)
    assert a == BASE and isinstance(a.years, int)


def _rows_with(key, value):
    """Return the rows of BASE with one value replaced."""
    return [[key, value] if r[0] == key else r for r in assumptions_to_rows(BASE)]


def test_non_number_value_is_rejected():
    for value in ("high", None, float("nan"), float("inf"), True):
        with pytest.raises(ValueError, match="^wacc must be a number.$"):
            assumptions_from_rows(_rows_with("wacc", value))


PERCENT_HINT = "Type 0.085 for 8.5 percent."


@pytest.mark.parametrize("key", ["revenue_growth", "ebit_margin", "tax_rate", "da_pct",
                                 "capex_pct", "nwc_pct", "wacc", "terminal_growth"])
def test_each_rate_must_be_a_fraction(key):
    for value in (8.5, 1.0, -1.0, -3.0):
        with pytest.raises(ValueError, match=f"^{key} must be a fraction between -1 and 1. {PERCENT_HINT}$"):
            assumptions_from_rows(_rows_with(key, value))


def test_wacc_must_be_above_zero():
    for value in (0.0, -0.05):
        with pytest.raises(ValueError, match=f"^wacc must be above 0. {PERCENT_HINT}$"):
            run_dcf(CO, replace(BASE, wacc=value, terminal_growth=-0.5))


def test_tax_rate_must_not_be_negative():
    with pytest.raises(ValueError, match="^tax_rate must not be negative.$"):
        assumptions_from_rows(_rows_with("tax_rate", -0.1))


def test_years_must_be_a_whole_number_from_1_to_50():
    for value in (0, 0.0, 2.9, 51, 2000, 1e6, -1):
        with pytest.raises(ValueError, match="^years must be a whole number from 1 to 50.$"):
            assumptions_from_rows(_rows_with("years", value))
    assert assumptions_from_rows(_rows_with("years", 50.0)).years == 50
    with pytest.raises(ValueError, match="^years must be a whole number from 1 to 50.$"):
        run_dcf(CO, replace(BASE, years=2000))


def test_run_dcf_checks_the_same_rules_as_the_rows():
    with pytest.raises(ValueError, match=f"^wacc must be a fraction between -1 and 1. {PERCENT_HINT}$"):
        run_dcf(CO, replace(BASE, wacc=8.5))
    with pytest.raises(ValueError, match="^revenue_growth must be a number.$"):
        run_dcf(CO, replace(BASE, revenue_growth=float("nan")))
    assert run_dcf(CO, replace(BASE, years=1.0)).years == [2026]


def test_a_value_without_a_key_is_refused():
    rows = assumptions_to_rows(BASE) + [[None, 0.3]]
    with pytest.raises(ValueError, match="^An assumption value has no key.$"):
        assumptions_from_rows(rows)
    with pytest.raises(ValueError, match="^An assumption value has no key.$"):
        assumptions_from_rows(assumptions_to_rows(BASE) + [["  ", 0.3]])


def test_a_key_that_appears_twice_is_refused():
    rows = assumptions_to_rows(BASE) + [[" WACC ", 0.09]]
    with pytest.raises(ValueError, match="^The assumption wacc is in the range twice.$"):
        assumptions_from_rows(rows)


def test_record_readers_use_defaults_and_refuse_damage():
    record = {f: v for f, v in asdict(BASE).items() if f != "years"}
    assert assumptions_from_record(record) == replace(BASE, years=5)
    assert inputs_from_record(asdict(CO)) == CO
    for damaged in ("text", None, [1], {k: v for k, v in asdict(BASE).items() if k != "wacc"}):
        with pytest.raises(ValueError, match="^The model record is damaged.$"):
            assumptions_from_record(damaged)
    with pytest.raises(ValueError, match="^The model record is damaged.$"):
        inputs_from_record({k: v for k, v in asdict(CO).items() if k != "shares"})


def test_record_readers_name_an_unknown_field():
    with pytest.raises(NewerRecord, match="^unknown field beta$"):
        assumptions_from_record({**asdict(BASE), "beta": 1.1})
    with pytest.raises(NewerRecord, match="^unknown field sector$"):
        inputs_from_record({**asdict(CO), "sector": "x"})
    assert issubclass(NewerRecord, ValueError)


def test_exit_multiple_of_zero_keeps_the_growth_method_to_the_last_digit(cat):
    """The numbers are the results of engine 1.0.0 for the CAT fixture."""
    a = derive_assumptions("CAT", annual_history(cat))
    r = run_dcf(latest_inputs("CAT", cat), a)
    assert a.exit_multiple == 0.0
    assert r.fcff == [8264.58184213814, 8626.837605799146, 9004.971878598573,
                      9399.680652368024, 9811.690425873061]
    assert (r.pv_fcff, r.pv_terminal, r.enterprise_value, r.equity_value, r.value_per_share) == (
        35303.091995799936, 111472.50512935154, 146775.5971251515, 113425.59712515149,
        247.87377892873147)


def test_exit_multiple_method_by_hand():
    """EBITDA of 2026 is 1100 * (0.20 + 0.03) = 253. Ten times 253 is 2530, or 2300 today."""
    r = run_dcf(CO, replace(BASE, exit_multiple=10.0))
    assert r.pv_fcff == pytest.approx(140.0, abs=1e-9)
    assert r.pv_terminal == pytest.approx(2300.0, abs=1e-9)
    assert r.enterprise_value == pytest.approx(2440.0, abs=1e-9)
    assert r.value_per_share == pytest.approx(20.15, abs=1e-9)


def test_exit_multiple_uses_the_last_forecast_year():
    """EBITDA of 2027 is 1210 * 0.23 = 278.3. It is discounted over two years."""
    r = run_dcf(CO, replace(BASE, years=2, exit_multiple=10.0))
    assert r.pv_terminal == pytest.approx(2300.0, abs=1e-9)
    assert r.enterprise_value == pytest.approx(2580.0, abs=1e-9)


def test_exit_multiple_must_be_from_0_to_100():
    sentence = "^exit_multiple must be a number from 0 to 100. Type 0 to use the growth method.$"
    for value in (-0.1, 100.1):
        with pytest.raises(ValueError, match=sentence):
            assumptions_from_rows(_rows_with("exit_multiple", value))
        with pytest.raises(ValueError, match=sentence):
            run_dcf(CO, replace(BASE, exit_multiple=value))
    for value in (0, 100):
        assert assumptions_from_rows(_rows_with("exit_multiple", value)).exit_multiple == value
    with pytest.raises(ValueError, match="^exit_multiple must be a number.$"):
        assumptions_from_rows(_rows_with("exit_multiple", "high"))


def test_exit_multiple_is_optional_in_the_rows():
    rows = [r for r in assumptions_to_rows(BASE) if r[0] != "exit_multiple"]
    assert assumptions_from_rows(rows).exit_multiple == 0.0
    assert assumptions_from_rows(rows + [["Exit_Multiple", 8.5]]).exit_multiple == 8.5


def test_wacc_must_exceed_terminal_growth_also_with_an_exit_multiple():
    with pytest.raises(ValueError, match="^WACC must be greater than terminal growth.$"):
        run_dcf(CO, replace(BASE, wacc=0.02, exit_multiple=10.0))


def test_growth_does_not_change_the_value_with_an_exit_multiple():
    grid = sensitivity(CO, replace(BASE, exit_multiple=10.0), [0.09, 0.10], [0.01, 0.02])
    assert grid[0][0] == grid[0][1] and grid[1][0] == grid[1][1]
    assert grid[1][0] == pytest.approx(20.15) and grid[0][0] > grid[1][0]
