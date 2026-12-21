from dataclasses import replace

import pytest

from valuation_desk.common.dcf import (
    Assumptions,
    Inputs,
    assumptions_from_rows,
    assumptions_to_rows,
    run_dcf,
    sensitivity,
)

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
    with pytest.raises(ValueError, match="The model needs at least one forecast year."):
        run_dcf(CO, replace(BASE, years=0))


def test_rows_follow_field_order():
    assert [row[0] for row in assumptions_to_rows(BASE)] == [
        "revenue_growth", "ebit_margin", "tax_rate", "da_pct", "capex_pct",
        "nwc_pct", "wacc", "terminal_growth", "years",
    ]


def test_rows_from_excel_style_input():
    rows = [[" Revenue_Growth ", 0.10], ["EBIT_MARGIN", 0.20], ["", ""], [None, None],
            ["tax_rate", 0.25], ["da_pct", 0.03], ["capex_pct", 0.04], ["nwc_pct", 0.0],
            ["WACC", 0.10], ["terminal_growth ", 0.02], ["years", 1.0]]
    a = assumptions_from_rows(rows)
    assert a == BASE and isinstance(a.years, int)


def test_non_number_value_is_rejected():
    rows = [["wacc", "high"] if r[0] == "wacc" else r for r in assumptions_to_rows(BASE)]
    with pytest.raises(ValueError, match="The assumption wacc must be a number."):
        assumptions_from_rows(rows)
