"""Tests for the snapshot prices and the trading comparables."""

from dataclasses import replace
from datetime import date

import pytest

from valuation_desk.common.comps import comp_row, implied_range
from valuation_desk.common.fundamentals import FiscalYear
from valuation_desk.common.prices import SnapshotPrices

FY = FiscalYear(2025, date(2025, 12, 31), revenue=1000.0, ebit=150.0, d_and_a=50.0, capex=40.0,
                tax=30.0, pretax=120.0, net_income=90.0, cash=100.0, debt=300.0)


def test_comp_row_by_hand():
    row = comp_row("PEER", FY, shares=100.0, price=18.0)
    assert (row.market_cap, row.enterprise_value) == (1800.0, 2000.0)
    assert (row.ev_revenue, row.ev_ebitda, row.pe) == pytest.approx((2.0, 10.0, 20.0))


def test_implied_range_by_hand():
    peers = [replace(comp_row("A", FY, 100.0, 18.0), ev_ebitda=m) for m in (8.0, 10.0, 12.0)]
    result = implied_range(FY, target_net_debt=200.0, target_shares=100.0, peers=peers)
    assert result == pytest.approx((14.0, 18.0, 22.0))


def test_peer_without_ebitda_is_skipped_and_named():
    row = comp_row("DE", replace(FY, ebit=None), 100.0, 18.0)
    assert row.ev_ebitda is None
    with pytest.raises(ValueError, match="No peer has an EV/EBITDA multiple."):
        implied_range(FY, 200.0, 100.0, [row])


def test_snapshot_prices():
    prices = SnapshotPrices()
    assert prices.price("cat") > 0 and date.fromisoformat(prices.as_of())
    with pytest.raises(ValueError, match="No snapshot price for ZZZZ. Type the price in the cell."):
        prices.price("ZZZZ")


def test_snapshot_price_ignores_case_and_spaces():
    assert SnapshotPrices().price("  Cat ") == SnapshotPrices().price("CAT")


def test_missing_debt_gives_no_enterprise_value():
    row = comp_row("DE", replace(FY, debt=None), 100.0, 18.0)
    assert (row.enterprise_value, row.ev_revenue, row.ev_ebitda) == (None, None, None)
    assert row.market_cap == 1800.0
    assert row.pe == pytest.approx(20.0)


def test_missing_cash_counts_as_zero():
    row = comp_row("PEER", replace(FY, cash=None), 100.0, 18.0)
    assert row.enterprise_value == 2100.0


def test_non_positive_net_income_gives_no_pe():
    assert comp_row("A", replace(FY, net_income=-5.0), 100.0, 18.0).pe is None
    assert comp_row("A", replace(FY, net_income=0.0), 100.0, 18.0).pe is None
    assert comp_row("A", replace(FY, net_income=None), 100.0, 18.0).pe is None


def test_non_positive_ebitda_gives_no_multiple():
    row = comp_row("A", replace(FY, ebit=-80.0, d_and_a=50.0), 100.0, 18.0)
    assert row.ev_ebitda is None
    assert row.enterprise_value == 2000.0


def test_peer_without_multiple_is_skipped_when_others_have_one():
    good = [replace(comp_row("A", FY, 100.0, 18.0), ev_ebitda=m) for m in (8.0, 12.0)]
    bad = comp_row("DE", replace(FY, debt=None), 100.0, 18.0)
    result = implied_range(FY, 200.0, 100.0, [bad, *good])
    assert result == pytest.approx((14.0, 18.0, 22.0))


def test_target_without_ebitda_items_is_refused():
    peers = [comp_row("A", FY, 100.0, 18.0)]
    message = "The company does not report the items of EBITDA. A comps range is not available."
    with pytest.raises(ValueError, match=message):
        implied_range(replace(FY, ebit=None), 200.0, 100.0, peers)
    with pytest.raises(ValueError, match=message):
        implied_range(replace(FY, d_and_a=None), 200.0, 100.0, peers)


def test_target_shares_must_be_positive():
    peers = [comp_row("A", FY, 100.0, 18.0)]
    with pytest.raises(ValueError, match="The share count must be greater than zero."):
        implied_range(FY, 200.0, 0.0, peers)


def test_revenue_that_is_not_positive_gives_no_ev_revenue():
    for revenue in (0.0, -5.0):
        row = comp_row("A", replace(FY, revenue=revenue), 100.0, 18.0)
        assert row.ev_revenue is None and row.enterprise_value == 2000.0
        assert row.ev_ebitda == pytest.approx(10.0)


def test_a_target_without_positive_ebitda_gets_no_range():
    peers = [comp_row("A", FY, 100.0, 18.0)]
    message = "^The EBITDA of this company is not positive, so the peer multiples give no value.$"
    for ebit in (-50.0, -80.0):
        with pytest.raises(ValueError, match=message):
            implied_range(replace(FY, ebit=ebit), 200.0, 100.0, peers)
