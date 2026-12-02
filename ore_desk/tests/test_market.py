from datetime import date

import pytest
from pydantic import ValidationError

from ore_desk.common.market import Bump, apply_bumps, atm_vol_curve, bump_one_forward, default_lines, forward_curve

LINES = [
    "2025-02-10,COMMODITY_FWD/PRICE/NYMEX:NG/USD/2025-03-27,4.0",
    "2025-02-10,COMMODITY_FWD/PRICE/NYMEX:NG/USD/2025-02-26,3.0",
    "2025-02-10,COMMODITY_FWD/PRICE/NYMEX:CL/USD/2025-02-20,70.0",
    "2025-02-10,COMMODITY_OPTION/RATE_LNVOL/NYMEX:NG/USD/c2/ATM/AtmDeltaNeutral/DEL/Fwd,0.5",
    "2025-02-10,COMMODITY_OPTION/RATE_LNVOL/NYMEX:NG/USD/c1/ATM/AtmDeltaNeutral/DEL/Fwd,0.6",
    "2025-02-10,COMMODITY_OPTION/RATE_LNVOL/NYMEX:NG/USD/c1/DEL/Fwd/Call/0.25,0.7",
    "2025-02-10,MM/RATE/USD/0D/1D,0.043",
]


def values(lines):
    return [float(line.split(",")[2]) for line in lines]


def test_no_bump_returns_the_same_lines():
    assert apply_bumps(LINES, []) == LINES
    assert apply_bumps(LINES, [Bump(commodity="NYMEX:NG")]) == LINES


def test_forward_pct_scales_only_the_forwards_of_that_commodity():
    out = values(apply_bumps(LINES, [Bump(commodity="NYMEX:NG", forward_pct=10)]))
    assert out == pytest.approx([4.4, 3.3, 70.0, 0.5, 0.6, 0.7, 0.043])


def test_forward_abs_adds_to_the_forwards():
    out = values(apply_bumps(LINES, [Bump(commodity="NYMEX:CL", forward_abs=-2.5)]))
    assert out == pytest.approx([4.0, 3.0, 67.5, 0.5, 0.6, 0.7, 0.043])


def test_vol_points_shift_every_volatility_quote_of_that_commodity():
    out = values(apply_bumps(LINES, [Bump(commodity="NYMEX:NG", vol_points=10)]))
    assert out == pytest.approx([4.0, 3.0, 70.0, 0.6, 0.7, 0.8, 0.043])


def test_two_bumps_apply_together():
    bumps = [Bump(commodity="NYMEX:NG", forward_pct=50, vol_points=20), Bump(commodity="NYMEX:CL", forward_pct=-25)]
    assert values(apply_bumps(LINES, bumps)) == pytest.approx([6.0, 4.5, 52.5, 0.7, 0.8, 0.9, 0.043])


def test_forward_pct_at_or_below_minus_90_is_rejected():
    with pytest.raises(ValidationError):
        Bump(commodity="NYMEX:NG", forward_pct=-90)


def test_bump_that_makes_a_volatility_negative_is_rejected():
    with pytest.raises(ValueError, match="volatility"):
        apply_bumps(LINES, [Bump(commodity="NYMEX:NG", vol_points=-50)])


def test_bump_that_makes_a_forward_negative_is_rejected():
    with pytest.raises(ValueError, match="forward"):
        apply_bumps(LINES, [Bump(commodity="NYMEX:NG", forward_abs=-3.0)])


def test_bump_one_forward_changes_one_quote():
    out = values(bump_one_forward(LINES, "NYMEX:NG", date(2025, 3, 27), 0.25))
    assert out == pytest.approx([4.25, 3.0, 70.0, 0.5, 0.6, 0.7, 0.043])


def test_forward_curve_is_sorted_by_expiry():
    assert forward_curve(LINES, "NYMEX:NG") == [(date(2025, 2, 26), 3.0), (date(2025, 3, 27), 4.0)]


def test_atm_vol_curve_is_sorted_by_contract_number():
    assert atm_vol_curve(LINES, "NYMEX:NG") == [("c1", 0.6), ("c2", 0.5)]


@pytest.mark.parametrize("commodity", ["NYMEX:NG", "NYMEX:CL", "ICE:B"])
def test_sample_market_has_curves_for_each_commodity(commodity):
    lines = default_lines()
    assert len(forward_curve(lines, commodity)) > 20
    assert len(atm_vol_curve(lines, commodity)) == 27
