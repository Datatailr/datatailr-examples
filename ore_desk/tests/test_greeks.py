import pytest

pytest.importorskip("ORE")

from ore_desk.common.engine import run_ore  # noqa: E402
from ore_desk.common.greeks import book_vega, delta_by_expiry, greeks, ladder, price  # noqa: E402
from ore_desk.common.market import Bump  # noqa: E402
from ore_desk.common.tickets import EuropeanOption  # noqa: E402
from ore_desk.common.trade_xml import to_trade_xml  # noqa: E402
from ore_desk.tests.helpers import at_level, black_put_delta, sample_tickets  # noqa: E402

NG_CALL, NG_STRIP, NG_APO, NG_SWAP, NG_SWAPTION = sample_tickets()
NG_SHORT_PUT = EuropeanOption(
    commodity="NYMEX:NG", quantity=500000, option_type="put", position="short", strike=3.5, expiry="2026-04-19"
)


def test_short_put_delta_is_positive_and_near_black():
    a = run_ore([to_trade_xml(NG_SHORT_PUT, "T")]).additional["T"]
    F, K, s, T, D = (float(a[k]) for k in ("forward", "strike", "volatility", "timeToExpiry", "discountFactor"))
    black_delta_units = -500000 * black_put_delta(F, K, s, T, D)
    g = greeks(NG_SHORT_PUT)
    assert g.delta > 0
    assert g.delta == pytest.approx(black_delta_units, rel=0.15)  # the smile moves with the forward
    assert g.delta_lots == pytest.approx(g.delta / 10000)
    assert g.unit == "MMBtu"


def test_greeks_price_equals_plain_price():
    assert greeks(NG_CALL).price == pytest.approx(price([NG_CALL])[0])


def test_long_call_has_positive_gamma_and_vega():
    g = greeks(NG_CALL)
    assert g.gamma > 0 and g.vega > 0


def test_swap_has_no_gamma_and_no_vega():
    g = greeks(NG_SWAP)
    assert g.vega == pytest.approx(0, abs=1e-6)
    assert abs(g.gamma) < 1e-3 * abs(g.delta)


def test_pay_fixed_swap_delta_is_near_its_total_volume():
    g = greeks(NG_SWAP)
    assert g.delta == pytest.approx(12 * 300000, rel=0.08)  # 12 months, less the discounting


def test_oil_lots_use_1000_barrels():
    g = greeks(at_level(NG_CALL, "ICE:B"))
    assert g.unit == "bbl" and g.delta_lots == pytest.approx(g.delta / 1000)


def test_delta_by_expiry_sums_to_total_delta():
    parts = delta_by_expiry([NG_SWAPTION], "NYMEX:NG")
    assert len(parts) >= 12
    # not exact for an option: the smile is linear between its quotes, so the price has kinks
    assert sum(d for _, d in parts) == pytest.approx(greeks(NG_SWAPTION).delta, rel=2e-2)


@pytest.mark.parametrize("commodity", ["NYMEX:NG", "NYMEX:CL", "ICE:B"])
def test_delta_by_expiry_of_an_option_sums_to_its_delta(commodity):
    option = at_level(NG_CALL, commodity)
    parts = delta_by_expiry([option], commodity)
    assert sum(d for _, d in parts) == pytest.approx(greeks(option).delta, rel=2e-2)


@pytest.mark.parametrize("commodity", ["NYMEX:NG", "NYMEX:CL", "ICE:B"])
def test_delta_by_expiry_of_a_swap_sums_exactly_to_its_delta(commodity):
    swap = at_level(NG_SWAP, commodity)
    parts = delta_by_expiry([swap], commodity)
    assert len(parts) == 12
    assert sum(d for _, d in parts) == pytest.approx(greeks(swap).delta, rel=1e-6)


def test_delta_by_expiry_of_other_commodity_is_empty():
    assert delta_by_expiry([NG_SWAPTION], "ICE:B") == []


def test_delta_by_expiry_of_one_option_is_on_its_contract_and_the_neighbours():
    parts = delta_by_expiry([NG_CALL], "NYMEX:NG")
    assert 1 <= len(parts) <= 3


def test_bump_changes_price_and_zero_bump_does_not():
    base = price([NG_CALL])[0]
    assert price([NG_CALL], [Bump(commodity="NYMEX:NG")])[0] == pytest.approx(base)
    assert price([NG_CALL], [Bump(commodity="NYMEX:NG", forward_pct=10)])[0] > base
    assert price([NG_CALL], [Bump(commodity="NYMEX:NG", vol_points=5)])[0] > base
    assert price([NG_CALL], [Bump(commodity="ICE:B", forward_pct=10)])[0] == pytest.approx(base)


def test_price_keeps_the_order_of_the_tickets():
    both = price([NG_CALL, NG_SWAP])
    assert both == pytest.approx([price([NG_CALL])[0], price([NG_SWAP])[0]])


def test_ladder_is_monotonic_for_a_long_call():
    points = ladder(NG_CALL, [-20, -10, 0, 10, 20])
    prices = [p for _, p in points]
    assert [s for s, _ in points] == [-20, -10, 0, 10, 20]
    assert prices == sorted(prices) and prices[0] < prices[-1]
    assert prices[2] == pytest.approx(price([NG_CALL])[0])


def test_book_vega_ignores_other_commodities():
    assert book_vega([NG_CALL, NG_SWAP], "NYMEX:NG") == pytest.approx(greeks(NG_CALL).vega, rel=1e-6)
    assert book_vega([NG_CALL], "ICE:B") == 0.0


def test_greeks_of_one_ticket_take_less_than_three_seconds():
    import time

    greeks(NG_CALL)  # the first call starts the worker processes
    start = time.perf_counter()
    greeks(NG_SWAPTION)
    assert time.perf_counter() - start < 3.0
