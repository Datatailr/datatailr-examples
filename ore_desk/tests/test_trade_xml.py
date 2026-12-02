import xml.etree.ElementTree as ET

import pytest

from ore_desk.common.constants import COMMODITIES
from ore_desk.common.trade_xml import ORE_TYPE, to_trade_xml
from ore_desk.tests.helpers import at_level, sample_tickets

TICKETS = sample_tickets()


@pytest.mark.parametrize("ticket", TICKETS, ids=lambda t: t.product)
def test_xml_has_trade_type_and_id(ticket):
    root = ET.fromstring(to_trade_xml(ticket, "T1"))
    assert root.tag == "Trade"
    assert root.get("id") == "T1"
    assert root.findtext("TradeType") == ORE_TYPE[ticket.product]


def test_xml_names_the_commodity_of_the_ticket():
    for ticket in TICKETS:
        xml = to_trade_xml(at_level(ticket, "ICE:B"), "T1")
        assert "<Name>ICE:B</Name>" in xml and "NYMEX:NG" not in xml


def test_month_schedule_runs_to_the_first_day_after_the_last_month():
    root = ET.fromstring(to_trade_xml(TICKETS[3], "T1"))
    rules = root.find(".//ScheduleData/Rules")
    assert (rules.findtext("StartDate"), rules.findtext("EndDate"), rules.findtext("Tenor")) == ("2026-01-01", "2027-01-01", "1M")


@pytest.mark.parametrize("commodity", COMMODITIES)
@pytest.mark.parametrize("ticket", TICKETS, ids=lambda t: t.product)
def test_all_fifteen_combinations_price(ticket, commodity):
    pytest.importorskip("ORE")
    from ore_desk.common.engine import run_ore

    assert abs(run_ore([to_trade_xml(at_level(ticket, commodity), "T1")]).npv["T1"]) > 1.0


def _price(ticket):
    from ore_desk.common.engine import run_ore

    return run_ore([to_trade_xml(ticket, "T1")]).npv["T1"]


def test_long_call_and_short_call_have_opposite_price():
    pytest.importorskip("ORE")
    long_call = TICKETS[0]
    short_call = long_call.model_copy(update={"position": "short"})
    assert _price(long_call) > 0
    assert _price(short_call) == pytest.approx(-_price(long_call))


def test_pay_fixed_and_receive_fixed_swap_sum_to_zero():
    pytest.importorskip("ORE")
    swap = TICKETS[3]
    assert _price(swap) + _price(swap.model_copy(update={"pay_fixed": False})) == pytest.approx(0, abs=1e-6)


def test_payer_swaption_is_worth_more_at_a_lower_fixed_price():
    pytest.importorskip("ORE")
    swaption = TICKETS[4]
    assert _price(swaption.model_copy(update={"fixed_price": 3.0})) > _price(swaption) > 0


def test_strip_of_one_month_scales_with_quantity():
    pytest.importorskip("ORE")
    strip = TICKETS[1].model_copy(update={"last_month": "2026-01"})
    assert _price(strip.model_copy(update={"quantity": 600000})) == pytest.approx(2 * _price(strip))


# ---- which futures contract a trade prices on

JAN_CONTRACT = {"NYMEX:NG": "2025-12-29", "NYMEX:CL": "2025-12-19", "ICE:B": "2025-11-28"}  # expiry of the Jan-26 future
FIRST_AFTER_DEC_1 = {"NYMEX:NG": "2025-12-29", "NYMEX:CL": "2025-12-19", "ICE:B": "2025-12-30"}


def _one_month(ticket, commodity):
    return at_level(ticket, commodity).model_copy(update={"first_month": "2026-01", "last_month": "2026-01"})


@pytest.mark.parametrize("commodity", COMMODITIES)
@pytest.mark.parametrize("index", [1, 3], ids=["strip", "swap"])
def test_a_january_month_settles_on_the_january_futures_contract(index, commodity):
    pytest.importorskip("ORE")
    from ore_desk.common.greeks import delta_by_expiry

    buckets = delta_by_expiry([_one_month(TICKETS[index], commodity)], commodity)
    assert [expiry.isoformat() for expiry, _ in buckets] == [JAN_CONTRACT[commodity]]


@pytest.mark.parametrize("commodity", COMMODITIES)
def test_an_option_prices_on_the_first_future_that_expires_on_or_after_it(commodity):
    pytest.importorskip("ORE")
    from ore_desk.common.greeks import delta_by_expiry

    option = at_level(TICKETS[0], commodity).model_copy(update={"expiry": __import__("datetime").date(2025, 12, 1)})
    buckets = dict((expiry.isoformat(), delta) for expiry, delta in delta_by_expiry([option], commodity))
    # The rest of the delta is on the contract before it. The smile of that contract is quoted
    # by delta, so it moves with its own future, and the option volatility is read between two smiles.
    assert max(buckets, key=buckets.get) == FIRST_AFTER_DEC_1[commodity]
    assert buckets[FIRST_AFTER_DEC_1[commodity]] > 0.85 * sum(buckets.values())


def test_option_xml_names_its_futures_contract():
    root = ET.fromstring(to_trade_xml(TICKETS[0], "T1"))  # NG call that expires 2026-04-19
    data = root.find("CommodityOptionData")
    assert (data.findtext("IsFuturePrice"), data.findtext("FutureExpiryDate")) == ("true", "2026-04-28")


def test_swaption_exercise_after_the_first_contract_expiry_is_rejected():
    brent = at_level(TICKETS[4], "ICE:B").model_copy(update={"exercise": __import__("datetime").date(2025, 12, 15)})
    with pytest.raises(ValueError, match="exercise"):  # the Jan-26 Brent future expires 2025-11-28
        to_trade_xml(brent, "T1")
    gas = TICKETS[4].model_copy(update={"exercise": __import__("datetime").date(2025, 12, 15)})
    assert to_trade_xml(gas, "T1")  # the Jan-26 gas future expires 2025-12-29


def test_a_first_month_whose_contract_expired_before_the_market_date_is_rejected():
    brent = at_level(TICKETS[3], "ICE:B").model_copy(update={"first_month": "2025-03", "last_month": "2025-06"})
    with pytest.raises(ValueError, match="first_month"):  # the Mar-25 Brent future expired 2025-01-31
        to_trade_xml(brent, "T1")
