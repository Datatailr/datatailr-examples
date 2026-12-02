import pytest
from pydantic import TypeAdapter, ValidationError

from ore_desk.common.tickets import (
    AveragePriceOption,
    EuropeanOption,
    OptionStrip,
    Swap,
    Swaption,
    Ticket,
    exposure_window,
)
from ore_desk.tests.helpers import sample_tickets

OPTION = dict(commodity="NYMEX:NG", quantity=1000, option_type="call", position="long", strike=3.5, expiry="2026-04-19")
SWAP = dict(commodity="ICE:B", quantity=1000, pay_fixed=True, fixed_price=70, first_month="2026-01", last_month="2026-12")
APO = dict(commodity="NYMEX:CL", quantity=1000, option_type="put", position="short", strike=70, start="2025-10-01", end="2025-10-31")
SWAPTION = dict(SWAP, position="long", exercise="2025-11-20")
STRIP = dict(commodity="NYMEX:NG", quantity=1000, option_type="call", position="long", strike=3.5, first_month="2026-01", last_month="2026-12")


def test_valid_tickets_load():
    assert len(sample_tickets()) == 5


@pytest.mark.parametrize("expiry", ["2025-02-10", "2025-01-01", "2032-01-01"])
def test_option_expiry_must_be_after_market_date_and_before_2032(expiry):
    with pytest.raises(ValidationError):
        EuropeanOption(**dict(OPTION, expiry=expiry))


@pytest.mark.parametrize("field,value", [("quantity", 0), ("quantity", -5), ("strike", 0)])
def test_quantity_and_strike_must_be_above_zero(field, value):
    with pytest.raises(ValidationError):
        EuropeanOption(**dict(OPTION, **{field: value}))


def test_unknown_commodity_is_rejected():
    with pytest.raises(ValidationError):
        EuropeanOption(**dict(OPTION, commodity="NYMEX:XX"))


def test_unknown_field_is_rejected():
    with pytest.raises(ValidationError):
        EuropeanOption(**dict(OPTION, colour="red"))


def test_last_month_before_first_month_is_rejected():
    with pytest.raises(ValidationError, match="last_month"):
        Swap(**dict(SWAP, first_month="2026-06", last_month="2026-05"))


def test_month_must_have_the_form_yyyy_mm():
    with pytest.raises(ValidationError):
        Swap(**dict(SWAP, first_month="2026-13"))


def test_first_month_must_start_after_market_date():
    with pytest.raises(ValidationError):
        OptionStrip(**dict(STRIP, first_month="2025-02", last_month="2025-06"))


def test_more_than_36_months_is_rejected():
    with pytest.raises(ValidationError, match="36"):
        Swap(**dict(SWAP, first_month="2026-01", last_month="2029-01"))


def test_36_months_is_accepted():
    assert Swap(**dict(SWAP, first_month="2026-01", last_month="2028-12"))


def test_apo_end_before_start_is_rejected():
    with pytest.raises(ValidationError, match="end"):
        AveragePriceOption(**dict(APO, start="2025-10-31", end="2025-10-01"))


def test_apo_start_must_be_after_market_date():
    with pytest.raises(ValidationError):
        AveragePriceOption(**dict(APO, start="2025-02-01", end="2025-02-28"))


def test_swaption_exercise_must_be_before_first_month():
    with pytest.raises(ValidationError, match="exercise"):
        Swaption(**dict(SWAPTION, exercise="2026-01-01"))


def test_swaption_exercise_must_be_after_market_date():
    with pytest.raises(ValidationError):
        Swaption(**dict(SWAPTION, exercise="2025-02-10"))


def test_ticket_union_picks_the_model_from_product():
    ticket = TypeAdapter(Ticket).validate_python(dict(SWAP, product="swap"))
    assert isinstance(ticket, Swap)


def test_ticket_union_rejects_unknown_product():
    with pytest.raises(ValidationError):
        TypeAdapter(Ticket).validate_python(dict(SWAP, product="forward"))


def test_exposure_window_of_each_product():
    option, strip, apo, swap, swaption = sample_tickets()
    # the window holds the expiry date of every futures contract that the trade can read
    assert [d.isoformat() for d in exposure_window(option)] == ["2026-04-19", "2026-05-24"]
    assert [d.isoformat() for d in exposure_window(apo)] == ["2025-10-01", "2025-12-05"]
    for ticket in (strip, swap, swaption):
        assert [d.isoformat() for d in exposure_window(ticket)] == ["2025-11-01", "2026-12-01"]
