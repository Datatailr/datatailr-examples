"""Turn a trade ticket into the trade XML that ORE reads.

The XML shapes follow the trade files in Examples/Products/Example_Trades
of the ORE repository, at tag v1.8.18.0.
"""

from xml.sax.saxutils import escape

from ore_desk.common import market
from ore_desk.common.constants import MARKET_DATE
from ore_desk.common.tickets import month_start, next_month_start

ORE_TYPE = {
    "option": "CommodityOption",
    "strip": "CommodityOptionStrip",
    "apo": "CommodityAveragePriceOption",
    "swap": "CommoditySwap",
    "swaption": "CommoditySwaption",
}

ENVELOPE = "<Envelope><CounterParty>CPTY</CounterParty><NettingSetId>NS</NettingSetId></Envelope>"
PAYMENT = "<PaymentLag>5</PaymentLag><PaymentConvention>Following</PaymentConvention><PaymentCalendar>US-NYSE</PaymentCalendar>"


def _bool(value: bool) -> str:
    return "true" if value else "false"


def _schedule(ticket) -> str:
    """Monthly periods from the first day of the first month to the first day after the last month."""
    return (
        "<ScheduleData><Rules>"
        f"<StartDate>{month_start(ticket.first_month)}</StartDate>"
        f"<EndDate>{next_month_start(ticket.last_month)}</EndDate>"
        "<Tenor>1M</Tenor><Calendar>NullCalendar</Calendar><Convention>Unadjusted</Convention><Rule>Backward</Rule>"
        "</Rules></ScheduleData>"
    )


def _floating_leg(ticket, payer: bool) -> str:
    """A leg that pays, for each month, the final settlement price of the futures contract of that month.

    `IsInArrears` false makes ORE take the contract month from the start of the
    period. With the ORE default, a January period settles on the February future.
    """
    return (
        f"<LegData><LegType>CommodityFloating</LegType><Payer>{_bool(payer)}</Payer><Currency>USD</Currency>{PAYMENT}"
        "<CommodityFloatingLegData>"
        f"<Name>{ticket.commodity}</Name><PriceType>FutureSettlement</PriceType>"
        f"<Quantities><Quantity>{ticket.quantity!r}</Quantity></Quantities>"
        "<CommodityQuantityFrequency>PerCalculationPeriod</CommodityQuantityFrequency>"
        "<CommodityPayRelativeTo>CalculationPeriodStartDate</CommodityPayRelativeTo>"
        "<IsInArrears>false</IsInArrears><PricingDateRule>FutureExpiryDate</PricingDateRule>"
        f"</CommodityFloatingLegData>{_schedule(ticket)}</LegData>"
    )


def _fixed_leg(ticket, payer: bool) -> str:
    return (
        f"<LegData><LegType>CommodityFixed</LegType><Payer>{_bool(payer)}</Payer><Currency>USD</Currency>{PAYMENT}"
        "<CommodityFixedLegData>"
        f"<Prices><Price>{ticket.fixed_price!r}</Price></Prices>"
        "<CommodityPayRelativeTo>CalculationPeriodStartDate</CommodityPayRelativeTo>"
        f"</CommodityFixedLegData>{_schedule(ticket)}</LegData>"
    )


def _swap_legs(ticket) -> str:
    return _fixed_leg(ticket, payer=ticket.pay_fixed) + _floating_leg(ticket, payer=not ticket.pay_fixed)


def _option(ticket) -> str:
    return (
        "<CommodityOptionData><OptionData>"
        f"<LongShort>{ticket.position.capitalize()}</LongShort><OptionType>{ticket.option_type.capitalize()}</OptionType>"
        "<Style>European</Style><Settlement>Cash</Settlement><PayOffAtExpiry>false</PayOffAtExpiry>"
        f"<ExerciseDates><ExerciseDate>{ticket.expiry}</ExerciseDate></ExerciseDates>"
        "</OptionData>"
        f"<Name>{ticket.commodity}</Name><Currency>USD</Currency>"
        f"<Strike>{ticket.strike!r}</Strike><Quantity>{ticket.quantity!r}</Quantity>"
        # The option is on one futures contract: the first that expires on or after the option expiry.
        # With no contract named, ORE reads the forward curve between two futures.
        f"<IsFuturePrice>true</IsFuturePrice>"
        f"<FutureExpiryDate>{market.underlying_expiry(ticket.commodity, ticket.expiry)}</FutureExpiryDate>"
        "</CommodityOptionData>"
    )


def _strip(ticket) -> str:
    side = "Calls" if ticket.option_type == "call" else "Puts"
    return (
        f"<CommodityOptionStripData>{_floating_leg(ticket, payer=False)}"
        f"<{side}><LongShorts><LongShort>{ticket.position.capitalize()}</LongShort></LongShorts>"
        f"<Strikes><Strike>{ticket.strike!r}</Strike></Strikes></{side}>"
        "</CommodityOptionStripData>"
    )


def _apo(ticket) -> str:
    return (
        "<CommodityAveragePriceOptionData><OptionData>"
        f"<LongShort>{ticket.position.capitalize()}</LongShort><OptionType>{ticket.option_type.capitalize()}</OptionType>"
        f"<Style>European</Style><ExerciseDates><ExerciseDate>{ticket.end}</ExerciseDate></ExerciseDates>"
        "</OptionData>"
        f"<Name>{ticket.commodity}</Name><Currency>USD</Currency>"
        f"<Quantity>{ticket.quantity!r}</Quantity><Strike>{ticket.strike!r}</Strike>"
        "<PriceType>FutureSettlement</PriceType>"
        f"<StartDate>{ticket.start}</StartDate><EndDate>{ticket.end}</EndDate>"
        "<PaymentCalendar>US-NYSE</PaymentCalendar><PaymentLag>5</PaymentLag><PaymentConvention>Following</PaymentConvention>"
        "<PricingCalendar>US-NYSE</PricingCalendar>"
        "<CommodityQuantityFrequency>PerCalculationPeriod</CommodityQuantityFrequency>"
        "<CommodityPayRelativeTo>CalculationPeriodEndDate</CommodityPayRelativeTo>"
        "<FutureMonthOffset>0</FutureMonthOffset><DeliveryRollDays>0</DeliveryRollDays><IncludePeriodEnd>true</IncludePeriodEnd>"
        "</CommodityAveragePriceOptionData>"
    )


def _swap(ticket) -> str:
    return f"<SwapData>{_swap_legs(ticket)}</SwapData>"


def _swaption(ticket) -> str:
    return (
        "<CommoditySwaptionData><OptionData>"
        f"<LongShort>{ticket.position.capitalize()}</LongShort><Settlement>Cash</Settlement>"
        f"<ExerciseDates><ExerciseDate>{ticket.exercise}</ExerciseDate></ExerciseDates>"
        f"</OptionData>{_swap_legs(ticket)}</CommoditySwaptionData>"
    )


_BODY = {"option": _option, "strip": _strip, "apo": _apo, "swap": _swap, "swaption": _swaption}


def _contract_expiry(ticket, field: str):
    """The expiry of the futures contract of `first_month` or `last_month`, or a ValueError that names the field."""
    month = getattr(ticket, field)
    try:
        return market.contract_expiry(ticket.commodity, month)
    except ValueError:
        first_on_curve = market.futures_expiries(ticket.commodity)[0]
        # the contract of month M expires before M starts, so a month at or before this one is in the past
        if month_start(month) <= first_on_curve.replace(day=1):
            raise ValueError(
                f"{field}: the {month} futures contract expired before the market date {MARKET_DATE}"
            ) from None
        raise ValueError(f"{field}: the {ticket.commodity} forward curve has no futures contract for {month}") from None


def check_against_market(ticket) -> None:
    """The checks that need the futures expiry dates of the market. Raises ValueError with the reason."""
    if ticket.product in ("strip", "swap", "swaption"):
        first_expiry = _contract_expiry(ticket, "first_month")
        _contract_expiry(ticket, "last_month")
        if first_expiry <= MARKET_DATE:
            raise ValueError(
                f"first_month: the {ticket.first_month} futures contract expired on {first_expiry}, "
                f"which is not after the market date {MARKET_DATE}"
            )
        if ticket.product == "swaption" and ticket.exercise >= first_expiry:
            raise ValueError(
                f"exercise must be before {first_expiry}, the expiry of the {ticket.first_month} futures contract"
            )


def to_trade_xml(ticket, trade_id: str) -> str:
    """One `<Trade>` element for ORE. Raises ValueError if the ticket does not fit the market."""
    check_against_market(ticket)
    return (
        f'<Trade id="{escape(trade_id, {chr(34): "&quot;"})}">'
        f"<TradeType>{ORE_TYPE[ticket.product]}</TradeType>{ENVELOPE}{_BODY[ticket.product](ticket)}</Trade>"
    )
