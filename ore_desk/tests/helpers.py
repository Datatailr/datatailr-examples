"""Shared test data: one ORE trade and the Black formula."""

import math
from statistics import NormalDist

_N = NormalDist().cdf

NG_PUT = """<Trade id="NG_PUT">
  <TradeType>CommodityOption</TradeType>
  <Envelope><CounterParty>CPTY</CounterParty><NettingSetId>NS</NettingSetId></Envelope>
  <CommodityOptionData>
    <OptionData>
      <LongShort>Short</LongShort>
      <OptionType>Put</OptionType>
      <Style>European</Style>
      <Settlement>Cash</Settlement>
      <PayOffAtExpiry>false</PayOffAtExpiry>
      <ExerciseDates><ExerciseDate>2026-04-19</ExerciseDate></ExerciseDates>
    </OptionData>
    <Name>NYMEX:NG</Name>
    <Currency>USD</Currency>
    <Strike>3.5</Strike>
    <Quantity>500000</Quantity>
  </CommodityOptionData>
</Trade>"""


def _d1_d2(forward, strike, vol, time):
    d1 = (math.log(forward / strike) + 0.5 * vol * vol * time) / (vol * math.sqrt(time))
    return d1, d1 - vol * math.sqrt(time)


def black_put(forward, strike, vol, time, discount):
    d1, d2 = _d1_d2(forward, strike, vol, time)
    return discount * (strike * _N(-d2) - forward * _N(-d1))


def black_call(forward, strike, vol, time, discount):
    d1, d2 = _d1_d2(forward, strike, vol, time)
    return discount * (forward * _N(d1) - strike * _N(d2))


def black_put_delta(forward, strike, vol, time, discount):
    d1, _ = _d1_d2(forward, strike, vol, time)
    return discount * (_N(d1) - 1)


def bump_ng_forwards(line, amount):
    """Add `amount` to the value of a NYMEX:NG forward quote line."""
    day, key, value = line.strip().split(",")
    if key.startswith("COMMODITY_FWD/PRICE/NYMEX:NG/"):
        value = repr(float(value) + amount)
    return f"{day},{key},{value}"


PRICE_LEVEL = {"NYMEX:NG": 3.5, "NYMEX:CL": 70.0, "ICE:B": 72.0}


def sample_tickets():
    """One ticket for each product, on NYMEX:NG."""
    from ore_desk.common.tickets import AveragePriceOption, EuropeanOption, OptionStrip, Swap, Swaption

    return [
        EuropeanOption(commodity="NYMEX:NG", quantity=500000, option_type="call", position="long", strike=3.5, expiry="2026-04-19"),
        OptionStrip(commodity="NYMEX:NG", quantity=300000, option_type="call", position="long", strike=3.5, first_month="2026-01", last_month="2026-12"),
        AveragePriceOption(commodity="NYMEX:NG", quantity=300000, option_type="put", position="long", strike=3.5, start="2025-10-01", end="2025-10-31"),
        Swap(commodity="NYMEX:NG", quantity=300000, pay_fixed=True, fixed_price=3.5, first_month="2026-01", last_month="2026-12"),
        Swaption(commodity="NYMEX:NG", quantity=300000, position="long", pay_fixed=True, exercise="2025-11-20", fixed_price=3.5, first_month="2026-01", last_month="2026-12"),
    ]


def at_level(ticket, commodity):
    """The same ticket on another commodity, with a strike near its forward price."""
    field = "strike" if hasattr(ticket, "strike") else "fixed_price"
    return ticket.model_copy(update={"commodity": commodity, field: PRICE_LEVEL[commodity]})
