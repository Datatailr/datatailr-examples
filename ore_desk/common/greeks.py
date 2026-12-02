"""Prices and Greeks by bump and revalue.

Every Greek comes from the same method: shift market quotes, run ORE
again, and take the difference. The pricing service and the nightly
workflow both call this module, so they show the same numbers.

Delta is the price change for a 1 USD rise of the whole forward curve. It
equals the hedge volume in MMBtu or barrels. Gamma is the change of delta
for a 1 USD rise. Vega is the price change in USD for a rise of the
volatility surface by one point.

The bumped delta of an option is a few percent away from the Black
formula delta. The volatility surface of the sample market is quoted by
delta, so the volatility at a fixed strike moves with the forward.
"""

from datetime import date, timedelta

from pydantic import BaseModel

from ore_desk.common import engine, market
from ore_desk.common.constants import LOT_SIZE, UNIT
from ore_desk.common.market import Bump
from ore_desk.common.tickets import exposure_window
from ore_desk.common.trade_xml import to_trade_xml

FORWARD_STEP = 0.01  # the forward shift, as a share of the first forward price
NOISE = 1e-9
# The volatility at an expiry is read between the smiles of the neighbour contracts. Each smile
# is quoted by delta, so it moves with its own future. The buckets therefore include one
# contract before and one after the contracts that the trade reads.
NEIGHBOUR = timedelta(days=35)


class Greeks(BaseModel):
    price: float
    delta: float  # MMBtu or barrels
    gamma: float  # units for each USD
    vega: float  # USD for each volatility point
    delta_lots: float  # delta in futures contracts
    unit: str


def _trades(tickets: list) -> list[str]:
    return [to_trade_xml(ticket, f"T{index}") for index, ticket in enumerate(tickets)]


def _values(result: engine.OreResult, count: int) -> list[float]:
    return [result.npv[f"T{index}"] for index in range(count)]


def _lines(bumps: list[Bump] | None) -> list[str]:
    return market.apply_bumps(market.default_lines(), bumps or [])


def _step(lines: list[str], commodity: str) -> float:
    return FORWARD_STEP * market.forward_curve(lines, commodity)[0][1]


def price(tickets: list, bumps: list[Bump] | None = None) -> list[float]:
    """The price of each ticket in USD, in the order of the tickets."""
    if not tickets:
        return []
    return _values(engine.run_ore(_trades(tickets), _lines(bumps)), len(tickets))


def book_greeks(tickets: list, commodity: str, bumps: list[Bump] | None = None) -> Greeks:
    """The Greeks of the tickets against one commodity. Four ORE runs."""
    if not tickets:
        return Greeks(price=0, delta=0, gamma=0, vega=0, delta_lots=0, unit=UNIT[commodity])
    lines = _lines(bumps)
    step = _step(lines, commodity)
    trades = _trades(tickets)
    shifts = [
        Bump(commodity=commodity, forward_abs=step),
        Bump(commodity=commodity, forward_abs=-step),
        Bump(commodity=commodity, vol_points=1),
    ]
    jobs = [(trades, lines)] + [(trades, market.apply_bumps(lines, [shift])) for shift in shifts]
    base, up, down, vol_up = (sum(_values(result, len(tickets))) for result in engine.run_many(jobs))
    delta = (up - down) / (2 * step)
    return Greeks(
        price=base,
        delta=delta,
        gamma=(up - 2 * base + down) / step**2,
        vega=vol_up - base,
        delta_lots=delta / LOT_SIZE[commodity],
        unit=UNIT[commodity],
    )


def greeks(ticket, bumps: list[Bump] | None = None) -> Greeks:
    """The price and the Greeks of one ticket."""
    return book_greeks([ticket], ticket.commodity, bumps)


def delta_by_expiry(tickets: list, commodity: str, bumps: list[Bump] | None = None) -> list[tuple[date, float]]:
    """The delta against each futures contract: one forward quote is shifted up and down at a time."""
    tickets = [ticket for ticket in tickets if ticket.commodity == commodity]
    if not tickets:
        return []
    lines = _lines(bumps)
    step = _step(lines, commodity)
    windows = [exposure_window(ticket) for ticket in tickets]
    first = min(start for start, _ in windows) - NEIGHBOUR
    last = max(end for _, end in windows) + NEIGHBOUR
    expiries = [expiry for expiry, _ in market.forward_curve(lines, commodity) if first <= expiry <= last]
    trades = _trades(tickets)
    jobs = [
        (trades, market.bump_one_forward(lines, commodity, expiry, shift))
        for expiry in expiries
        for shift in (step, -step)
    ]
    totals = [sum(_values(result, len(tickets))) for result in engine.run_many(jobs)]
    deltas = [(up - down) / (2 * step) for up, down in zip(totals[0::2], totals[1::2])]
    largest = max((abs(delta) for delta in deltas), default=0.0)
    return [(expiry, delta) for expiry, delta in zip(expiries, deltas) if abs(delta) > NOISE * largest]


def ladder(ticket, shifts_pct: list[float], bumps: list[Bump] | None = None) -> list[tuple[float, float]]:
    """The price of the ticket for each relative shift of its forward curve."""
    lines = _lines(bumps)
    trades = _trades([ticket])
    jobs = [
        (trades, market.apply_bumps(lines, [Bump(commodity=ticket.commodity, forward_pct=shift)]))
        for shift in shifts_pct
    ]
    return [(shift, result.npv["T0"]) for shift, result in zip(shifts_pct, engine.run_many(jobs))]


def book_vega(tickets: list, commodity: str, bumps: list[Bump] | None = None) -> float:
    """The vega of the tickets against the volatility of one commodity."""
    tickets = [ticket for ticket in tickets if ticket.commodity == commodity]
    if not tickets:
        return 0.0
    lines = _lines(bumps)
    trades = _trades(tickets)
    jobs = [(trades, lines), (trades, market.apply_bumps(lines, [Bump(commodity=commodity, vol_points=1)]))]
    base, vol_up = (sum(_values(result, len(tickets))) for result in engine.run_many(jobs))
    return vol_up - base
