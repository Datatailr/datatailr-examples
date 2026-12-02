"""The sample market as quote lines, and the bumps that the desk applies to it.

A quote line is `date,key,value`. A forward quote has the key
`COMMODITY_FWD/PRICE/<commodity>/USD/<futures expiry date>`. A volatility
quote has a key that starts with `COMMODITY_OPTION/RATE_LNVOL/<commodity>/`.
A bump is a change to these quotes before an ORE run.
"""

import re
from datetime import date
from functools import lru_cache

from pydantic import BaseModel, ConfigDict, Field

from ore_desk.common import engine
from ore_desk.common.constants import EXPIRY_MONTHS_BEFORE, LOT_SIZE, UNIT  # noqa: F401  (part of this module's interface)
from ore_desk.common.tickets import Commodity

VOL_POINT = 0.01  # one volatility point


class Bump(BaseModel):
    """A shift of the forward curve and of the volatility surface of one commodity."""

    model_config = ConfigDict(extra="forbid")

    commodity: Commodity
    forward_pct: float = Field(default=0, gt=-90)  # relative shift of every forward, in percent
    forward_abs: float = 0  # absolute shift of every forward, in USD
    vol_points: float = 0  # absolute shift of every volatility, in points

    @property
    def is_zero(self) -> bool:
        return self.forward_pct == 0 and self.forward_abs == 0 and self.vol_points == 0


def default_lines() -> list[str]:
    return engine.default_market_lines()


def _forward_prefix(commodity: str) -> str:
    return f"COMMODITY_FWD/PRICE/{commodity}/"


def _vol_prefix(commodity: str) -> str:
    return f"COMMODITY_OPTION/RATE_LNVOL/{commodity}/"


def apply_bumps(lines: list[str], bumps: list[Bump]) -> list[str]:
    """The lines with every bump applied. Raises ValueError if a price or a volatility goes to zero or below."""
    bumps = [bump for bump in bumps if not bump.is_zero]
    if not bumps:
        return list(lines)
    out = []
    for line in lines:
        day, key, value = line.split(",")
        for bump in bumps:
            if key.startswith(_forward_prefix(bump.commodity)):
                number = float(value) * (1 + bump.forward_pct / 100) + bump.forward_abs
                if number <= 0:
                    raise ValueError(f"the bump makes a {bump.commodity} forward price zero or negative")
                value = repr(number)
            elif key.startswith(_vol_prefix(bump.commodity)):
                number = float(value) + bump.vol_points * VOL_POINT
                if number <= 0:
                    raise ValueError(f"the bump makes a {bump.commodity} volatility zero or negative")
                value = repr(number)
        out.append(f"{day},{key},{value}")
    return out


def bump_one_forward(lines: list[str], commodity: str, expiry: date, amount: float) -> list[str]:
    """The lines with `amount` added to the forward quote of one futures expiry."""
    target = f"{_forward_prefix(commodity)}USD/{expiry.isoformat()}"
    out = []
    for line in lines:
        day, key, value = line.split(",")
        if key == target:
            value = repr(float(value) + amount)
        out.append(f"{day},{key},{value}")
    return out


def forward_curve(lines: list[str], commodity: str) -> list[tuple[date, float]]:
    """The forward price for each futures expiry date, sorted by date."""
    prefix = f"{_forward_prefix(commodity)}USD/"
    points = []
    for line in lines:
        _, key, value = line.split(",")
        if key.startswith(prefix):
            try:
                points.append((date.fromisoformat(key[len(prefix):]), float(value)))
            except ValueError:
                continue  # a tenor quote such as 1M, not a futures expiry
    return sorted(points)


def atm_vol_curve(lines: list[str], commodity: str) -> list[tuple[str, float]]:
    """The at-the-money volatility of each futures contract. `c1` is the nearest contract."""
    pattern = re.compile(re.escape(f"{_vol_prefix(commodity)}USD/") + r"c(\d+)/ATM/")
    points = []
    for line in lines:
        _, key, value = line.split(",")
        match = pattern.match(key)
        if match:
            points.append((int(match.group(1)), float(value)))
    return [(f"c{number}", vol) for number, vol in sorted(points)]


# ---- futures contracts


@lru_cache(maxsize=None)
def futures_expiries(commodity: str) -> tuple[date, ...]:
    """The expiry date of every futures contract on the forward curve of the sample market."""
    return tuple(expiry for expiry, _ in forward_curve(default_lines(), commodity))


def contract_expiry(commodity: str, month: str) -> date:
    """The expiry date of the futures contract of one month, given as YYYY-MM."""
    index = int(month[:4]) * 12 + int(month[5:7]) - 1 - EXPIRY_MONTHS_BEFORE[commodity]
    for expiry in futures_expiries(commodity):
        if expiry.year * 12 + expiry.month - 1 == index:
            return expiry
    raise ValueError(f"the {commodity} forward curve has no futures contract for {month}")


def underlying_expiry(commodity: str, on_or_after: date) -> date:
    """The expiry date of the first futures contract that expires on or after a date."""
    for expiry in futures_expiries(commodity):
        if expiry >= on_or_after:
            return expiry
    raise ValueError(f"the {commodity} forward curve has no futures contract that expires after {on_or_after}")
