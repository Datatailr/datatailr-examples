"""Trade tickets: what a trader types to describe one trade.

A ticket holds contract terms only. The market data stays in the ORE
input files. Each model checks its own terms, so a wrong ticket fails
here with a clear reason and never reaches ORE.
"""

import calendar
from datetime import date, timedelta
from typing import Annotated, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ore_desk.common.constants import LAST_DATE, MARKET_DATE

Commodity = Literal["NYMEX:NG", "NYMEX:CL", "ICE:B"]
OptionType = Literal["call", "put"]
Position = Literal["long", "short"]
Month = Annotated[str, Field(pattern=r"^\d{4}-(0[1-9]|1[0-2])$")]
Positive = Annotated[float, Field(gt=0)]

MAX_MONTHS = 36


def month_start(month: str) -> date:
    return date(int(month[:4]), int(month[5:7]), 1)


def month_end(month: str) -> date:
    first = month_start(month)
    return first.replace(day=calendar.monthrange(first.year, first.month)[1])


def next_month_start(month: str) -> date:
    first = month_start(month)
    return date(first.year + first.month // 12, first.month % 12 + 1, 1)


def month_count(first_month: str, last_month: str) -> int:
    first, last = month_start(first_month), month_start(last_month)
    return (last.year - first.year) * 12 + last.month - first.month + 1


def _check_date(name: str, value: date) -> None:
    if value <= MARKET_DATE:
        raise ValueError(f"{name} must be after the market date {MARKET_DATE}")
    if value > LAST_DATE:
        raise ValueError(f"{name} must not be after {LAST_DATE}")


def _check_months(first_month: str, last_month: str) -> None:
    if month_start(last_month) < month_start(first_month):
        raise ValueError("last_month must not be before first_month")
    if month_count(first_month, last_month) > MAX_MONTHS:
        raise ValueError(f"the delivery period must not be longer than {MAX_MONTHS} months")
    _check_date("first_month", month_start(first_month))
    _check_date("last_month", month_end(last_month))


class _Ticket(BaseModel):
    model_config = ConfigDict(extra="forbid")

    commodity: Commodity
    quantity: Positive  # MMBtu for natural gas, barrels for oil


class EuropeanOption(_Ticket):
    """A European option on the forward price at expiry. The quantity is the total volume."""

    product: Literal["option"] = "option"
    option_type: OptionType
    position: Position
    strike: Positive
    expiry: date

    @model_validator(mode="after")
    def _check(self):
        _check_date("expiry", self.expiry)
        return self


class OptionStrip(_Ticket):
    """One option for each delivery month. The quantity is the volume of each month."""

    product: Literal["strip"] = "strip"
    option_type: OptionType
    position: Position
    strike: Positive
    first_month: Month
    last_month: Month

    @model_validator(mode="after")
    def _check(self):
        _check_months(self.first_month, self.last_month)
        return self


class AveragePriceOption(_Ticket):
    """An option on the average price over a period. The quantity is the total volume."""

    product: Literal["apo"] = "apo"
    option_type: OptionType
    position: Position
    strike: Positive
    start: date
    end: date

    @model_validator(mode="after")
    def _check(self):
        if self.end < self.start:
            raise ValueError("end must not be before start")
        _check_date("start", self.start)
        _check_date("end", self.end)
        return self


class Swap(_Ticket):
    """A fixed-for-floating swap with monthly periods. The quantity is the volume of each month."""

    product: Literal["swap"] = "swap"
    pay_fixed: bool
    fixed_price: Positive
    first_month: Month
    last_month: Month

    @model_validator(mode="after")
    def _check(self):
        _check_months(self.first_month, self.last_month)
        return self


class Swaption(_Ticket):
    """An option to enter a fixed-for-floating swap. The quantity is the volume of each month."""

    product: Literal["swaption"] = "swaption"
    position: Position
    pay_fixed: bool
    exercise: date
    fixed_price: Positive
    first_month: Month
    last_month: Month

    @model_validator(mode="after")
    def _check(self):
        _check_months(self.first_month, self.last_month)
        _check_date("exercise", self.exercise)
        if self.exercise >= month_start(self.first_month):
            raise ValueError("exercise must be before the first day of first_month")
        return self


Ticket = Annotated[
    Union[EuropeanOption, OptionStrip, AveragePriceOption, Swap, Swaption],
    Field(discriminator="product"),
]


AFTER_DATE = timedelta(days=35)  # the next futures expiry is at most this far after any date


def exposure_window(ticket) -> tuple[date, date]:
    """A date range that holds the expiry of every futures contract that the trade can read.

    An option reads the first future that expires on or after its expiry. An
    average price option reads the nearest future on each day of its period.
    A monthly period reads the future of its month, which expires one or two
    months before the month starts.
    """
    if ticket.product == "option":
        return ticket.expiry, ticket.expiry + AFTER_DATE
    if ticket.product == "apo":
        return ticket.start, ticket.end + AFTER_DATE
    first = month_start(ticket.first_month)
    two_months_before = date(first.year - (first.month <= 2), (first.month - 3) % 12 + 1, 1)
    return two_months_before, month_start(ticket.last_month)
