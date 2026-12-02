"""The stress scenarios of the nightly risk run. A scenario is a named list of bumps."""

from pydantic import BaseModel

from ore_desk.common.market import Bump

NG, WTI, BRT = "NYMEX:NG", "NYMEX:CL", "ICE:B"


class Scenario(BaseModel):
    name: str
    bumps: list[Bump]


SCENARIOS = [
    Scenario(name="Gas up", bumps=[Bump(commodity=NG, forward_pct=20)]),
    Scenario(name="Gas down", bumps=[Bump(commodity=NG, forward_pct=-20)]),
    Scenario(name="Oil down", bumps=[Bump(commodity=WTI, forward_pct=-25), Bump(commodity=BRT, forward_pct=-25)]),
    Scenario(name="Volatility up", bumps=[Bump(commodity=name, vol_points=10) for name in (NG, WTI, BRT)]),
    Scenario(name="Winter spike", bumps=[Bump(commodity=NG, forward_pct=50, vol_points=20)]),
]


def scenario(name: str) -> Scenario:
    for item in SCENARIOS:
        if item.name == name:
            return item
    raise KeyError(f"unknown scenario: {name}")
