"""Build the ORE input bundle in ore_desk/common/ore_input from the ORE examples.

Run it from the repository root, in an environment that has the ORE wheel:

    python -m ore_desk.tools.build_ore_input

The tool downloads the input files of the ORE example "Products" at one
release tag. It keeps the USD curves and three commodities, and writes a
small market that ORE loads in a fraction of a second.

The quote and fixing files have the extension .txt, not .csv. Datatailr
does not package a file that git ignores, and many developers ignore
*.csv in their own git configuration.
"""

import tempfile
import urllib.request
from pathlib import Path

from ore_desk.common.engine import INPUT_DIR, run_ore

TAG = "v1.8.18.0"
BASE_URL = f"https://raw.githubusercontent.com/OpenSourceRisk/Engine/{TAG}"
COMMODITIES = ("NYMEX:NG", "NYMEX:CL", "ICE:B")
COPIED = ("conventions.xml", "curveconfig.xml", "pricingengine.xml")
FIXING_INDICES = ("USD-SOFR", "USD-FedFunds")

TODAYS_MARKET = """<TodaysMarket>
  <Configuration id="default">
    <DiscountingCurvesId>default</DiscountingCurvesId>
    <IndexForwardingCurvesId>default</IndexForwardingCurvesId>
    <CommodityCurvesId>default</CommodityCurvesId>
    <CommodityVolatilitiesId>default</CommodityVolatilitiesId>
  </Configuration>
  <DiscountingCurves id="default">
    <DiscountingCurve currency="USD">Yield/USD/USD-FedFunds</DiscountingCurve>
  </DiscountingCurves>
  <IndexForwardingCurves id="default">
    <Index name="USD-FedFunds">Yield/USD/USD-FedFunds</Index>
    <Index name="USD-SOFR">Yield/USD/USD-SOFR</Index>
  </IndexForwardingCurves>
  <CommodityCurves id="default">
    <CommodityCurve name="ICE:B">Commodity/USD/ICE:B</CommodityCurve>
    <CommodityCurve name="NYMEX:CL">Commodity/USD/NYMEX:CL</CommodityCurve>
    <CommodityCurve name="NYMEX:NG">Commodity/USD/NYMEX:NG</CommodityCurve>
  </CommodityCurves>
  <CommodityVolatilities id="default">
    <CommodityVolatility name="ICE:B">CommodityVolatility/USD/ICE:B</CommodityVolatility>
    <CommodityVolatility name="NYMEX:CL">CommodityVolatility/USD/NYMEX:CL</CommodityVolatility>
    <CommodityVolatility name="NYMEX:NG">CommodityVolatility/USD/NYMEX:NG</CommodityVolatility>
  </CommodityVolatilities>
</TodaysMarket>
"""

PROBE_TRADE = """<Trade id="PROBE_{index}">
  <TradeType>CommodityOption</TradeType>
  <Envelope><CounterParty>CPTY</CounterParty><NettingSetId>NS</NettingSetId></Envelope>
  <CommodityOptionData>
    <OptionData>
      <LongShort>Long</LongShort><OptionType>Call</OptionType><Style>European</Style>
      <Settlement>Cash</Settlement><PayOffAtExpiry>false</PayOffAtExpiry>
      <ExerciseDates><ExerciseDate>2026-04-19</ExerciseDate></ExerciseDates>
    </OptionData>
    <Name>{name}</Name><Currency>USD</Currency><Strike>10</Strike><Quantity>1</Quantity>
  </CommodityOptionData>
</Trade>"""


def download(path: str) -> str:
    with urllib.request.urlopen(f"{BASE_URL}/{path}") as response:
        return response.read().decode("utf-8")


def data_lines(text: str) -> list[str]:
    return [line.strip() for line in text.splitlines() if line.strip() and not line.startswith("#")]


def is_commodity_quote(key: str) -> bool:
    return any(
        key.startswith(f"COMMODITY_FWD/PRICE/{name}/") or key.startswith(f"COMMODITY_OPTION/RATE_LNVOL/{name}/")
        for name in COMMODITIES
    )


def keep_fixing(index: str) -> bool:
    return index in FIXING_INDICES or any(index.startswith(f"COMM-{name}-") for name in COMMODITIES)


def main() -> None:
    source = "Examples/Products/Input"
    market = data_lines(download(f"{source}/marketdata.csv"))
    fixings = [line for line in data_lines(download(f"{source}/fixings.csv")) if keep_fixing(line.split(",")[1])]

    with tempfile.TemporaryDirectory() as tmp:
        probe_dir = Path(tmp)
        for name in COPIED:
            (probe_dir / name).write_text(download(f"{source}/{name}"))
        (probe_dir / "todaysmarket.xml").write_text(TODAYS_MARKET)
        (probe_dir / "fixings.txt").write_text("\n".join(fixings) + "\n")
        # One run with the full market shows which quotes the USD curves read.
        probes = [PROBE_TRADE.format(index=i, name=name) for i, name in enumerate(COMMODITIES)]
        used = set(run_ore(probes, market, input_dir=probe_dir).market_used)

        kept = [line for line in market if line.split(",")[1] in used or is_commodity_quote(line.split(",")[1])]
        INPUT_DIR.mkdir(parents=True, exist_ok=True)
        for name in (*COPIED, "todaysmarket.xml", "fixings.txt"):
            (INPUT_DIR / name).write_text((probe_dir / name).read_text())
        (INPUT_DIR / "marketdata.txt").write_text("\n".join(kept) + "\n")

    license_text = download("license.txt")
    (INPUT_DIR.parent.parent / "LICENSE-ORE.txt").write_text(license_text)
    print(f"Wrote {len(kept)} quotes and {len(fixings)} fixings to {INPUT_DIR}")


if __name__ == "__main__":
    main()
