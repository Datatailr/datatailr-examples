"""Facts about the sample market that every job shares. This module imports nothing heavy."""

from datetime import date

MARKET_DATE = date(2025, 2, 10)
LAST_DATE = date(2031, 12, 31)  # every forward curve of the sample market goes at least this far
BANNER = f"Market date {MARKET_DATE.isoformat()}, ORE sample data"

COMMODITIES = ("NYMEX:NG", "NYMEX:CL", "ICE:B")
LABEL = {"NYMEX:NG": "Henry Hub natural gas", "NYMEX:CL": "WTI crude oil", "ICE:B": "Brent crude oil"}
UNIT = {"NYMEX:NG": "MMBtu", "NYMEX:CL": "bbl", "ICE:B": "bbl"}
LOT_SIZE = {"NYMEX:NG": 10000, "NYMEX:CL": 1000, "ICE:B": 1000}  # units in one futures contract
# The futures contract of month M expires this many calendar months before M.
# The January gas and WTI futures expire in December. The January Brent future expires in November.
EXPIRY_MONTHS_BEFORE = {"NYMEX:NG": 1, "NYMEX:CL": 1, "ICE:B": 2}
