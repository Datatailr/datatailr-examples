# ORE Desk on Datatailr

ORE Desk is a small energy derivatives desk that runs on Datatailr. A trader prices commodity options, swaps and swaptions in a web page. A workflow revalues the book of the desk each night and computes its risk.

The pricing library is ORE (Open Source Risk Engine), an open-source C++ risk library built on QuantLib. ORE has a Python wheel on PyPI with the name `open-source-risk-engine`. No C++ build is necessary.

Every page shows the text "Market date 2025-02-10, ORE sample data". The prices are not live. The market is the sample market that ships with ORE.

## What the desk does

The desk trades natural gas and oil derivatives. It does four things:

1. A trader fills a trade ticket and gets the price and the Greeks in about one second. Greeks are the sensitivities of the price to market inputs.
2. The trader moves a slider to shift the forward curve or the volatility, and sees the new price.
3. The trader adds the trade to the book. The book is the list of trades that the desk holds.
4. Each night, a workflow revalues the book, computes its sensitivities and runs five stress scenarios. The Risk page shows the result.

## The jobs

The example has three Datatailr jobs.

| Job | Kind | What it does |
| --- | --- | --- |
| ORE Desk Pricing API | Service, `http://ore-desk-pricing-api` | Prices one trade ticket with ORE. Returns the price, the Greeks and the market curves. Offers the same functions to AI assistants as MCP tools at `/mcp`. |
| ORE Desk | App (FastAPI) | Shows the Pricer, Market, Book and Risk pages. Sends each pricing request to the Pricing API. |
| ORE Desk Nightly Risk | Workflow, weekdays 22:00 UTC | Revalues the book, computes sensitivities, runs stress scenarios, saves one risk run. |

The jobs fit together like this:

```text
Trader --> ORE Desk (app) --HTTP--> ORE Desk Pricing API --> ORE
               |    ^
     book.json |    | latest risk run
               v    |
           Blob storage <-- ORE Desk Nightly Risk (weekdays 22:00 UTC) --> ORE
```

A service is a program that runs all the time. Other jobs reach it by its host name, with no authentication step. The host name is the service name in lower case, with hyphens for spaces.

A workflow is a set of tasks. Tasks that do not depend on each other run in parallel. The nightly workflow has eleven tasks. The eight risk tasks run in parallel:

```text
load_book --> value_book --+--> sensitivities (one for each commodity) --+--> publish
                           +--> stress_scenario (one for each scenario) -+
```

One bad trade does not stop the run. If ORE cannot price a trade, the run lists it with the reason and leaves it out of the totals. The Risk page shows that list.

The app prices a ticket before it adds the trade to the book. A trade that ORE cannot price does not enter the book.

Only the service and the workflow install the ORE wheel, which is about 80 MB. The app does not import ORE, so its image stays small.

The workflow tasks import ORE directly. They do not call the Pricing API, so a batch run cannot slow the pricer.

## The products

The ticket supports five products on three commodities.

| Product | ORE trade type | Quantity |
| --- | --- | --- |
| European option | `CommodityOption` | Total volume |
| Option strip, one option for each contract month | `CommodityOptionStrip` | Volume of each month |
| Average price option | `CommodityAveragePriceOption` | Total volume |
| Fixed-for-floating swap | `CommoditySwap` | Volume of each month |
| Swaption, an option to enter a swap | `CommoditySwaption` | Volume of each month |

| Commodity | ORE name | Unit | One futures lot |
| --- | --- | --- | --- |
| Henry Hub natural gas | `NYMEX:NG` | MMBtu | 10,000 MMBtu |
| WTI crude oil | `NYMEX:CL` | bbl | 1,000 bbl |
| Brent crude oil | `ICE:B` | bbl | 1,000 bbl |

Each product prices on named futures contracts:

- A strip, a swap and a swaption have a first and a last contract month. Each month settles on the final settlement price of the futures contract of that month. The January gas and WTI futures expire in December. The January Brent future expires in November.
- A European option is an option on one futures contract. The contract is the first that expires on or after the option expiry date.
- An average price option averages the settlement price of the nearest futures contract over its period.

`common/tickets.py` holds the ticket models. Each model checks its own terms. A wrong ticket gets a clear reason and never reaches ORE. `common/trade_xml.py` turns a ticket into the trade XML that ORE reads. It also makes sure that the first contract is not expired, and that a swaption exercise date is before the expiry of the first contract.

## How the Greeks are defined

The project computes every Greek with one method. It shifts market quotes, runs ORE again, and takes the price difference. The pricer and the nightly workflow call the same code in `common/greeks.py`, so both show the same numbers.

| Greek | Definition | Unit |
| --- | --- | --- |
| Delta | Price change for a 1 USD rise of the full forward curve | MMBtu or bbl, and futures lots |
| Gamma | Change of delta for a 1 USD rise of the forward curve | Units for each USD |
| Vega | Price change for a rise of the volatility surface by one point | USD |
| Delta by futures expiry | Delta with a shift of one forward quote only | MMBtu or bbl |

Delta equals the hedge volume. A delta of 250,000 MMBtu means that a sale of 25 gas futures lots hedges the trade.

The bumped delta of an option is a few percent away from the Black formula delta. The volatility surface of the sample market is quoted by option delta, so the volatility at a fixed strike moves with the forward. The ORE price itself equals the Black formula for a European option.

The total Greeks of one ticket need four ORE runs. The service does them in parallel processes. Delta by futures expiry needs two more runs for each futures contract, so the page asks for it only on a click.

The buckets of a swap sum exactly to its delta. The buckets of an option sum to its delta within about 2%. An option also shows a small delta on the contract next to its own. The reason is the same in both cases: each smile is quoted by option delta and moves with its own future.

The variable `ORE_DESK_WORKERS` sets the number of parallel ORE processes. The default is the CPU count of the node, with a maximum of 4. One ORE process uses about 350 MB.

ORE reports a trade that it cannot price with a price of zero and an error message. `common/engine.py` raises an error in that case. The service then answers HTTP 502 with the ORE message, and never returns the zero.

## The sample market and its limits

The market files are in `common/ore_input`. They come from the folder `Examples/Products/Input` of the ORE repository, at tag `v1.8.18.0`. The tool `tools/build_ore_input.py` builds them again.

- The market date is 2025-02-10. Every valuation uses this date.
- The market has forward curves and volatility surfaces for natural gas, WTI and Brent. It has no power curves.
- The tool keeps only the USD curves and the three commodities. One ORE run then takes about 0.3 seconds. The full ORE example market takes about 4 seconds.
- The bundle discounts USD cash flows on the Fed Funds curve. The full ORE example uses a different USD curve, so its prices differ by about 0.3%.
- A ticket date must be after the market date and not after 2031-12-31.
- The volatility surfaces have 27 futures contracts, which is a little more than two years. An option with a later expiry prices with the volatility of the last contract.
- The quote files have the extension `.txt`. Datatailr does not package a file that git ignores, and many developers ignore `*.csv`.

The five stress scenarios are in `common/scenarios.py`.

| Scenario | Forward shift | Volatility shift |
| --- | --- | --- |
| Gas up | Gas +20% | None |
| Gas down | Gas -20% | None |
| Oil down | WTI and Brent -25% | None |
| Volatility up | None | All +10 points |
| Winter spike | Gas +50% | Gas +20 points |

## Run it on a laptop

The ORE wheel for macOS on Apple silicon exists only for Python 3.10. The Linux wheel exists for Python 3.10, 3.11 and 3.12. Do these steps from the repository root.

1. Create an environment with Python 3.10 and install the packages:

   ```bash
   uv venv --python 3.10 .venv310
   uv pip install --python .venv310/bin/python -r ore_desk/requirements-dev.txt
   ```

2. Run the tests:

   ```bash
   .venv310/bin/python -m pytest ore_desk/tests -q
   ```

3. Start the Pricing API on port 8811 and the app on port 8810:

   ```bash
   .venv310/bin/python ore_desk/run_local.py
   ```

4. Open `http://127.0.0.1:8810` in a browser.

5. To fill the Risk page, do one risk run in a second terminal:

   ```bash
   .venv310/bin/python ore_desk/run_local.py risk
   ```

On a laptop, the book and the risk runs are files in the folder `.ore_desk_data`. If the ORE wheel is not installed, the tests that need ORE skip.

## Deploy it to Datatailr

You need the Datatailr SDK and a login to your Datatailr installation. The deploy needs no budget and no secret.

`deploy.py` gives the group `dtusers` access to the app. If your installation has no group with that name, change `APP_GROUP` in `deploy.py`.

Do this step from the repository root:

```bash
python ore_desk/deploy.py
```

The script deploys the service, the app and the workflow. To deploy one job, give its target: `service`, `app` or `workflow`.

The first deploy of the workflow also starts one run. After that run, the Risk page of the app shows the first risk run. A later deploy only saves the new version with its schedule. The button "Run now" on the Risk page starts a run at any time.

A service that fails at start stays down. If the Pricer shows "The pricing service is not reachable", start the service again with `dt job start ore-desk-pricing-api`.

All jobs use Python 3.12. The service and the workflow tasks ask for 4 GB and 2 CPUs. Datatailr provisions a node that fits these numbers. If the pricer is slow for your book, increase them in `deploy.py` and in `workflows/nightly_risk.py`.

The jobs keep these files in blob storage:

| Key | Content |
| --- | --- |
| `ore-desk/book.json` | The book. The first read writes 12 sample trades. |
| `ore-desk/risk/<run time>.json` | One risk run |
| `ore-desk/risk/latest.json` | The newest risk run |

The book is one file. The app is one process, and it changes the book one request at a time. If you run more than one app process, move each trade to its own file, because two processes can overwrite each other.

## Use the pricer from an AI assistant

The Pricing API also speaks MCP (Model Context Protocol), the protocol that an AI assistant uses to call tools. An assistant such as Claude or Copilot can then price a ticket for a user who types the trade in plain words. The endpoint is `/mcp` of the service. It needs no extra job.

The service offers four tools. No tool stores or changes anything.

| Tool | What it returns |
| --- | --- |
| `get_market` | The forward curve and the at-the-money volatilities of each commodity. |
| `price_ticket` | The price and the Greeks of one trade ticket. |
| `delta_by_month` | The delta of one trade ticket against each futures expiry. |
| `price_ladder` | The price of one trade ticket for a list of forward shifts. |

Each tool calls the same function as the REST route, so the assistant and the app get the same numbers.

The Swagger page of the service (`/docs`) lists the endpoint under "MCP". It shows how to connect an assistant, and it has examples that you can send from the page.

### On a laptop

Start the service with `run_local.py`, as the section "Run it on a laptop" shows. The MCP address is `http://127.0.0.1:8811/mcp`. It needs no token.

### On a Datatailr installation

The MCP address has this form:

```text
https://<your Datatailr host>/job/<environment>/ore-desk-pricing-api/mcp?__datatailr_user_cookie__=<API token>
```

The token belongs to one Datatailr user. Datatailr checks the token and the access of that user to the service before the request reaches the service. A user with no access to the job gets no answer from the tools. The service writes one log line for each tool call, with the tool name and the user name. The lines are in the error stream of the job log. Read them with `dt log read -r ore-desk-pricing-api`.

The token is the API token that Datatailr issues for an Excel add-in. Datatailr has no page yet that issues a token for another client. Ask your Datatailr contact for a token.

Do not use the token of a user who also uses an Excel add-in. Datatailr keeps one token for each user, so a new token stops the add-in of that user.

Do not share the address. It holds the token, and the token gives the access of its user. This form is for a proof of concept. The service removes the token from its own access log.

The assistant calls the address from the network of its vendor, not from your computer. Claude and Copilot Studio can reach the service only if your Datatailr host accepts connections from the internet.

Add the address to the assistant as a remote MCP server. In Claude, this is a custom connector. The address was tested with the MCP Python SDK client. A test with Copilot Studio did not connect, and the cause is not known yet.

## Use your own market data

ORE reads market data only in its own text format. To use this example as a template, replace the files in `common/ore_input`.

1. Put your quotes in `marketdata.txt`. Each line is `date,key,value`. Keep the key formats of the sample file.
2. Put the index fixings in `fixings.txt`.
3. Set `MARKET_DATE` and `LAST_DATE` in `common/constants.py`. The banner text follows `MARKET_DATE`.
4. Change the dates of the sample trades in `common/book.py`, so that each date is after the new market date.
5. Change the default dates of the ticket form in `desk_app/static/app.js`.
6. Run the tests. Many tests use dates of the sample market, so change those dates too.

A daily feed can write the quote lines to blob storage. `market.default_lines` is the one function that reads them.

A new commodity needs a change in each of these places:

| File | Change |
| --- | --- |
| `common/ore_input/curveconfig.xml` and `todaysmarket.xml` | The price curve and the volatility surface |
| `common/ore_input/marketdata.txt` | The quotes |
| `common/constants.py` | The name, label, unit, lot size and expiry rule |
| `common/tickets.py` | The name in the `Commodity` type |
| `common/book.py` | The short code for trade ids |
| `desk_app/static/app.js` and `index.html` | The maps at the top of the script, the two commodity lists, and the Risk tiles |

The test of all product and commodity combinations shows a missing curve at once.

## Licenses

ORE and its example input files have the Modified BSD license. The file `LICENSE-ORE.txt` holds the license text. The files in `common/ore_input` are a subset of the ORE example files.

The page uses Chart.js, which has the MIT license. The file `desk_app/static/vendor/LICENSE-chartjs.md` holds that license text.
