# ORE Desk: design

Date: 2026-12-02. Status: approved by the owner on 2026-12-02.

## Intent

ORE Desk is a new example project in `datatailr-examples`. It shows an energy trading desk how to price and risk-manage commodity options and commodity swaptions on Datatailr. A commodity swaption is an option to enter a fixed-for-floating commodity swap.

The pricing library is ORE (Open Source Risk Engine), an open-source C++ risk library built on QuantLib. ORE has a Python wheel on PyPI with the name `open-source-risk-engine`.

The project has two readers. The first is the desk that watches the demo. The second is a developer who copies the folder as a template for a real pricing stack.

## Goals

1. A trader fills a trade ticket in a web page and gets a price and Greeks in a few seconds. Greeks are the sensitivities of the price to market inputs.
2. A trader changes the forward curve or the volatility with a slider and sees the new price.
3. The desk keeps a book of trades. A nightly workflow revalues the book, computes sensitivities and runs stress scenarios.
4. The web page shows the newest nightly risk run.
5. Other jobs can get a price over HTTP from one pricing service.
6. A developer can read the code in one sitting and replace the sample market with real data.

## Non-goals

- Power products. The ORE sample market has no power curves.
- Counterparty exposure and XVA. The first version covers pricing and market risk. A later version can add a Monte Carlo exposure workflow, and the Datatailr autoscaler provisions the nodes that it needs.
- Live market data.
- An Excel add-in. The shared package lets a later add-in call the pricing service without a rewrite.
- Access restrictions. All jobs use the default permissions.
- Interest rate swaptions.

## Anti-goals

- The page must never show the sample market as live prices. Every page states the market date and the words "ORE sample data".
- The template must not need an administrator step before the first deploy. It uses no budget and no secret.
- The app must not import ORE. Only the pricing service and the workflow carry the 80 MB wheel.
- The app must not use Streamlit.

## Constraints

- Target: a Datatailr installation with x86_64 nodes. The autoscaler provisions a node of the correct size from the resources that each job requests, so node size is not a constraint.
- ORE wheel: version 1.8.18.0, `manylinux_2_28_x86_64`, Python 3.10, 3.11 and 3.12. All jobs use `python_version="3.12"`.
- The macOS arm64 wheel exists only for Python 3.10. Local tests that run ORE need a Python 3.10 environment. Tests that do not run ORE must pass on any Python version.
- ORE reads the market only in its own text format. The project ships the input files of the ORE `Examples/Products` folder. The market date is 2025-02-10. The market covers three commodities: NYMEX natural gas (`NYMEX:NG`), WTI crude (`NYMEX:CL`) and Brent (`ICE:B`). Each commodity has a forward curve and a volatility surface.
- All valuations use the date 2025-02-10, because the sample market has that date.
- Datatailr sends only the package folder to the cluster. All runtime code and all ORE input files must be inside `ore_desk/`.
- The repository is public. The ORE input files have the Modified BSD license. The folder must include the ORE license text.

## Approaches

Three approaches were considered.

1. App plus workflow. A FastAPI app calls ORE in-process, and a workflow calls the same package at night. This has two jobs and the least to go wrong. It gives no pricing API.
2. App, pricing service and workflow. A FastAPI service owns interactive pricing, and the app calls the service over HTTP. This has three jobs and gives the desk a pricing API. Datatailr jobs reach a service at `http://<service-name>` with no authentication step, so the extra cost is small.
3. One FastAPI app with a "run risk" button and no workflow. This was dropped because it has no scheduled run, and a long risk run blocks the web process.

The owner picked approach 2.

### App framework

Datatailr deploys apps in Streamlit, Dash, Flask, FastAPI and Panel. The Datatailr app guide prefers Flask or FastAPI for production web apps, because they give routing, templates and performance. The owner ruled out Streamlit.

The app uses FastAPI, deployed with `framework="fastapi"`. The pricing service also uses FastAPI, so the project has one web framework. The `merit_desk` example in this repository uses the same pattern.

## Design

### Jobs

| Job | Kind | What it does |
| --- | --- | --- |
| ORE Desk Pricing API | Service, `http://ore-desk-pricing-api` | Prices one trade with ORE. Returns the price, the Greeks and the sample market curves. |
| ORE Desk | App (FastAPI plus a static page) | Trade ticket, market view, book and risk pages. Calls the Pricing API. Reads the book and the risk runs from blob storage. |
| ORE Desk Nightly Risk | Workflow, weekdays 22:00 UTC | Revalues the book, computes sensitivities, runs stress scenarios, saves one risk run to blob storage. |

Every job name starts with "ORE Desk", so the service host name cannot replace the job of another example.

The app is a FastAPI app with a static HTML and JavaScript page. It reads the name of the signed-in user from the `X-Datatailr-User` request header and shows it. It also records the name on each trade that the user adds to the book.

### Layout

```text
ore_desk/
  deploy.py            deploys one target or all
  run_local.py         runs the service and the app on a laptop
  README.md, metadata.json, LICENSE-ORE.txt
  common/
    tickets.py         trade ticket data classes and their checks
    trade_xml.py       turns a ticket into ORE trade XML
    market.py          loads the sample market, applies bumps, lists curves
    engine.py          runs ORE and returns reports as tables
    book.py            the sample book, load and save
    scenarios.py       the stress scenarios
    store.py           blob storage on the cluster, a local folder on a laptop
    ore_input/         ORE configuration and market files
  services/pricing_api.py, requirements.txt
  desk_app/app.py, client.py, static/, requirements.txt
  workflows/nightly_risk.py, requirements.txt
  tests/
  docs/design.md
```

Each job has its own `requirements.txt`. Only `services` and `workflows` list `open-source-risk-engine`.

### Products

The ticket supports five products on `NYMEX:NG`, `NYMEX:CL` and `ICE:B`:

| Product | ORE trade type | Ticket fields |
| --- | --- | --- |
| European option on a future | `CommodityOption` | call or put, long or short, strike, expiry, quantity |
| Monthly option strip | `CommodityOptionStrip` | call or put, long or short, strike, first and last delivery month, quantity |
| Average price option | `CommodityAveragePriceOption` | call or put, long or short, strike, averaging period, quantity |
| Fixed-for-floating swap | `CommoditySwap` | pay or receive fixed, fixed price, first and last delivery month, quantity |
| Swaption | `CommoditySwaption` | long or short, pay or receive fixed, exercise date, fixed price, swap period, quantity |

The ORE trade files in `Examples/Products/Example_Trades` are the model for each XML shape.

### Pricing

One function prices a list of tickets against the sample market with optional bumps. A bump is a change to market inputs before the run. The pricer supports two bumps for each commodity: a relative shift of the forward curve in percent, and an absolute shift of the volatility in points. The function applies bumps to the market quotes and then runs ORE.

### Greeks

The project computes every Greek with the same method: it shifts market quotes in project code and runs ORE again. The pricer and the workflow call the same function, so both show the same numbers for the same trade. The project does not use the ORE sensitivity analytic.

| Greek | Definition | Unit |
| --- | --- | --- |
| Delta | Price change for a 1 USD rise of the full forward curve, from a small shift up and a small shift down | MMBtu or barrels, and futures lots |
| Gamma | Change of delta for a 1 USD rise of the forward curve, from the same two runs | units per USD |
| Vega | Price change for a 1-point rise of the volatility surface | USD |
| Delta by contract month | Delta with a shift of the forward quote of one contract month only | MMBtu or barrels |

One lot is 10,000 MMBtu for `NYMEX:NG` and 1,000 barrels for `NYMEX:CL` and `ICE:B`.

The total Greeks of one ticket need four ORE runs. Delta by contract month needs two more runs for each month that the trade covers. The pricer therefore returns it from a separate endpoint, and the page asks for it only on a click.

### Pricing API endpoints

- `GET /health` returns `OK`.
- `GET /market` returns the market date, the forward curve and the at-the-money volatility curve of each commodity.
- `POST /price` takes one ticket and optional bumps. It returns the price, the total delta, gamma and vega, and the ORE trade XML.
- `POST /price/delta-by-month` takes one ticket and optional bumps. It returns the delta for each contract month.
- `POST /price/ladder` takes one ticket and a list of forward shifts. It returns one price for each shift. The page draws this as the price profile.

FastAPI serves `/openapi.json`, so the Datatailr service page documents the API.

### Book and risk run

The book is one JSON file in blob storage at `ore-desk/book.json`. On first use, the project writes a sample book of about 12 trades that covers all five products and all three commodities. The app adds a ticket to the book and removes a trade.

The nightly workflow has these tasks:

1. `load_book` reads the book.
2. `value_book` computes the price of each trade.
3. `sensitivities` runs once for each commodity, in parallel. It computes the delta by contract month and the total vega of the book.
4. `stress_scenario` runs once for each scenario, in parallel. The table below lists the first scenarios.
5. `publish` writes one risk run to `ore-desk/risk/<run time>.json` and updates `ore-desk/risk/latest.json`.

| Scenario | Forward shift | Volatility shift |
| --- | --- | --- |
| Gas up | gas +20% | none |
| Gas down | gas -20% | none |
| Oil down | WTI and Brent -25% | none |
| Volatility up | none | all +10 points |
| Winter spike | gas +50% | gas +20 points |

Tasks 2, 3 and 4 do not depend on each other, so Datatailr runs them in parallel. The workflow tasks import ORE directly. They do not call the Pricing API, so a batch run cannot slow the interactive pricer.

### App pages

| Page | Content |
| --- | --- |
| Pricer | Ticket form, price, Greeks, a "Delta by month" button, sliders for the forward and volatility bumps, price profile chart, "Add to book" button |
| Market | Forward curves and volatility curves of the three commodities |
| Book | The trades, with the price from the newest risk run, and a remove button |
| Risk | Newest risk run: price by trade, delta by contract month, vega by commodity, stress table. A "Run now" button starts the workflow. |

A banner on every page states "Market date 2025-02-10, ORE sample data".

### Resources

These are starting values, not limits. Datatailr provisions a node that fits each job. If a measurement shows the need, the builder raises a value.

- Pricing API: 4 GB, 2 CPUs.
- App: 512 MB, 0.25 CPU.
- Workflow tasks: 4 GB, 2 CPUs.

### Tests

- Ticket checks and trade XML: unit tests with no ORE import.
- Pricing: tests that run ORE and compare the price and the delta of a European option with the Black formula. If ORE is not installed, these tests skip.
- Service and app: FastAPI test client, with the pricing function replaced by a stub in the app tests.
- A deploy contract test makes sure that each requirements file exists and each entrypoint imports.

## Calls made by the designer

The owner did not decide these items. The designer chose them.

- Folder and job name: `ore_desk` and "ORE Desk".
- FastAPI for the service and the app. The owner ruled out Streamlit and asked for a framework from the Datatailr app guide.
- The app records the signed-in user on each trade that the user adds.
- The starting resources of each job.
- The workflow imports ORE directly and does not call the service.
- Stress scenarios and Greeks are quote bumps in project code, not the ORE stress and sensitivity analytics. This keeps one bump mechanism for the pricer and the workflow. It also gives a delta for each real contract month. The ORE analytic gives tenor buckets from the market date.
- The Greek definitions and units in the Greeks table.
- Delta by contract month is on demand in the pricer.
- The schedule is weekdays at 22:00 UTC.
- The Excel add-in is out of the first version.

## Changes after the build review

A reviewer read the finished branch on 2026-12-02. These points changed the design. Where this section and an earlier section differ, this section is correct.

- A strip, a swap and a swaption have a first and a last contract month, not a delivery month. Each month settles on the futures contract of that month.
- A European option is an option on one futures contract: the first that expires on or after the option expiry date.
- The nightly workflow values the book first. The sensitivity tasks and the stress tasks then run in parallel on the trades that have a price.
- A trade that ORE cannot price does not stop the run. The run lists it with the reason.
- The app prices a ticket before it adds the trade to the book.
- The market quote files have the extension `.txt`, because Datatailr does not package a file that git ignores.
- The owner gave the app an ACL for the group `dtusers` in `deploy.py`. The non-goal "access restrictions" no longer applies to the app.
- The implementation plan is not in the repository. It held instructions for the build only.

## Left to the builder

- The first build step is a smoke test: install the wheel, price all five products on all three commodities, and measure the time of one ORE run. The ORE examples have no Brent trade, and the swap example uses a different commodity.
- If one pricing run takes more than about 3 seconds, make it faster. One way is to cut the market files down to USD and the three commodities. A second way is to keep a loaded market in the service process. A third way is to do the bumped runs in parallel processes and give the service more CPUs.
- How to pass bumped quotes to ORE. If the Python API accepts quotes in memory, use that. If not, write a temporary market file.
- How the "Run now" button starts the workflow. The `merit_desk` app has a working pattern.
- The chart library and the page styling.
- The exact trades of the sample book.
