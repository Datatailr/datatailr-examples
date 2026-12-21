# Valuation Desk on Datatailr

Valuation Desk is an Excel add-in that values a public company from its filings. An add-in is a program that adds new functions to Excel. The functions give a cash-flow valuation, a comparison with similar companies and a table of what-if values. A banker can publish each set of assumptions as a numbered model version. A colleague can list the versions and load any of them.

This template is an example for learning. It is not investment advice.

The example company is Caterpillar. Its ticker, which is its short stock symbol, is `CAT`.

The add-in runs as one Datatailr job. A job is a program that Datatailr runs for you. The desk keeps its files in blob storage. Blob storage is the file store of Datatailr.

## What the desk does

The filings come from the SEC, the US Securities and Exchange Commission. The SEC publishes them in a public database called EDGAR. The desk reads the numbers through a small client. The client keeps a cache, which is a saved copy of earlier downloads. Share prices come from a dated example file, because filings hold no prices.

The first view is a DCF, which means discounted cash flow. A DCF values a company from the cash that it will earn in the future. By default, the desk forecasts five years of cash flow. It discounts that cash to today with a rate called WACC, the weighted average cost of capital. The desk adds a terminal value, which is the worth of all the years after the forecast. It uses a steady growth rate for that.

The sum of these parts is the enterprise value, which is the value of the whole business, with its debt. The desk subtracts net debt, which is debt minus cash. It then divides by the number of shares. The result is the value per share.

A sensitivity grid is a table of what-if values. It shows the value per share for several WACC rates and several growth rates.

The second view is comps, which means comparable companies. The desk takes similar listed companies, which are the peers. For each peer it computes multiples. A multiple is a value divided by a number from the accounts, such as enterprise value divided by EBITDA. EBITDA is the profit before interest, tax, depreciation and amortization. The desk applies the peer multiples to your company. It shows the low, median and high value per share.

## The two kinds of version

The job version belongs to the code. Datatailr gives the add-in a new job version at each deploy. A job version holds the valuation code.

The model version belongs to the assumptions. A banker publishes a named set of assumptions, such as "CAT base". Each publish gets the next number, so the name has versions 1, 2, 3 and so on.

Model versions live in blob storage. A new job version does not change them. Version 1 of "CAT base" gives the same value per share today as on the day that the banker published it.

If the same assumptions are published twice in a row, the desk keeps one version. This matters because Excel recalculates a formula many times.

Each model version records the author, the time, the version of the valuation code and a short note. The `ENGINEVERSION` function shows the version of the code.

## The Excel functions

The add-in is named Valuation, so each formula starts with `VALUATION.`. Excel removes the underscores of the Python names. The Python function `dcf_value` becomes `VALUATION.DCFVALUE`. Money is in USD millions.

| Formula | What it returns |
| --- | --- |
| `=VALUATION.FINANCIALS("CAT",6)` | A header row, then one row for each of the last six fiscal years. A fiscal year is the 12 months that a company uses for its accounts |
| `=VALUATION.PRICE("CAT")` | The snapshot close price |
| `=VALUATION.PRICEDATE()` | The date of the price snapshot |
| `=VALUATION.BASEASSUMPTIONS("CAT")` | Starting assumptions from the history of the company, as key and value rows |
| `=VALUATION.DCFTABLE("CAT",B4:C12)` | The five-year projection and the value summary |
| `=VALUATION.DCFVALUE("CAT",B4:C12)` | The value per share |
| `=VALUATION.DCFSENSITIVITY("CAT",B4:C12,E4:E8,F3:J3)` | A grid of values per share for each WACC and each terminal growth rate |
| `=VALUATION.COMPSTABLE("CAT",L4:L7)` | The multiples of each peer and the implied value per share |
| `=VALUATION.PUBLISHMODEL("CAT base","CAT",B4:C12,"First draft")` | The name and number of the new version, such as `CAT base v1` |
| `=VALUATION.MODELVERSIONS("CAT base")` | One row for each version: number, author, time, engine and note |
| `=VALUATION.MODELASSUMPTIONS("CAT base",1)` | The assumptions of version 1 as key and value rows |
| `=VALUATION.MODELVALUE("CAT base",1)` | The value per share of version 1 |
| `=VALUATION.ENGINEVERSION()` | The version of the valuation code |

For the two model functions that take a version, the number 0 means the newest version.

The assumptions are a range of two columns, with a key and a value in each row. The nine keys are `revenue_growth`, `ebit_margin`, `tax_rate`, `da_pct`, `capex_pct`, `nwc_pct`, `wacc`, `terminal_growth` and `years`. Rates are fractions, so 0.10 means 10 percent.

## A short example in a sheet

Each formula below spills, which means that Excel fills the cells around it with the result. Keep those cells empty. The example uses these cells.

1. In cell U4, type `=VALUATION.BASEASSUMPTIONS("CAT")`. Excel fills U4:V12 with nine assumption rows. Copy U4:V12 and paste it as values into B4:C12, so that you can change the values. Keys are in column B and values are in column C.
2. In cell E1, type `=VALUATION.DCFVALUE("CAT",B4:C12)`. The cell shows the value per share. Change the WACC in C10 and watch the value move.
3. In cell B15, type `=VALUATION.DCFTABLE("CAT",B4:C12)`. It fills B15:G25 with the projection and the value summary.
4. For the sensitivity grid, put WACC rates in E4:E8 and growth rates in F3:J3. Then type `=VALUATION.DCFSENSITIVITY("CAT",B4:C12,E4:E8,F3:J3)` in F4. It fills F4:J8.
5. For comps, type the four peers in L4:L7. They are Cummins (`CMI`), Oshkosh (`OSK`), Textron (`TEX`) and AGCO (`AGCO`). Then type `=VALUATION.COMPSTABLE("CAT",L4:L7)` in M3. It fills M3:S11.
6. To publish, type `=VALUATION.PUBLISHMODEL("CAT base","CAT",B4:C12,"First draft")` in B28. The cell shows `CAT base v1`.
7. To list the versions, type `=VALUATION.MODELVERSIONS("CAT base")` in B31. It fills five columns, B31:F32 for one version, and grows down with each publish.
8. To load version 1, type `=VALUATION.MODELASSUMPTIONS("CAT base",1)` in H31. It fills H31:I39. Type `=VALUATION.MODELVALUE("CAT base",1)` in K31 to see its value per share.

## How to deploy

You need the `datatailr` Python package and a login to your Datatailr cluster. Install the requirements first:

```bash
pip install -r valuation_desk/requirements-dev.txt
```

The deploy uses the budget `Research` and the launcher section `Banking`. A budget is the allowance that pays for a job. The launcher is the Datatailr page that lists your apps and add-ins. If the budget does not exist, ask an administrator to create it.

The SEC asks every automated program to name a contact. If you want to name one, set the variable `VALUATION_DESK_SEC_CONTACT` before you deploy. The variable is optional. The add-in sends its value in each SEC request.

```bash
export VALUATION_DESK_SEC_CONTACT="you@example.com"
```

Then run these commands from the repository root:

```bash
python valuation_desk/deploy.py excel
python -m valuation_desk.admin.precache
```

The first command deploys the job `Valuation Desk Tools`. The second command downloads the SEC data of Caterpillar and its four peers into blob storage. It prints one line for each ticker, either cached or skipped with a reason. You can add tickers after the command. An environment is a separate copy of the platform, such as `dev` or `pre`. To fill another environment, pass `--environment pre`. The default is `dev`.

## How to load the add-in in Excel

1. Open the add-in from the Datatailr launcher, in the section Banking. The launcher gives you a manifest file. A manifest is a small file that tells Excel where the add-in lives.
2. In Excel, open the Add-ins menu and choose Upload My Add-in. Select the manifest file.
3. Keep the task pane of the add-in open while you work.

## The blob layout

The desk writes these files in blob storage. The folder after `valuation-desk` is the environment.

| Path | Content |
| --- | --- |
| `valuation-desk/<environment>/sec/tickers.json` | The cached SEC list of tickers and company numbers |
| `valuation-desk/<environment>/sec/facts/<TICKER>.json` | The cached company facts of one ticker |
| `valuation-desk/<environment>/models/<slug>/v0001.json` | One published model version, with its assumptions and inputs |

The slug is the model name in a safe form for a file path. A cached copy of the company facts stays valid for 24 hours. If the SEC cannot be reached, the desk uses the older copy.

## How to roll back a job version

If a new deploy of the add-in has a problem, go back to the earlier job version. First list the versions:

```bash
dt job versions valuation-desk-tools -e dev
```

Then follow the rollback steps in the Datatailr documentation. A rollback changes only the code of the add-in. The model versions in blob storage do not change.

## The data source and its limits

The data is SEC EDGAR `companyfacts`, which is public. The desk reads a list of XBRL tags for each number. XBRL is the tagged format of the filings. The lists cover common US filers, not all of them.

- If a company has no operating income or no capital expenditure in its SEC tags, the desk gives a sentence and no DCF. Capital expenditure is the money that a company spends on equipment and buildings.
- The filings of Deere and PACCAR mix a machinery business with a large lending business. They report no operating income in the standard SEC tags. Their debt is not in the standard long-term debt tags. So the desk gives a sentence for a DCF of them. For this reason, the demo peers are Cummins, Oshkosh, Textron and AGCO.
- If the target company has no debt tag, the desk uses zero debt.
- If a peer has no debt tag, the comps table leaves its enterprise value cells empty.
- Prices come from a dated example file. The banker can type a price in a cell instead.
- Banks and insurers do not fit a DCF, so the desk does not support them.
- The SEC asks automated clients to name a contact. Without `VALUATION_DESK_SEC_CONTACT`, the SEC ticker list can refuse requests for a while. The add-in then uses a built-in list of eleven companies.
- Two people who publish the same model name at the same second can collide. Blob storage has no way to create a file only if it is absent.

## The project layout

```text
valuation_desk/
├── deploy.py            # the deploy script: excel, all
├── metadata.json
├── admin/precache.py    # fills the blob cache for the demo tickers
├── common/              # the SEC client, fundamentals, DCF, comps, prices, model registry
│   └── sample_data/     # the built-in ticker list and the dated price file
├── excel/               # the add-in: thin wrappers around common/desk.py
└── tests/
```

## How to run the tests

From the repository root, run:

```bash
python -m pytest valuation_desk/tests -q
```

The tests work offline. They use small saved copies of SEC data and a memory store, and they deploy nothing.
