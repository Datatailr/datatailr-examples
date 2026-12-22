# Valuation Desk on Datatailr

Valuation Desk is an Excel add-in that values a public company from its filings. An add-in is a program that adds new functions to Excel. The functions give a cash-flow valuation, a comparison with similar companies and a table of what-if values. A banker can publish each set of assumptions as a numbered model version. A colleague can list the versions and load any of them.

![The Summary sheet of the demo workbook](./screenshot.png)

This template is an example for learning. It is not investment advice.

The example company is Caterpillar. Its ticker, which is its short stock symbol, is `CAT`.

The add-in runs as one Datatailr job. A job is a program that Datatailr runs for you. The desk keeps its files in blob storage. Blob storage is the file store of Datatailr.

## What the desk does

The filings come from the SEC, the US Securities and Exchange Commission. The SEC publishes them in a public database called EDGAR. The desk reads the numbers through a small client. The client keeps a cache, which is a saved copy of earlier downloads. Share prices come from a dated example file, because filings hold no prices.

The first view is a DCF, which means discounted cash flow. A DCF values a company from the cash that it will earn in the future. By default, the desk forecasts five years of cash flow. It discounts that cash with a rate called WACC, the weighted average cost of capital. The desk adds a terminal value, which is the worth of all the years after the forecast. By default, it uses a steady growth rate for that. It can also use an exit multiple, which is a fixed factor on the EBITDA of the last forecast year. EBITDA is the profit before interest, tax, depreciation and amortization.

A fiscal year is the 12 months that a company uses for its accounts. The desk counts the cash of each forecast year at the end of that year. The value is as of the end of the last fiscal year.

The sum of these parts is the enterprise value, which is the value of the whole business, with its debt. The desk subtracts net debt, which is debt minus cash. It then divides by the number of shares. The result is the value per share.

A sensitivity grid is a table of what-if values. It shows the value per share for several WACC rates and several growth rates.

The second view is comps, which means comparable companies. The desk takes similar listed companies, which are the peers. For each peer it computes multiples. A multiple is a value divided by a number from the accounts, such as enterprise value divided by EBITDA. The desk applies the peer multiples to your company. It shows the low, median and high value per share.

## The two kinds of version

The job version belongs to the code. Datatailr gives the add-in a new job version at each deploy. A job version holds the valuation code.

The model version belongs to the assumptions. A banker publishes a named set of assumptions, such as "CAT base". Each publish gets the next number, so the name has versions 1, 2, 3 and so on.

Model versions live in blob storage. A new job version does not change them. A version stores its value per share at the publish. So `MODELVALUE` always shows that stored number, also after a change of the valuation code.

The desk compares each publish with the versions of the name. Two publishes match when they have the same ticker, the same assumptions and the same SEC inputs (revenue, net debt and shares). If any version of the name matches, the desk returns that version and writes nothing. This matters because Excel recalculates a formula many times.

Each model version records its value per share, the author, the time, the version of the valuation code and a short note. The `ENGINEVERSION` function shows the version of the code.

## The Excel functions

Each formula starts with `VALUATION.`. This prefix comes from the name of the `Addin` object in the code, not from the job name. Excel removes the underscores of the Python names. The Python function `dcf_value` becomes `VALUATION.DCFVALUE`. Money is in USD millions. If a function fails, the cell shows one plain sentence that tells you what to fix.

| Formula | What it returns |
| --- | --- |
| `=VALUATION.FINANCIALS("CAT",6)` | A header row, then one row for each of the last six fiscal years |
| `=VALUATION.PRICE("CAT")` | The snapshot close price |
| `=VALUATION.PRICEDATE()` | The date of the price snapshot |
| `=VALUATION.FACTSDATE("CAT")` | The time of the download of the SEC data in UTC, the world standard time, such as `2026-12-21T09:30:00Z` |
| `=VALUATION.BASEASSUMPTIONS("CAT")` | Starting assumptions from the history of the company, as key and value rows |
| `=VALUATION.DCFTABLE("CAT",B4:C13)` | The projection for each forecast year and the value summary |
| `=VALUATION.DCFVALUE("CAT",B4:C13)` | The value per share |
| `=VALUATION.DCFSENSITIVITY("CAT",B4:C13,E4:E8,F3:J3)` | A grid of values per share for each WACC and each terminal growth rate. A cell stays empty when its WACC is not above its growth rate. With `exit_multiple` above 0, the growth rate does not change the value |
| `=VALUATION.COMPSTABLE("CAT",L4:L7)` | The multiples of each peer and the implied value per share |
| `=VALUATION.PUBLISHMODEL("CAT base","CAT",B4:C13,"First draft")` | The name and number of the version, such as `CAT base v1` |
| `=VALUATION.MODELVERSIONS("CAT base")` | One row for each version: number, author, time, engine and note. The name can also come from the publish cell, which holds the `PUBLISHMODEL` formula |
| `=VALUATION.MODELASSUMPTIONS("CAT base",1)` | The assumptions of version 1 as key and value rows |
| `=VALUATION.MODELVALUE("CAT base",1)` | The value per share that version 1 stored at its publish |
| `=VALUATION.ENGINEVERSION()` | The version of the valuation code |

For the two model functions that take a version, the number 0 means the newest version.

The assumptions are a range of two columns, with a key and a value in each row. The ten keys are `revenue_growth`, `ebit_margin`, `tax_rate`, `da_pct`, `capex_pct`, `nwc_pct`, `wacc`, `terminal_growth`, `years` and `exit_multiple`. Rates are fractions, so 0.10 means 10 percent. Each rate must be above -1 and below 1. The WACC must be above 0, and the tax rate must not be negative. The value of `years` must be a whole number from 1 to 50.

Engine 1.1.0, the version of the valuation code, adds the key `exit_multiple`. It is a number from 0 to 100, and it is optional.

- With 0, which is also the value of a missing key, the desk uses the growth method: the cash flow of the last forecast year grows at the rate `terminal_growth` without end.
- With a value above 0, the desk uses the exit-multiple method: the terminal value is `exit_multiple` times the EBITDA of the last forecast year.

## A short example in a sheet

Each formula below spills. This means that Excel writes the result into the cells below the formula and to its right. Keep those cells empty. The example uses these cells.

1. In cell U4, type `=VALUATION.BASEASSUMPTIONS("CAT")`. Excel fills U4:V13 with ten assumption rows. Copy U4:V13 and paste it as values into B4:C13, so that you can change the values. Keys are in column B and values are in column C.
2. In cell E1, type `=VALUATION.DCFVALUE("CAT",B4:C13)`. The cell shows the value per share. Change the WACC in C10 and watch the value move.
3. In cell B15, type `=VALUATION.DCFTABLE("CAT",B4:C13)`. It fills B15:G25 with the projection and the value summary.
4. For the sensitivity grid, put WACC rates in E4:E8 and growth rates in F3:J3. Then type `=VALUATION.DCFSENSITIVITY("CAT",B4:C13,E4:E8,F3:J3)` in F4. It fills F4:J8.
5. For comps, type the four peers in L4:L7. They are Cummins (`CMI`), Oshkosh (`OSK`), Terex (`TEX`) and AGCO (`AGCO`). Then type `=VALUATION.COMPSTABLE("CAT",L4:L7)` in M3. It fills M3:S11.
6. To publish, type `=VALUATION.PUBLISHMODEL("CAT base","CAT",B4:C13,"First draft")` in B28. The cell shows `CAT base v1`.
7. To list the versions, type `=VALUATION.MODELVERSIONS(B28)` in B31. The reference to the publish cell makes Excel refresh the list after each publish. The result has five columns, from B to F, and one row for each version under a header row. With one version, it fills B31:F32.
8. To load version 1, type `=VALUATION.MODELASSUMPTIONS("CAT base",1)` in H31. It fills H31:I40. Type `=VALUATION.MODELVALUE("CAT base",1)` in K31 to see its value per share.

## The workbook

The file `valuation_desk/workbook/Valuation Desk.xlsx` is a demo workbook for the add-in. It values Cummins (`CMI`) and holds the saved results of its last calculation.

To use it:

1. Load the add-in first, as "How to load the add-in in Excel" describes.
2. Open the file in the same Excel. Excel cannot calculate the `VALUATION` formulas without the add-in.

| Sheet | Content |
| --- | --- |
| Summary | The ticker, the price, the values per share of the DCF and the comps, and a chart |
| Assumptions | The starting assumptions, the values that the desk uses, and the peers |
| Financials | Six fiscal years and a chart of revenue and EBIT, which is profit before interest and tax |
| DCF | The value per share, the DCF table and a 5 by 5 sensitivity grid around the current assumptions |
| Comps | The comps table |
| Versions | The publish inputs and result, the list of versions, and the stored value and assumptions of one version |

These are the inputs:

- The ticker is in `Summary!B2`. Each sheet reads it from there. If you change the ticker, change the peers and the model name too.
- The share price is in `Summary!B3`. A price that you type replaces the price from the snapshot file. To go back, type `=VALUATION.PRICE(B2)` in B3.
- The peers are in `Assumptions!H5:H8`. The file holds `CAT`, `OSK`, `TEX` and `AGCO`.
- The assumptions are in column C of the Assumptions sheet. A number that you type replaces the starting value and shows in blue.
- To go back to the starting value in row 11, type `=F11` in C11. Use the same pattern for rows 5 to 13.
- The exit multiple is in `Assumptions!C14`. The value 0 keeps the growth method. Type a multiple, for example `11`, to use the exit-multiple method. To go back, type `=IF(E14="","",F14)` in C14.
- Row 14 reads its label and its key from the starting assumptions. With engine 1.0.0, which has no exit multiple, the row stays empty and the workbook still works.
- The version to open is in `Versions!H3`. The number 0 means the newest version.

To publish a model version, use the Versions sheet:

1. Type a model name in B3 and a note in B4.
2. Type `yes` in B5.
3. Read the result in B6.
4. Type `no` in B5. While B5 is `yes`, a change of the assumptions publishes a new version, unless a version with the same content exists.

Excel calculates an add-in function again only when one of its inputs changes. After a new job version starts, press Ctrl+Alt+F9 to calculate the whole workbook again. The engine version in `Summary!B10` then shows the new engine.

The script `valuation_desk/workbook/build_workbook.js` made the file with Office.js, the JavaScript library for Excel. It runs in a new blank workbook that has the add-in loaded, so it needs Excel and cannot run from Python.

## How to deploy

You need the `datatailr` Python package and a login to your Datatailr cluster. Install the requirements first:

```bash
pip install -r valuation_desk/requirements-dev.txt
```

The launcher is the Datatailr page that lists your apps and add-ins. A budget is the allowance that pays for a job. The deploy uses the budget `Research` and the launcher section `Banking`. If the budget does not exist, ask an administrator to create it.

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

The launcher starts one copy of the add-in for each user. A running copy keeps its job version after a new deploy. To move your copy to the new job version, stop it with `dt job stop valuation-desk-tools-<your user name> -e dev`. Then start "Valuation Desk Tools" again from the launcher.

## How to load the add-in in Excel

Each user runs their own copy of the add-in. So the author of a model version is the Excel user who published it.

1. In Datatailr, open the launcher and its Excel add-ins tab. Click "Valuation Desk Tools". A page opens and starts your own copy of the add-in. It shows "EXCEL ADDIN READY" when the copy runs.
2. The page gives an add-in file for Excel on the web. The file needs an add-in token, which is a key that lets Excel call your copy. If the page says that the browser has no add-in token, click "Issue a token and download". A new token revokes your previous one, so add-in files that you downloaded before stop working. If the browser has a token, click the "here" link for Excel Online.
3. In Excel on the web, open Home, Add-ins, Advanced, then "Upload My Add-in". Select the file and click Upload.
4. Type a formula. The functions also work while the task pane is closed. The task pane is the side panel of the add-in.

## The blob layout

The desk writes these files in blob storage. The folder after `valuation-desk` is the environment.

| Path | Content |
| --- | --- |
| `valuation-desk/<environment>/sec/tickers.json` | The cached SEC list of tickers and company numbers |
| `valuation-desk/<environment>/sec/facts/<TICKER>.json` | The cached company facts of one ticker |
| `valuation-desk/<environment>/models/<slug>/v0001.json` | One published model version, with its assumptions, inputs and value per share |

The slug is the model name in a safe form for a file path. A cached copy of the company facts stays valid for 24 hours. If the add-in cannot reach the SEC, it uses the older copy. The add-in also keeps each copy in memory for 10 minutes. `FACTSDATE` shows when the desk downloaded the SEC data of a company.

## How to roll back a job version

If a new deploy of the add-in has a problem, go back to the earlier job version. First list the versions:

```bash
dt job versions valuation-desk-tools -e dev
```

Then follow the rollback steps in the Datatailr documentation. A rollback changes only the code of the add-in. The model versions in blob storage do not change. Engine 1.1.0 stores `exit_multiple` in each new record, so after a rollback engine 1.0.0 cannot read those records and shows the sentence about the newer engine.

## The data source and its limits

The data is SEC EDGAR `companyfacts`, which is public. The desk reads a list of XBRL tags for each number. XBRL is the tagged format of the filings. The lists cover common US filers, not all of them.

- Capital expenditure is the money that a company spends on equipment and buildings. A bank reports none in its SEC tags. So every DCF function gives a sentence and no value for a bank.
- Insurers do not fit a DCF either. The desk can still give a value for one, so check the result.
- The SEC asks automated clients to name a contact. Without `VALUATION_DESK_SEC_CONTACT`, the SEC company list refuses the requests of the add-in. The add-in then knows only the eleven built-in companies.
- The starting tax rate of `BASEASSUMPTIONS` comes from the newest year with a profit before tax and a reported tax. It stays between 0 and 35 percent. With no such year, it is 21 percent.
- Operating income is the profit before interest and tax. If a company has no operating income in its SEC tags, `BASEASSUMPTIONS` gives a sentence. The banker can then type the assumptions.
- If the target company has no debt tag, the desk uses zero debt. For a company with debt, that value per share is too high.
- The filings of Deere and PACCAR mix a machinery business with a large lending business. They report no operating income in the standard SEC tags. Their large lending debt is not in the debt tags. So a DCF with typed assumptions uses zero debt and gives a value that is too high. For this reason, the demo peers are Cummins, Oshkosh, Terex and AGCO.
- The net debt of Caterpillar includes the debt of its lending business.
- If a peer has no debt tag, the comps table leaves its enterprise value cells empty.
- Prices come from a dated example file. If a peer has no price in the file, add the price to the file or remove the peer.
- The value is as of the end of the last fiscal year. The desk counts the cash of each forecast year at the end of that year. The snapshot price has its own later date.
- A company with two share classes can get too few shares. The desk reads one share count from the cover page of a filing.
- Each model name must have one publish cell in each workbook. When its assumptions change, the cell publishes a new version, unless a version with the same content exists.
- Two people who publish the same model name at the same second can collide. Blob storage has no way to create a file only if it is absent.

## The project layout

```text
valuation_desk/
├── deploy.py            # the deploy script: excel, all
├── metadata.json
├── screenshot.png
├── admin/precache.py    # fills the blob cache for the demo tickers
├── common/              # the SEC client, fundamentals, DCF, comps, prices, model registry
│   └── sample_data/     # the built-in ticker list and the dated price file
├── excel/               # the add-in: thin wrappers around common/desk.py
├── workbook/            # the demo workbook and the script that builds it
├── cowork/PROMPTS.md    # two prompts that build and change the model with Claude Cowork
└── tests/
```

## How to run the tests

From the repository root, run:

```bash
python -m pytest valuation_desk/tests -q
```

The tests work offline. They use small saved copies of SEC data and a memory store, and they deploy nothing.
