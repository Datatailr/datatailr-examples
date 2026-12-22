# Prompts for Claude Cowork

Claude Cowork is the desktop app in which Claude works on the files of a folder for you. These two prompts let a banker publish the valuation model and then change it, without writing code. Each prompt lists its expected result, so that you can check what Claude did.

These terms are used below:

- A DCF (discounted cash flow) values a company as the cash it will make in the future, converted to a price today.
- Comps (comparable companies) value a company from the prices of similar companies. Those companies are its peers.
- The SEC is the United States regulator that publishes the filings of public companies.
- A ticker is the short stock symbol of a company. The ticker of Cummins is `CMI`.
- A job version is one deployed version of the code of the add-in. Each deploy makes a new one.

## Before you start

- Open the folder of this repository in Claude Cowork.
- Make sure that the environment where Claude runs commands has the `datatailr` Python package and a login to your Datatailr cluster. The section "How to deploy" in `valuation_desk/README.md` describes both.
- Make sure that the budget `Research` exists on the cluster.

## Prompt 1: build and publish the model

```text
Build a DCF and comps model for Cummins from its SEC filings. Publish it to Datatailr.
```

If Claude asks how, add this:

```text
Use the Valuation Desk template in valuation_desk/. Run its tests. Then deploy the Excel add-in
to the dev environment with "python valuation_desk/deploy.py excel", and fill the cache for CMI
and its peers CAT, OSK, TEX and AGCO with "python -m valuation_desk.admin.precache".
```

Expected result:

1. All tests pass.
2. The job `valuation-desk-tools` has a new job version in the dev environment.
3. The add-in "Valuation Desk Tools" is in the launcher, which is the Datatailr page that lists your apps and add-ins.

To see the model in Excel:

1. Load the add-in, as "How to load the add-in in Excel" in `valuation_desk/README.md` describes.
2. Open the workbook `valuation_desk/workbook/Valuation Desk.xlsx` in the same Excel.
3. Press Ctrl+Alt+F9. Excel then calculates each formula again with your add-in. Without this step, the workbook shows the results that the file saved.
4. The Summary sheet shows a value per share for `CMI`. `Summary!B10` shows the engine version, which is the text of `__version__` in `valuation_desk/__init__.py`.

## Prompt 2: change the model and publish it again

This prompt made engine 1.1.0 of the template:

```text
Add an exit-multiple terminal value to the DCF and publish it.
```

The terminal value is the value of all cash after the last forecast year. The exit-multiple method sets it to a multiple, which is a fixed factor, of the EBITDA of the last forecast year. EBITDA is profit before interest, tax, depreciation and amortization.

These details went with the prompt:

```text
Add the assumption key exit_multiple, with the default 0. The value 0 keeps the growth method.
A value above 0 sets the terminal value to exit_multiple times the EBITDA of the last forecast
year. Older model records must still load. Add tests. Set the engine version to 1.1.0. Then
deploy the add-in as a new job version.
```

The template already holds the result, so do not run this prompt again on this folder. Use it as a pattern for your own change. A good change prompt names four things: the new assumption key and its default, the rule that older model records still load, the tests, and the new engine version.

The result of this prompt in the template:

1. `Assumptions` in `valuation_desk/common/dcf.py` has the field `exit_multiple` with the default 0.
2. Tests in `valuation_desk/tests/test_dcf.py` and `valuation_desk/tests/test_models.py` cover the field.
3. `valuation_desk/__init__.py` holds `__version__ = "1.1.0"`.
4. The deploy made one more job version of `valuation-desk-tools`.

To see a change of this kind in Excel:

1. Stop your running copy of the add-in, and start "Valuation Desk Tools" again from the launcher. A running copy keeps its old job version until you do this. The section "How to deploy" in `valuation_desk/README.md` gives the command.
2. In the workbook, press Ctrl+Alt+F9. `Summary!B10` shows the new engine version, and row 14 of the Assumptions sheet shows the exit multiple.
3. Type `11` in `Assumptions!C14`. The value per share on the Summary sheet changes.
4. On the Versions sheet, type `yes` in B5 to publish the assumptions as a new model version. Then type `no`.

## The two kinds of version

The prompts make job versions, which are versions of the code. The Versions sheet makes model versions, which are versions of the assumptions. The section "The two kinds of version" in `valuation_desk/README.md` explains both.
