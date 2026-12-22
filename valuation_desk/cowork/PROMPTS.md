# Prompts for Claude Cowork

Claude Cowork is the desktop app in which Claude works on the files of a folder for you. These two prompts let a banker build the valuation model and then change it, without writing code. Each prompt lists its expected result, so that you can check what Claude did.

## Before you start

- Open the folder of this repository in Claude Cowork.
- Make sure that the environment where Claude runs commands has the `datatailr` Python package and a login to your Datatailr cluster. The section "How to deploy" in `valuation_desk/README.md` describes both.
- Make sure that the budget `Research` exists on the cluster.
- To follow the second prompt from its start state, use a copy of the template without the exit multiple. That copy has `__version__ = "1.0.0"` and no `exit_multiple` field in `valuation_desk/common/dcf.py`.

## Prompt 1: build and publish the model

```text
Build a DCF and comps model for Cummins from its SEC filings. Publish it to Datatailr.
```

If Claude asks how, add this:

```text
Use the Valuation Desk template in valuation_desk/. Run its tests. Then deploy the Excel add-in
to the dev environment with valuation_desk/deploy.py, and fill the cache for CMI and its peers
CAT, OSK, TEX and AGCO with valuation_desk/admin/precache.py.
```

Expected result:

1. All tests pass.
2. The job `valuation-desk-tools` has a new job version in the dev environment.
3. The add-in "Valuation Desk Tools" is in the launcher. After you load it in Excel, the workbook `valuation_desk/workbook/Valuation Desk.xlsx` shows a value per share for `CMI` on the Summary sheet.
4. `Summary!B10` shows the engine version `1.0.0`.

## Prompt 2: change the model and publish it again

```text
Add an exit-multiple terminal value to the DCF and publish it.
```

The terminal value is the value of all cash after the last forecast year. The exit-multiple method sets it to a multiple, which is a fixed factor, of the EBITDA of the last forecast year. EBITDA is profit before interest, tax, depreciation and amortization.

If Claude asks for details, add this:

```text
Add the assumption key exit_multiple, with the default 0. The value 0 keeps the growth method.
A value above 0 sets the terminal value to exit_multiple times the EBITDA of the last forecast
year. Older model records must still load. Add tests. Set the engine version to 1.1.0. Then
deploy the add-in as a new job version.
```

Expected result:

1. `Assumptions` in `valuation_desk/common/dcf.py` has the field `exit_multiple` with the default 0.
2. New tests cover the field, and all tests pass.
3. `valuation_desk/__init__.py` holds `__version__ = "1.1.0"`.
4. The job `valuation-desk-tools` has one more job version.

To see the change in Excel:

1. Start "Valuation Desk Tools" again from the launcher, so that your copy of the add-in runs the new job version.
2. In the workbook, press Ctrl+Alt+F9. `Summary!B10` shows `1.1.0`, and row 14 of the Assumptions sheet shows the exit multiple.
3. Type `11` in `Assumptions!C14`. The value per share on the Summary sheet changes.
4. On the Versions sheet, type `yes` in B5 to publish the assumptions as a new model version. Then type `no`.

## The two kinds of version

The prompts make job versions, which are versions of the code. The Versions sheet makes model versions, which are versions of the assumptions. The section "The two kinds of version" in `valuation_desk/README.md` explains both.
