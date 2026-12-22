// Builds the Valuation Desk workbook in Excel with Office.js.
//
// Run `buildWorkbook()` in a new blank workbook that has the Valuation Desk Tools
// add-in loaded. Script Lab is one place to run it. The script renames the first
// sheet to Summary and adds five sheets. The sheets call the VALUATION functions of
// the add-in, and Excel stores those calls as formulas that spill.

const INK = "#1F3864";
const INPUT_FONT = "#0000FF";
const INPUT_FILL = "#FFF9E5";
const NOTE_FONT = "#595959";
const ASSUMPTIONS = "Assumptions!$B$5:$C$14";
const TICKER = "Summary!$B$2";

// One row for each assumption: the label for the banker, then the key of the add-in.
const ASSUMPTION_ROWS = [
  ["Revenue growth per year", "revenue_growth"],
  ["EBIT margin", "ebit_margin"],
  ["Tax rate", "tax_rate"],
  ["Depreciation and amortization, share of revenue", "da_pct"],
  ["Capital spending, share of revenue", "capex_pct"],
  ["Net working capital, share of the revenue change", "nwc_pct"],
  ["WACC (discount rate)", "wacc"],
  ["Terminal growth", "terminal_growth"],
  ["Projection years", "years"],
];
// Row 14 holds the exit multiple, which engine 1.1.0 adds. Its label, key and value come from the
// starting assumptions, so the row stays empty with engine 1.0.0 and the workbook works with both.
const EXIT_MULTIPLE_LABEL = "Exit multiple of EBITDA (0 uses terminal growth)";

async function buildWorkbook(ticker = "CMI", peers = ["CAT", "OSK", "TEX", "AGCO"], modelName = "") {
  const name = modelName || `${ticker} base`;
  await Excel.run(async (context) => {
    const sheets = context.workbook.worksheets;
    const summary = sheets.getFirst();
    summary.name = "Summary";
    const assumptions = sheets.add("Assumptions");
    const financials = sheets.add("Financials");
    const dcf = sheets.add("DCF");
    const comps = sheets.add("Comps");
    const versions = sheets.add("Versions");
    const all = [summary, assumptions, financials, dcf, comps, versions];
    for (const sheet of all) {
      sheet.showGridlines = false;
      sheet.getRange("A:Z").format.font.name = "Calibri";
      sheet.getRange("A:Z").format.font.size = 11;
    }

    const put = (sheet, address, values) => { sheet.getRange(address).values = values; };
    const formula = (sheet, address, text) => { sheet.getRange(address).formulas = [[text]]; };
    const format = (sheet, address, code) => {
      const range = sheet.getRange(address);
      range.load(["rowCount", "columnCount"]);
      return range.context.sync().then(() => {
        range.numberFormat = Array.from({ length: range.rowCount }, () => Array(range.columnCount).fill(code));
      });
    };
    const note = (sheet, address) => {
      const range = sheet.getRange(address);
      range.format.font.name = "Calibri";
      range.format.font.color = NOTE_FONT;
      range.format.font.italic = true;
    };
    const title = (sheet, text, line2) => {
      const cell = sheet.getRange("A1");
      cell.values = [[text]];
      cell.format.font.size = 16;
      cell.format.font.bold = true;
      cell.format.font.color = INK;
      if (line2) {
        sheet.getRange("A2").values = [[line2]];
        note(sheet, "A2");
      }
    };
    const header = (sheet, address) => {
      const range = sheet.getRange(address);
      range.format.font.bold = true;
      range.format.font.color = "#FFFFFF";
      range.format.fill.color = INK;
    };
    const label = (sheet, address) => { sheet.getRange(address).format.font.bold = true; };
    const input = (sheet, address) => {
      const range = sheet.getRange(address);
      range.format.font.color = INPUT_FONT;
      range.format.fill.color = INPUT_FILL;
    };
    const width = (sheet, columns, points) => { sheet.getRange(columns).format.columnWidth = points; };

    // Summary
    title(summary, "Valuation Desk");
    put(summary, "A2:A10", [
      ["Ticker"], ["Share price (USD)"], ["Price date"], ["DCF value per share (USD)"],
      ["DCF value against the price"], ["Comps median value per share (USD)"],
      ["Comps median against the price"], ["SEC facts read (UTC)"], ["Engine version"],
    ]);
    put(summary, "B2", [[ticker]]);
    input(summary, "B2");
    formula(summary, "B3", `=VALUATION.PRICE(B2)`);
    formula(summary, "B4", `=VALUATION.PRICEDATE()`);
    formula(summary, "B5", `=DCF!C2`);
    formula(summary, "B6", `=IFERROR(B5/B3-1,"")`);
    formula(summary, "B7", `=IFERROR(INDEX(Comps!C:C,MATCH("Implied value per share, median",Comps!B:B,0)),"")`);
    formula(summary, "B8", `=IFERROR(B7/B3-1,"")`);
    formula(summary, "B9", `=VALUATION.FACTSDATE(B2)`);
    formula(summary, "B10", `=VALUATION.ENGINEVERSION()`);
    put(summary, "C2", [["Type another ticker to value another company. Then change the peers and the model name too."]]);
    put(summary, "C3", [["The starting price comes from a dated price file. Type a price in B3 to replace it."]]);
    note(summary, "C2:C3");
    put(summary, "A12:D12", [["Value per share (USD)", "Low", "Middle", "High"]]);
    header(summary, "A12:D12");
    summary.getRange("B12:D12").format.horizontalAlignment = "Right";
    put(summary, "A13:A15", [["DCF, sensitivity grid"], ["Comps, peer multiples"], ["Share price"]]);
    summary.getRange("B13:D15").formulas = [
      ["=MIN(DCF!C20:G24)", "=B5", "=MAX(DCF!C20:G24)"],
      [
        `=IFERROR(INDEX(Comps!C:C,MATCH("Implied value per share, low",Comps!B:B,0)),"")`,
        "=B7",
        `=IFERROR(INDEX(Comps!C:C,MATCH("Implied value per share, high",Comps!B:B,0)),"")`,
      ],
      ["=B3", "=B3", "=B3"],
    ];
    // The chart reads this helper table: an invisible bar up to the low value, then the range.
    put(summary, "A18:C18", [["Chart data", "Start", "Range"]]);
    put(summary, "A19:A21", [["DCF range"], ["Comps range"], ["Share price"]]);
    summary.getRange("B19:C21").formulas = [
      ["=B13", "=D13-B13"],
      ["=B14", "=IFERROR(D14-B14,0)"],
      ["=IFERROR(B15*0.995,0)", "=IFERROR(B15*0.01,0)"],
    ];
    summary.getRange("A18:C21").format.font.color = "#A6A6A6";
    label(summary, "A2:A10");
    summary.getRange("B2:B10").format.horizontalAlignment = "Right";
    width(summary, "A:A", 230);
    width(summary, "B:B", 150);
    width(summary, "C:D", 95);

    // Assumptions
    title(assumptions, "Assumptions",
      "Growth, margin, tax, depreciation and capital spending start from the SEC filings. The other values start from common defaults.");
    put(assumptions, "A3", [["Type a number in column C to replace a value. A typed number shows in blue."]]);
    note(assumptions, "A3");
    put(assumptions, "A4:C4", [["Assumption", "Key", "Value"]]);
    put(assumptions, "E4:F4", [["Starting assumptions", ""]]);
    put(assumptions, "H4", [["Peers"]]);
    header(assumptions, "A4:C4");
    header(assumptions, "E4:F4");
    header(assumptions, "H4");
    put(assumptions, "A5:B13", ASSUMPTION_ROWS);
    formula(assumptions, "E5", `=VALUATION.BASEASSUMPTIONS(${TICKER})`);
    assumptions.getRange("C5:C13").formulas = ASSUMPTION_ROWS.map((_, i) => [`=F${5 + i}`]);
    assumptions.getRange("A14:C14").formulas = [[`=IF(E14="","","${EXIT_MULTIPLE_LABEL}")`, '=IF(E14="","",E14)', '=IF(E14="","",F14)']];
    assumptions.getRange("C5:C14").format.fill.color = INPUT_FILL;
    const typed = assumptions.getRange("C5:C14").conditionalFormats.add(Excel.ConditionalFormatType.custom);
    typed.custom.rule.formula = "=NOT(ISFORMULA(C5))";
    typed.custom.format.font.color = INPUT_FONT;
    put(assumptions, `H5:H${4 + peers.length}`, peers.map((peer) => [peer]));
    input(assumptions, `H5:H${4 + peers.length}`);
    width(assumptions, "A:A", 290);
    width(assumptions, "B:B", 110);
    width(assumptions, "C:C", 80);
    width(assumptions, "D:D", 20);
    width(assumptions, "E:E", 110);
    width(assumptions, "F:F", 120);
    width(assumptions, "G:G", 20);

    // Financials
    title(financials, "Financials", "Fiscal years from the SEC company facts, in USD millions.");
    formula(financials, "A4", `=VALUATION.FINANCIALS(${TICKER},6)`);
    header(financials, "A4:G4");
    financials.getRange("A4:G4").format.horizontalAlignment = "Right";
    width(financials, "A:G", 85);

    // DCF
    title(dcf, "Discounted cash flow");
    put(dcf, "D2", [["Table amounts are in USD millions, and shares are in millions. The value per share is in USD, as of the last fiscal year end."]]);
    note(dcf, "D2");
    put(dcf, "B2", [["Value per share (USD)"]]);
    label(dcf, "B2");
    formula(dcf, "C2", `=VALUATION.DCFVALUE(${TICKER},${ASSUMPTIONS})`);
    dcf.getRange("C2").format.font.bold = true;
    formula(dcf, "B4", `=VALUATION.DCFTABLE(${TICKER},${ASSUMPTIONS})`);
    header(dcf, "B4:G4");
    label(dcf, "B5:B14");
    put(dcf, "B17", [["Sensitivity: value per share (USD)"]]);
    label(dcf, "B17");
    put(dcf, "B18", [["WACC goes down the rows. Terminal growth goes across the columns. With an exit multiple above 0, terminal growth does not change the value."]]);
    note(dcf, "B18");
    put(dcf, "B19", [["WACC / growth"]]);
    dcf.getRange("C19:G19").formulas = [["=E19-0.01", "=E19-0.005", "=Assumptions!$C$12", "=E19+0.005", "=E19+0.01"]];
    dcf.getRange("B20:B24").formulas = [["=B22-0.01"], ["=B22-0.005"], ["=Assumptions!$C$11"], ["=B22+0.005"], ["=B22+0.01"]];
    formula(dcf, "C20", `=VALUATION.DCFSENSITIVITY(${TICKER},${ASSUMPTIONS},B20:B24,C19:G19)`);
    header(dcf, "B19:G19");
    label(dcf, "B20:B24");
    const scale = dcf.getRange("C20:G24").conditionalFormats.add(Excel.ConditionalFormatType.colorScale);
    scale.colorScale.criteria = {
      minimum: { type: Excel.ConditionalFormatColorCriterionType.lowestValue, color: "#F8696B" },
      midpoint: { type: Excel.ConditionalFormatColorCriterionType.percentile, formula: "50", color: "#FFFFFF" },
      maximum: { type: Excel.ConditionalFormatColorCriterionType.highestValue, color: "#63BE7B" },
    };
    width(dcf, "A:A", 20);
    width(dcf, "B:B", 240);
    width(dcf, "C:L", 80);

    // Comps
    title(comps, "Comparable companies",
      "The peers are in Assumptions!H5:H8. Market cap and enterprise value are in USD millions.");
    formula(comps, "B4", `=VALUATION.COMPSTABLE(${TICKER},Assumptions!$H$5:$H$${4 + peers.length})`);
    header(comps, "B4:H4");
    comps.getRange("C4:H4").format.horizontalAlignment = "Right";
    width(comps, "A:A", 20);
    width(comps, "B:B", 210);
    width(comps, "C:H", 105);

    // Versions
    title(versions, "Model versions",
      "A published version keeps its assumptions and its value. The desk does not change a published version.");
    put(versions, "A3:A6", [["Model name"], ["Note"], ["Publish (yes or no)"], ["Publish result"]]);
    label(versions, "A3:A6");
    put(versions, "B3:B5", [[name], ["Base case"], ["no"]]);
    input(versions, "B3:B5");
    formula(versions, "B6",
      `=IF(LOWER(TRIM(B5))="yes",VALUATION.PUBLISHMODEL(B3,${TICKER},${ASSUMPTIONS},B4),"Publishing is off. Type yes in B5 to publish.")`);
    put(versions, "A7", [["While B5 is yes, a change of the assumptions publishes a new version, unless a version with the same content exists. Type no before you change them again."]]);
    note(versions, "A7");
    put(versions, "A9", [["Published versions"]]);
    label(versions, "A9");
    // The reference to B6 makes Excel read the list again after each publish.
    formula(versions, "A10", `=VALUATION.MODELVERSIONS(IF(LEN(B6)>0,B3,B3))`);
    header(versions, "A10:E10");
    put(versions, "G3:G4", [["Version to open (0 is the newest)"], ["Stored value per share (USD)"]]);
    label(versions, "G3:G4");
    put(versions, "H3", [[0]]);
    input(versions, "H3");
    formula(versions, "H4", `=VALUATION.MODELVALUE(IF(LEN(B6)>0,B3,B3),H3)`);
    put(versions, "G6", [["Stored assumptions"]]);
    label(versions, "G6");
    formula(versions, "G7", `=VALUATION.MODELASSUMPTIONS(IF(LEN(B6)>0,B3,B3),H3)`);
    width(versions, "A:A", 150);
    width(versions, "B:B", 130);
    width(versions, "C:C", 150);
    width(versions, "D:D", 70);
    width(versions, "E:E", 170);
    width(versions, "F:F", 20);
    width(versions, "G:G", 220);
    width(versions, "H:H", 130);
    versions.getRange("B3:B6").format.horizontalAlignment = "Left";
    await context.sync();

    // Number formats
    await format(summary, "B3", "0.00");
    await format(summary, "B5", "0.00");
    await format(summary, "B7", "0.00");
    await format(summary, "B6", "0.0%");
    await format(summary, "B8", "0.0%");
    await format(summary, "B13:D15", "0.00");
    await format(summary, "B19:C21", "0.00");
    await format(assumptions, "C5:C12", "0.0%");
    await format(assumptions, "F5:F12", "0.0%");
    await format(assumptions, "C13", "0");
    await format(assumptions, "F13", "0");
    await format(assumptions, "C14", '0.0"x"');
    await format(assumptions, "F14", '0.0"x"');
    await format(financials, "A5:A10", "0");
    await format(financials, "B5:E10", "#,##0");
    await format(financials, "F5:F10", "0.0%");
    await format(financials, "G5:G10", "#,##0");
    await format(dcf, "C2", "0.00");
    await format(dcf, "C4:L4", "0");
    await format(dcf, "C5:L12", "#,##0");
    await format(dcf, "C13", "#,##0.0");
    await format(dcf, "C14", "0.00");
    await format(dcf, "B20:B24", "0.0%");
    await format(dcf, "C19:G19", "0.0%");
    await format(dcf, "C20:G24", "0.00");
    await format(comps, "C5:C14", "0.00");
    await format(comps, "D5:E14", "#,##0");
    await format(comps, "F5:H14", '0.0"x"');
    await format(versions, "H4", "0.00");
    await format(versions, "H7:H14", "0.0%");
    await format(versions, "H15", "0");
    await format(versions, "H16", '0.0"x"');
    await context.sync();

    // Charts
    const field = summary.charts.add(Excel.ChartType.barStacked, summary.getRange("A18:C21"), Excel.ChartSeriesBy.columns);
    field.title.text = "Value per share (USD)";
    field.legend.visible = false;
    field.setPosition("F2", "M16");
    field.axes.categoryAxis.reversePlotOrder = true;
    field.axes.valueAxis.numberFormat = "0";
    field.series.getItemAt(0).format.fill.clear();
    field.series.getItemAt(1).format.fill.setSolidColor(INK);
    const history = financials.charts.add(Excel.ChartType.columnClustered, financials.getRange("B4:C10"), Excel.ChartSeriesBy.columns);
    history.title.text = "Revenue and EBIT (USD millions)";
    history.setPosition("I4", "P20");
    history.series.getItemAt(0).setXAxisValues(financials.getRange("A5:A10"));
    history.series.getItemAt(0).format.fill.setSolidColor(INK);
    history.series.getItemAt(1).format.fill.setSolidColor("#8FAADC");
    summary.activate();
    await context.sync();
  });
  return "built";
}
