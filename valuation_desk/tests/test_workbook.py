"""Checks of the committed demo workbook. They need no Excel, no network and no add-in.

An .xlsx file is a zip of XML files. The tests read it with the standard library.
"""

import ast
import posixpath
import re
import zipfile
from dataclasses import fields
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from valuation_desk.common.dcf import Assumptions
from valuation_desk.excel import valuation_tools

FOLDER = Path(__file__).resolve().parents[1] / "workbook"
WORKBOOK = FOLDER / "Valuation Desk.xlsx"
BUILDER = FOLDER / "build_workbook.js"

SHEETS = ["Summary", "Assumptions", "Financials", "DCF", "Comps", "Versions"]
# The namespaces of the file format. The workbook must hold no other host.
SCHEMA_HOSTS = {"schemas.openxmlformats.org", "schemas.microsoft.com", "purl.org", "www.w3.org"}

MAIN = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
RELATION = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"


def _members() -> dict[str, str]:
    """Return the text of every file in the zip."""
    with zipfile.ZipFile(WORKBOOK) as archive:
        return {name: archive.read(name).decode(errors="replace") for name in archive.namelist()}


def _xml(name: str) -> ElementTree.Element:
    with zipfile.ZipFile(WORKBOOK) as archive:
        return ElementTree.fromstring(archive.read(name))


def _sheet_paths() -> dict[str, str]:
    """Return the path in the zip of each sheet, in the order of the tabs."""
    targets = {r.get("Id"): r.get("Target") for r in _xml("xl/_rels/workbook.xml.rels")}
    paths = {}
    for sheet in _xml("xl/workbook.xml").iter(f"{MAIN}sheet"):
        target = targets[sheet.get(f"{RELATION}id")]
        paths[sheet.get("name")] = posixpath.normpath(posixpath.join("/xl", target)).lstrip("/")
    return paths


def _cells(sheet: str) -> dict[str, tuple[str, str]]:
    """Return the formula and the saved value of each cell of one sheet."""
    shared = ["".join(t.text or "" for t in item.iter(f"{MAIN}t"))
              for item in _xml("xl/sharedStrings.xml")]
    cells = {}
    for cell in _xml(_sheet_paths()[sheet]).iter(f"{MAIN}c"):
        value = cell.findtext(f"{MAIN}v", "")
        if cell.get("t") == "s":
            value = shared[int(value)]
        cells[cell.get("r")] = (cell.findtext(f"{MAIN}f", ""), value)
    return cells


def _used_functions() -> set[str]:
    """Return the add-in functions that the formulas of the sheets call."""
    members = _members()
    return {name for path in _sheet_paths().values()
            for name in re.findall(r"_xldudf_VALUATION_VALUATION_(\w+)", members[path])}


def _exposed_functions() -> set[str]:
    """Return the functions that have the expose decorator in the add-in module."""
    tree = ast.parse(Path(valuation_tools.__file__).read_text())
    return {node.name for node in tree.body if isinstance(node, ast.FunctionDef)
            and any(isinstance(d, ast.Call) and getattr(d.func, "attr", "") == "expose"
                    for d in node.decorator_list)}


def _plain(names: set[str]) -> set[str]:
    """Excel writes dcf_value as DCFVALUE, so compare without case and underscores."""
    return {name.replace("_", "").lower() for name in names}


def test_the_workbook_has_the_six_sheets_in_order():
    assert list(_sheet_paths()) == SHEETS


def test_the_demo_inputs_are_in_place():
    assert _cells("Summary")["B2"] == ("", "CMI")
    versions = _cells("Versions")
    assert versions["B3"] == ("", "CMI base")
    assert versions["B5"] == ("", "no")
    assumptions = _cells("Assumptions")
    assert [assumptions[f"H{row}"] for row in range(5, 9)] == [
        ("", peer) for peer in ["CAT", "OSK", "TEX", "AGCO"]]


def test_the_assumption_keys_are_the_fields_of_the_dcf():
    cells = _cells("Assumptions")
    keys = [cells[f"B{row}"][1] for row in range(5, 15)]
    assert keys == [field.name for field in fields(Assumptions)]


def test_the_exit_multiple_row_reads_the_starting_assumptions():
    # Row 14 must stay empty with engine 1.0.0, which returns nine starting rows.
    cells = _cells("Assumptions")
    assert cells["A14"][0].startswith('IF(E14="","",')
    assert cells["B14"][0] == 'IF(E14="","",E14)'
    assert cells["C14"][0] == 'IF(E14="","",F14)'


def test_the_formulas_send_the_assumption_rows_5_to_14():
    dcf = _cells("DCF")
    formulas = [dcf["C2"][0], dcf["B4"][0], dcf["C20"][0], _cells("Versions")["B6"][0]]
    assert all("Assumptions!$B$5:$C$14" in formula for formula in formulas)


def test_the_workbook_uses_every_exposed_function_and_no_other():
    assert _plain(_used_functions()) == _plain(_exposed_functions())


def test_the_publish_formula_has_the_switch_on_b5():
    formula = _cells("Versions")["B6"][0]
    assert formula.startswith('IF(LOWER(TRIM(B5))="yes",')
    assert "PUBLISHMODEL" in formula


def test_the_file_holds_no_secret_and_no_address():
    for name, text in _members().items():
        for word in ["cookie", "token", "sharepoint", "@"]:
            assert word not in text.lower(), (name, word)
        hosts = {urlsplit(url).hostname for url in re.findall(r"https?://[^\"'<> ]+", text)}
        assert hosts <= SCHEMA_HOSTS, (name, hosts - SCHEMA_HOSTS)


def test_the_file_names_no_author():
    core = _xml("docProps/core.xml")
    for tag in ["{http://purl.org/dc/elements/1.1/}creator",
                "{http://schemas.openxmlformats.org/package/2006/metadata/core-properties}"
                "lastModifiedBy"]:
        element = core.find(tag)
        assert element is None or not element.text, tag


def test_the_builder_script_and_the_file_call_the_same_functions():
    script = set(re.findall(r"VALUATION\.([A-Z]+)\(", BUILDER.read_text()))
    assert script == _used_functions()
