"""Refresh the client embedded in the portable notebook after changing arctic_client.py."""

from pathlib import Path

import nbformat

ROOT = Path(__file__).resolve().parents[1]


def main():
    path = ROOT / "ArcticDB.ipynb"
    notebook = nbformat.read(path, as_version=4)
    cell = next(c for c in notebook.cells if c.id == "standalone-client")
    cell.source = (ROOT / "arctic_service/arctic_client.py").read_text().rstrip()
    nbformat.write(notebook, path)


if __name__ == "__main__":
    main()
