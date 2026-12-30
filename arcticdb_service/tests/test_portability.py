"""The notebook must carry the same client that can be copied into a workflow."""

from pathlib import Path

import nbformat


def test_embedded_client_matches_standalone_module():
    root = Path(__file__).resolve().parents[1]
    notebook = nbformat.read(root / "ArcticDB.ipynb", as_version=4)
    nbformat.validate(notebook)
    client = next(cell for cell in notebook.cells if cell.id == "standalone-client")
    source = (root / "arctic_service/arctic_client.py").read_text()
    assert client.source == source.rstrip(), "Run python tools/sync_notebook.py"
    for cell in notebook.cells:
        if cell.cell_type == "code":
            assert "from arctic_service" not in cell.source
            assert "import arctic_service" not in cell.source
            assert not cell.outputs
            compile(cell.source, cell.id, "exec")
