"""Check notebook packaging and the dependency constraint found in the live run."""

import ast
import base64
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build_notebook


ROOT = Path(__file__).resolve().parents[1]


def test_dependencies_preserve_serverless_runtime_protobuf():
    # Spark's generated protobuf code is tied to its preinstalled runtime. The
    # original workshop's <6 pin crashes current serverless Python startup.
    assert "protobuf" not in build_notebook.DEPENDENCIES
    notebook = json.loads((ROOT / "Lakebase_Connectivity_Check.ipynb").read_text())
    pip_cells = ["".join(c["source"]) for c in notebook["cells"]
                 if c["cell_type"] == "code" and "".join(c["source"]).startswith("%pip")]
    assert pip_cells == [build_notebook.DEPENDENCIES]
    worker = (ROOT / "Read_Write_Probe.py").read_text()
    assert "# MAGIC " + build_notebook.DEPENDENCIES in worker
    assert "protobuf" not in worker


def test_embedded_worker_matches_reviewed_source_and_launcher_returns_evidence():
    notebook = json.loads((ROOT / "Lakebase_Connectivity_Check.ipynb").read_text())
    code = ["".join(c["source"]) for c in notebook["cells"] if c["cell_type"] == "code"]
    payload = next(c for c in code if "WORKER_SOURCE = base64.b64decode(" in c)
    scope = {}
    exec(payload, scope)
    assert scope["WORKER_SOURCE"] == (ROOT / "Read_Write_Probe.py").read_text()
    assert "dbutils.notebook.exit(json.dumps(result" in code[-1]
    for source in code:
        if not source.startswith("%"):
            ast.parse(source)
