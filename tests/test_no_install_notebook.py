import json
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest


NOTEBOOK = Path(__file__).resolve().parents[1] / "lakebase_connectivity_check_no_installs.py"


class NotebookExit(Exception):
    pass


def test_can_import_without_a_package_install():
    source = NOTEBOOK.read_text()
    assert source.startswith("# Databricks notebook source\n")
    assert "%pip" not in source
    assert "apiToken" not in source
    compile(source, str(NOTEBOOK), "exec")


def test_empty_project_exits_before_contacting_lakebase():
    defaults = {}

    def exit_notebook(result):
        raise NotebookExit(json.loads(result))

    dbutils = SimpleNamespace(
        widgets=SimpleNamespace(text=defaults.__setitem__, get=defaults.__getitem__),
        notebook=SimpleNamespace(exit=exit_notebook),
    )

    with pytest.raises(NotebookExit) as result:
        runpy.run_path(str(NOTEBOOK), init_globals={"dbutils": dbutils})

    assert result.value.args[0] == {"status": "NOT RUN", "reason": "project_id is empty"}
    assert defaults == {"project_id": "", "branch_id": "production", "endpoint_id": "primary"}
