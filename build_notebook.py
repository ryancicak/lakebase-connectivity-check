"""Build the standalone notebook from the reviewable Python sources."""

import base64
import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parent
DEPENDENCIES = '%pip install "databricks-sdk>=0.81.0" "psycopg[binary]>=3.0" --quiet'
SOURCE_COMMIT = "2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b"


def source_notebook(cells):
    chunks = []
    for kind, text in cells:
        if kind == "markdown":
            chunks.append("\n".join("# MAGIC " + line if line else "# MAGIC" for line in ("%md\n" + text).splitlines()))
        elif text.startswith("%"):
            chunks.append("\n".join("# MAGIC " + line for line in text.splitlines()))
        else:
            chunks.append(text.rstrip())
    return "# Databricks notebook source\n\n" + "\n\n# COMMAND ----------\n\n".join(chunks) + "\n"


def build():
    probe = (ROOT / "probe.py").read_text()
    worker_cells = [
        ("markdown", "# Lakebase read/write probe\n\nGenerated worker for the Lakebase Connectivity Check. Run the launcher notebook to supply its parameters."),
        ("code", DEPENDENCIES),
        ("code", "dbutils.library.restartPython()"),
        ("code", probe),
        ("code", '''import json
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("probe_request", "")
request = json.loads(dbutils.widgets.get("probe_request"))
probe_result = run_probe(WorkspaceClient(), request)
print(json.dumps(probe_result, indent=2))
if probe_result["status"] != "PASS":
    raise RuntimeError(PROBE_RESULT_MARKER + json.dumps(probe_result, separators=(",", ":"))) from None
dbutils.notebook.exit(json.dumps(probe_result, separators=(",", ":")))'''),
    ]
    worker_source = source_notebook(worker_cells)
    (ROOT / "Read_Write_Probe.py").write_text(worker_source)
    encoded_worker = base64.b64encode(worker_source.encode()).decode()

    intro = f'''# Lakebase Connectivity Check

**Can a Databricks serverless Job write to Lakebase and read the committed result?**

1. Import this notebook into your Databricks workspace and attach Python compute.
2. Leave `project_id` blank to create a dedicated project, or enter an existing project's ID.
3. Select **Run all**. Open the Job run link to see execution and results.

The notebook creates one unscheduled serverless Job, runs it as your Databricks user,
and reports **PASS** only after an INSERT, an UPDATE, and a SELECT from a new connection.
The launcher uses workspace APIs; every PostgreSQL connection occurs inside the Job.

You need permission to create/run Jobs and write a worker notebook in your workspace home.
Creating a new project also requires Lakebase project-creation permission. For an existing
project, your identity needs project access, a mapped OAuth PostgreSQL role, and SQL privileges
to create the dedicated probe schema/table. The compute must be able to install the packages below.

The check leaves its project, worker notebook, Job/run, and one synthetic row for inspection.
A new project uses PostgreSQL 17, 1/1 CU and a one-hour idle suspend timeout.
Reruns reuse that project and create a new unscheduled Job and probe row. Compute, storage,
and Job execution use your workspace's normal billing.

**Modification notice — 2026-12-01:** adapted from Ryan Cicak's
[working retail lab](https://github.com/ryancicak/lakebase-workshop/tree/{SOURCE_COMMIT}/labs/retail-search-context)
and its shared project setup. The project-creation payload is preserved; the probe adds a
separate Jobs runtime check. Distributed under the included DB License.
'''
    configure = '''from databricks.sdk import WorkspaceClient

dbutils.widgets.text("project_id", "", "Existing Lakebase project ID (blank = create/reuse probe project)")
PROJECT_ID = dbutils.widgets.get("project_id").strip()

# Optional second check: set an EXISTING classic cluster ID and rerun.
# Leave this empty for the serverless check. A classic run tests a separate network path.
CLASSIC_CLUSTER_ID = ""

w = WorkspaceClient()
IDENTITY = w.current_user.me().user_name
if not IDENTITY:
    raise RuntimeError("Could not determine the current Databricks user.")
print(f"Run as: {IDENTITY}")
print("Job compute:", "classic" if CLASSIC_CLUSTER_ID else "serverless")'''
    prepare = '''prepared = prepare_project(w, IDENTITY, PROJECT_ID)
print("Project:", prepared["project_id"], "(created)" if prepared["created"] else "(reused)")
print("Endpoint:", prepared["endpoint_name"])
print("Host:", prepared["host"])
print("Provisioning: PASS — endpoint is ready; PostgreSQL connectivity will be tested by the Job.")'''
    execute = '''import html
import json

result = launch_validation(w, IDENTITY, prepared, WORKER_SOURCE, CLASSIC_CLUSTER_ID)
print(json.dumps(result, indent=2))
print("\\n" + result["status"] + ": " + result.get("requested_compute", "serverless") + " Job → Lakebase")
displayHTML('<a href="' + html.escape(result["run_url"], quote=True) + '" target="_blank">Open Job run and task output</a>')
if result["status"] != "PASS":
    raise RuntimeError("LAKEBASE_VALIDATION_RESULT=" + json.dumps(result, separators=(",", ":"))) from None'''
    ending = '''## Interpret the result

- **PASS:** the Job authenticated as the expected user, negotiated TLS, committed an INSERT
  and UPDATE, and verified the updated row through a fresh PostgreSQL connection.
- **DNS or TCP failure:** review the reported hostname, port 5432 and the compute's network
  path/egress policy. This check does not change network policy.
- **OAuth or database identity failure:** review project access and the Job user's database role.
- **SQL failure:** review the failed statement stage and SQLSTATE in the result.
- **No probe result:** open the Job run; package installation or runtime startup may have failed
  before the Lakebase check started.

Serverless success establishes connectivity for this user, project, and compute path. It does
not establish classic-compute connectivity or throughput for the production audit workload.
This is a small connectivity check; contention and performance testing come next.

## Resources left for inspection

The result includes the exact Job/run URL, project, endpoint hostname, PostgreSQL schema/table,
and `probe_id`. Each rerun adds one test row; earlier rows remain available. No application
tables are used. Remove this notebook's test rows/schema, unscheduled Jobs and generated worker
notebooks when no longer needed. Delete the dedicated project only after confirming nobody
needs it; selecting an existing project never changes its endpoint settings.
'''
    cells = [
        ("markdown", intro), ("code", DEPENDENCIES),
        ("code", "dbutils.library.restartPython()"),
        ("markdown", "## 1. Choose the project\n\nLeave the project ID blank for a dedicated probe project. An entered ID selects an existing project and never creates or configures it."),
        ("code", configure),
        ("markdown", "## 2. Prepare the project\n\nThis uses the working project-creation flow. It makes no PostgreSQL connections from the launcher."),
        ("code", (ROOT / "provisioning.py").read_text()), ("code", prepare),
        ("markdown", "## 3. Run the check in a Job\n\nThe generated worker below is installed in your workspace home. The Job obtains its own short-lived OAuth credential; no database credential is passed between notebooks."),
        ("code", 'import base64\nWORKER_SOURCE = base64.b64decode(' + repr(encoded_worker) + ').decode("utf-8")\n'),
        ("code", (ROOT / "launcher.py").read_text()), ("code", execute),
        ("markdown", ending),
        ("markdown", "## License and source notice\n\n" + (ROOT / "LICENSE.md").read_text() + "\n\n" + (ROOT / "NOTICE.md").read_text()),
        ("code", "# Return the same evidence when this launcher is itself run as a Job.\ndbutils.notebook.exit(json.dumps(result, separators=(\",\", \":\")))"),
    ]
    notebook_cells = []
    for index, (kind, text) in enumerate(cells):
        cell = {"cell_type": kind, "metadata": {}, "source": text.splitlines(keepends=True),
                "id": hashlib.sha256(f"{index}:{text}".encode()).hexdigest()[:16]}
        if kind == "code":
            cell.update(execution_count=None, outputs=[])
        notebook_cells.append(cell)
    notebook = {"nbformat": 4, "nbformat_minor": 5, "cells": notebook_cells,
                "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"}, "language_info": {"name": "python"}}}
    (ROOT / "Lakebase_Connectivity_Check.ipynb").write_text(json.dumps(notebook, indent=1) + "\n")
    (ROOT / "Lakebase_Connectivity_Check.py").write_text(source_notebook(cells))
    print("Built standalone .ipynb and Databricks source notebooks.")


if __name__ == "__main__":
    build()
