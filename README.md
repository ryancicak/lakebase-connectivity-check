# Lakebase connectivity check

A self-contained Databricks notebook that creates or selects a Lakebase project and verifies read/write connectivity from a separate serverless Job.

## Run without installing packages

If your workspace blocks public package repositories, download and import [lakebase_connectivity_check_no_installs.py](lakebase_connectivity_check_no_installs.py) instead. It uses the runtime’s bundled Databricks SDK and the Python standard library, with no package installation or PyPI access required.

1. Select an existing Lakebase Autoscaling project. The run identity needs project access, a PostgreSQL role on the branch, and permission to create temporary tables in `databricks_postgres`.
2. To diagnose a serverless **Job**, add the imported notebook as a serverless notebook task and pass `project_id` as a task parameter. For an interactive test, attach Serverless compute, run once to create the widgets, set `project_id`, and select **Run all**. `branch_id` and `endpoint_id` default to `production` and `primary`.
3. Check `status` and `failed_stage` in the notebook output. A Databricks task can show **Succeeded** while the diagnostic reports `FAIL`.

The check reports DNS, TCP 5432, TLS, OAuth login, and a temporary-table write/readback. It leaves no test table or row behind and does not verify persistence across sessions. Share the diagnostic JSON only with your support contacts; it includes the run identity and network details.

## Run the notebook

1. Download [Lakebase_Connectivity_Check.ipynb](Lakebase_Connectivity_Check.ipynb) using GitHub's **Download raw file** button.
2. In your Databricks workspace, select **Workspace → Import → File** and import the notebook.
3. Attach Python compute, preferably serverless. Leave `project_id` blank to create or reuse a dedicated per-user probe project, or enter an existing project ID.
4. Select **Run all**, then open the generated Job run link to inspect its result.

Only the `.ipynb` file is required. It embeds its worker and provisioning code. [Lakebase_Connectivity_Check.py](Lakebase_Connectivity_Check.py) is the equivalent Databricks source-format notebook.

The separate Job runs as your Databricks user and obtains its own short-lived OAuth database credential. A PASS requires TLS, matching database identity, a committed INSERT, a separately committed UPDATE, and a SELECT through a new authenticated connection that verifies the updated row. The launcher itself makes no PostgreSQL connections.

## Prerequisites

- A workspace with Lakebase Autoscaling and serverless notebook Jobs available.
- Permission to create and run Jobs and write notebooks in your workspace home.
- Permission to create a Lakebase project, or access to an existing project's `production/primary` endpoint and `databricks_postgres` database.
- An OAuth PostgreSQL role for your user, with permission to create the dedicated probe schema/table. A new project's owner normally has this access; existing projects may need an administrator to grant it.
- Package installation access for `databricks-sdk>=0.81.0` and `psycopg[binary]>=3.0`.
- A network path from the Job to the Lakebase host on TCP 5432.

The notebook preserves the runtime's protobuf version. It diagnoses connectivity; it does not configure DNS, private connectivity, egress policy, or grants.

## Resources and behavior

| Resource | Behavior |
| --- | --- |
| Dedicated project | A blank ID creates or safely reuses `lakebase-probe-<user>-<identity-hash>` with ownership checks, PostgreSQL 17, 1/1 CU, and a one-hour suspension timeout. |
| Existing project | An explicit ID selects an existing project without creating it or changing its settings. |
| Worker notebook | Installed under `/Users/<user>/lakebase-connectivity-check/`; content-addressed and verified before execution. |
| Job | One new unscheduled Job per invocation, running as the launcher user. Serverless is the default. |
| Synthetic data | One per-user schema/table and one unique row per run. INSERT and UPDATE commit independently. |

Resources remain available for inspection and use normal workspace billing. Reruns add Jobs and rows. Remove test rows/schema, Jobs, and worker notebooks when finished; delete the dedicated project only when it is no longer needed. The notebook does not delete projects or use existing application tables.

To test classic compute separately, set `CLASSIC_CLUSTER_ID` to an existing classic cluster ID and rerun. That result applies to that cluster's network path.

## Validation

The connectivity flow passed live serverless testing on AWS and GCP, including project creation, safe reuse, explicit existing-project selection, and execution of the distributed `.ipynb`. The offline suite covers provisioning boundaries, ownership, timeouts, SQL failure handling, persisted readback, and notebook integrity.

See [VALIDATION.md](VALIDATION.md) for validation scope. A sandbox PASS applies to the tested user, project, and compute path. Other workspace networks, classic compute, production service principals, contention, and throughput require their own checks.

## Development

Use Python 3.11 or newer:

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
```

Edit `provisioning.py`, `probe.py`, or `launcher.py`, then rebuild and test:

```sh
python build_notebook.py
python -m pytest -q tests
git diff --exit-code HEAD -- Lakebase_Connectivity_Check.ipynb Lakebase_Connectivity_Check.py Read_Write_Probe.py
```

The final command checks that generated artifacts have been committed. CI also regenerates the notebooks and checks for drift. Tests use synthetic fixtures and do not require a workspace or credentials.

## Source and license

Project creation and lifecycle handling are adapted from `labs/_setup.py::prepare_retail_search_lab` in [Lakebase Workshop](https://github.com/ryancicak/lakebase-workshop/tree/2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b/labs/retail-search-context), pinned to commit `2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b`. Both `spec` and `initial_endpoint_spec`, exact-resource polling, and `ACTIVE`/`IDLE` readiness handling are preserved. This notebook omits the workshop's Search enablement and fixtures and adds the separate Job and read/write probe.

Distributed under the [DB License](LICENSE.md). See [NOTICE.md](NOTICE.md) for attribution, modification dates, and support information.
