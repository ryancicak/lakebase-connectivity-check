# Databricks notebook source

# MAGIC %md
# MAGIC # Lakebase Connectivity Check
# MAGIC
# MAGIC **Can a Databricks serverless Job write to Lakebase and read the committed result?**
# MAGIC
# MAGIC 1. Import this notebook into your Databricks workspace and attach Python compute.
# MAGIC 2. Leave `project_id` blank to create a dedicated project, or enter an existing project's ID.
# MAGIC 3. Select **Run all**. Open the Job run link to see execution and results.
# MAGIC
# MAGIC The notebook creates one unscheduled serverless Job, runs it as your Databricks user,
# MAGIC and reports **PASS** only after an INSERT, an UPDATE, and a SELECT from a new connection.
# MAGIC The launcher uses workspace APIs; every PostgreSQL connection occurs inside the Job.
# MAGIC
# MAGIC You need permission to create/run Jobs and write a worker notebook in your workspace home.
# MAGIC Creating a new project also requires Lakebase project-creation permission. For an existing
# MAGIC project, your identity needs project access, a mapped OAuth PostgreSQL role, and SQL privileges
# MAGIC to create the dedicated probe schema/table. The compute must be able to install the packages below.
# MAGIC
# MAGIC The check leaves its project, worker notebook, Job/run, and one synthetic row for inspection.
# MAGIC A new project uses PostgreSQL 17, 1/1 CU and a one-hour idle suspend timeout.
# MAGIC Reruns reuse that project and create a new unscheduled Job and probe row. Compute, storage,
# MAGIC and Job execution use your workspace's normal billing.
# MAGIC
# MAGIC **Modification notice — 2026-12-01:** adapted from Ryan Cicak's
# MAGIC [working retail lab](https://github.com/ryancicak/lakebase-workshop/tree/2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b/labs/retail-search-context)
# MAGIC and its shared project setup. The project-creation payload is preserved; the probe adds a
# MAGIC separate Jobs runtime check. Distributed under the included DB License.

# COMMAND ----------

# MAGIC %pip install "databricks-sdk>=0.81.0" "psycopg[binary]>=3.0" --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Choose the project
# MAGIC
# MAGIC Leave the project ID blank for a dedicated probe project. An entered ID selects an existing project and never creates or configures it.

# COMMAND ----------

from databricks.sdk import WorkspaceClient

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
print("Job compute:", "classic" if CLASSIC_CLUSTER_ID else "serverless")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Prepare the project
# MAGIC
# MAGIC This uses the working project-creation flow. It makes no PostgreSQL connections from the launcher.

# COMMAND ----------

"""Create or reuse the Lakebase project used by the Lakebase connectivity probe.

Adapted from Ryan Cicak's ``labs/_setup.py::prepare_retail_search_lab`` in
``ryancicak/lakebase-workshop`` at commit
``2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b`` (repository DB License).
The raw ``spec`` + ``initial_endpoint_spec`` creation payload and exact-resource
polling follow that working implementation. Search enablement, SQL setup, and
credential generation are deliberately outside this provisioning helper.
"""

import hashlib
import re
import time

from databricks.sdk.errors import (
    AlreadyExists,
    NotFound,
    PermissionDenied,
    ResourceAlreadyExists,
    ResourceConflict,
)


class ProvisioningError(RuntimeError):
    """The selected project could not be safely prepared or resolved."""


def _value(obj, key, default=None):
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _project_value(project, key):
    status = project.get("status") or {}
    spec = project.get("spec") or {}
    return status.get(key) if status.get(key) is not None else spec.get(key)


def _seconds(value):
    """Normalize REST durations and SDK duration objects without guessing units."""
    if value is None:
        return None
    if hasattr(value, "total_seconds"):
        return float(value.total_seconds())
    if isinstance(value, dict) or hasattr(value, "seconds"):
        try:
            return float(_value(value, "seconds", 0)) + float(
                _value(value, "nanos", 0) or 0
            ) / 1_000_000_000
        except (TypeError, ValueError):
            return None
    try:
        return float(str(value).strip().lower().removesuffix("s"))
    except (TypeError, ValueError):
        return None


def derive_project_id(identity):
    """Return a bounded project ID unique to the complete caller identity."""
    canonical = str(identity).strip().casefold()
    if not canonical:
        raise ValueError("A nonempty Databricks identity is required.")
    slug = re.sub(r"-+", "-", re.sub(r"[^a-z0-9-]", "-", canonical.split("@")[0]))
    slug = slug[:23].strip("-") or "user"
    fingerprint = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
    return f"lakebase-probe-{slug}-{fingerprint}"


def _validate_settings(settings, label):
    try:
        min_cu = float(_value(settings, "autoscaling_limit_min_cu"))
        max_cu = float(_value(settings, "autoscaling_limit_max_cu"))
    except (TypeError, ValueError):
        min_cu = max_cu = None
    if (
        min_cu != 1.0
        or max_cu != 1.0
        or _seconds(_value(settings, "suspend_timeout_duration")) != 3600.0
        or _value(settings, "no_suspension") is True
    ):
        raise ProvisioningError(
            f"{label} must use 1/1 CU and a 3600-second suspend timeout. "
            "No existing settings were changed."
        )


def _validate_dedicated_project(project, identity, display_name, expected_tags):
    owner = _project_value(project, "owner")
    if not owner or str(owner).strip().casefold() != identity.strip().casefold():
        raise ProvisioningError(
            "The existing dedicated probe project is not owned by the current identity."
        )
    tags = set()
    for source in (project.get("status") or {}, project.get("spec") or {}):
        for tag in source.get("custom_tags") or []:
            if isinstance(tag, dict):
                tags.add((tag.get("key"), tag.get("value")))
    tags_match = all(
        {value for tag_key, value in tags if tag_key == key} == {expected}
        for key, expected in expected_tags
    )
    if _project_value(project, "display_name") != display_name or not tags_match:
        raise ProvisioningError(
            "The existing project does not match this dedicated probe's display name "
            "and ownership tags. It was left unchanged."
        )
    try:
        pg_version = int(_project_value(project, "pg_version"))
    except (TypeError, ValueError):
        pg_version = None
    if pg_version != 17:
        raise ProvisioningError("The dedicated probe project must use PostgreSQL 17.")
    _validate_settings(
        _project_value(project, "default_endpoint_settings") or {},
        "The dedicated probe project's default endpoint settings",
    )


def prepare_project(w, identity, project_id="", *, sleep=time.sleep, clock=time.monotonic):
    """Return the exact project's primary endpoint without opening a SQL connection.

    A blank ``project_id`` creates or safely reuses a dedicated per-user project.
    A supplied ID selects an existing project only: no creation or configuration
    changes are made in that mode. ``sleep`` and ``clock`` permit offline tests.
    """
    identity = str(identity).strip()
    existing_only = bool(str(project_id).strip())
    project_id = str(project_id).strip() if existing_only else derive_project_id(identity)
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,62}", project_id):
        raise ValueError("Project ID must be a lowercase Lakebase ID of at most 63 characters.")

    project_name = f"projects/{project_id}"
    branch_name = f"{project_name}/branches/production"
    endpoint_name = f"{branch_name}/endpoints/primary"
    display_name = f"Lakebase Connectivity: {project_id.removeprefix('lakebase-probe-')}"
    expected_tags = {
        ("purpose", "lakebase-connectivity-check"),
        ("lab", "connectivity-check"),
    }
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    workspace_id = getattr(getattr(w, "config", None), "workspace_id", None)
    if workspace_id:
        headers["X-Databricks-Workspace-Id"] = str(workspace_id)

    def raw_get_project():
        return w.api_client.do(
            "GET", f"/api/2.0/postgres/{project_name}", headers=headers
        )

    def poll(label, timeout_seconds, inspect):
        deadline = clock() + timeout_seconds
        # The attempt limit also guarantees a bound when tests replace the clock.
        for _ in range(timeout_seconds // 5 + 1):
            if clock() >= deadline:
                break
            result = inspect()
            if result is not None:
                return result
            sleep(min(5, max(0, deadline - clock())))
        raise ProvisioningError(
            f"{label} did not finish within {timeout_seconds} seconds. "
            "Any project already created was kept; wait, then rerun the notebook."
        )

    def operation_result(started):
        operation_name = _value(started, "name")
        operation_prefix = f"{project_name}/operations/"
        if not isinstance(operation_name, str) or not re.fullmatch(
            re.escape(operation_prefix) + r"[^/]+", operation_name
        ):
            raise ProvisioningError("Project creation returned an unexpected operation name.")

        def inspect():
            operation = w.postgres.get_operation(name=operation_name)
            if not _value(operation, "done"):
                return None
            error = _value(operation, "error")
            if error:
                code = _value(error, "error_code", "UNKNOWN")
                message = _value(error, "message", "Project creation failed")
                raise ProvisioningError(f"Project creation failed ({code}): {message}")
            response = _value(operation, "response")
            if response is None or _value(response, "name") != project_name:
                raise ProvisioningError(
                    "Project creation completed without the expected project response."
                )
            return response

        return poll("Project creation", 600, inspect)

    created = False
    try:
        project = raw_get_project()
    except PermissionDenied as exc:
        raise ProvisioningError(
            f"The current identity cannot inspect {project_name}; permission denial "
            "does not mean that the project is missing."
        ) from exc
    except NotFound as exc:
        if existing_only:
            raise ProvisioningError(
                f"Selected project {project_name} does not exist. No project was created."
            ) from exc
        endpoint_settings = {
            "autoscaling_limit_min_cu": 1,
            "autoscaling_limit_max_cu": 1,
            "suspend_timeout_duration": "3600s",
        }
        payload = {
            "spec": {
                "display_name": display_name,
                "pg_version": 17,
                "custom_tags": [
                    {"key": key, "value": value} for key, value in sorted(expected_tags)
                ],
                "default_endpoint_settings": dict(endpoint_settings),
            },
            "initial_endpoint_spec": {
                **endpoint_settings,
                "group": {"min": 1, "max": 1, "enable_readable_secondaries": False},
            },
        }
        try:
            started = w.api_client.do(
                "POST",
                "/api/2.0/postgres/projects",
                query={"project_id": project_id},
                headers=headers,
                body=payload,
            )
            operation_result(started)
            created = True
        except (AlreadyExists, ResourceAlreadyExists, ResourceConflict):
            # A concurrent run may have created this same exact project.
            pass
        except PermissionDenied as create_exc:
            raise ProvisioningError(
                "The current identity cannot create the dedicated Lakebase probe project."
            ) from create_exc

        def visible_project():
            try:
                return raw_get_project()
            except NotFound:
                return None

        project = poll("Project visibility", 120, visible_project)

    if not isinstance(project, dict) or project.get("name") != project_name:
        raise ProvisioningError("Project lookup returned an unexpected resource name.")
    if project.get("project_id") not in (None, project_id):
        raise ProvisioningError("Project lookup returned an unexpected project ID.")
    if not existing_only:
        _validate_dedicated_project(project, identity, display_name, expected_tags)

    def ready_branch():
        try:
            branch = w.postgres.get_branch(name=branch_name)
        except NotFound:
            return None
        if _value(branch, "name") != branch_name:
            raise ProvisioningError("Branch lookup returned an unexpected resource name.")
        return branch

    poll("The exact production branch", 300, ready_branch)

    def ready_endpoint():
        try:
            endpoint = w.postgres.get_endpoint(name=endpoint_name)
        except NotFound:
            return None
        if _value(endpoint, "name") != endpoint_name:
            raise ProvisioningError("Endpoint lookup returned an unexpected resource name.")
        status = _value(endpoint, "status")
        state = str(_value(status, "current_state", "UNKNOWN")).split(".")[-1].upper()
        host = _value(_value(status, "hosts"), "host")
        if state not in {"ACTIVE", "IDLE"} or not host:
            return None
        if not existing_only:
            _validate_settings(status, "The dedicated probe's production/primary endpoint")
        return endpoint

    endpoint = poll("The exact primary endpoint", 600, ready_endpoint)
    return {
        "project_id": project_id,
        "project_name": project_name,
        "endpoint_name": endpoint_name,
        "host": _value(_value(_value(endpoint, "status"), "hosts"), "host"),
        "created": created,
    }

# COMMAND ----------

prepared = prepare_project(w, IDENTITY, PROJECT_ID)
print("Project:", prepared["project_id"], "(created)" if prepared["created"] else "(reused)")
print("Endpoint:", prepared["endpoint_name"])
print("Host:", prepared["host"])
print("Provisioning: PASS — endpoint is ready; PostgreSQL connectivity will be tested by the Job.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run the check in a Job
# MAGIC
# MAGIC The generated worker below is installed in your workspace home. The Job obtains its own short-lived OAuth credential; no database credential is passed between notebooks.

# COMMAND ----------

import base64
WORKER_SOURCE = base64.b64decode('IyBEYXRhYnJpY2tzIG5vdGVib29rIHNvdXJjZQoKIyBNQUdJQyAlbWQKIyBNQUdJQyAjIExha2ViYXNlIHJlYWQvd3JpdGUgcHJvYmUKIyBNQUdJQwojIE1BR0lDIEdlbmVyYXRlZCB3b3JrZXIgZm9yIHRoZSBMYWtlYmFzZSBDb25uZWN0aXZpdHkgQ2hlY2suIFJ1biB0aGUgbGF1bmNoZXIgbm90ZWJvb2sgdG8gc3VwcGx5IGl0cyBwYXJhbWV0ZXJzLgoKIyBDT01NQU5EIC0tLS0tLS0tLS0KCiMgTUFHSUMgJXBpcCBpbnN0YWxsICJkYXRhYnJpY2tzLXNkaz49MC44MS4wIiAicHN5Y29wZ1tiaW5hcnldPj0zLjAiIC0tcXVpZXQKCiMgQ09NTUFORCAtLS0tLS0tLS0tCgpkYnV0aWxzLmxpYnJhcnkucmVzdGFydFB5dGhvbigpCgojIENPTU1BTkQgLS0tLS0tLS0tLQoKIiIiVGhlIFNRTCBwcm9iZSBleGVjdXRlZCBleGNsdXNpdmVseSBpbnNpZGUgdGhlIERhdGFicmlja3MgSm9iIHRhc2suCgpNb2RpZmljYXRpb24gbm90aWNlOiBhZGRlZCBvbiAyMDI2LTEyLTAxOyBnZW5lcmFsaXplZCBvbiAyMDI2LTEyLTAyLiBPQXV0aC9UTFMgY29ubmVjdGlvbiBzaGFwZQpmb2xsb3dzIFJ5YW4gQ2ljYWsncyBMYWtlYmFzZSBXb3Jrc2hvcCwgY29tbWl0IDJkZmE4ZTc0OTZiYTQ5NTJjZTE1ZjNmYTEyNGVjZDg1NmExZTdhNmIuCiIiIgoKaW1wb3J0IGhhc2hsaWIKaW1wb3J0IHJlCmltcG9ydCBzb2NrZXQKaW1wb3J0IHRpbWUKCmltcG9ydCBwc3ljb3BnCmZyb20gcHN5Y29wZyBpbXBvcnQgc3FsCgoKUFJPQkVfUkVTVUxUX01BUktFUiA9ICJMQUtFQkFTRV9QUk9CRV9SRVNVTFQ9IgpQUk9CRV9TVEFHRVMgPSAoCiAgICAicnVudGltZV9pZGVudGl0eSIsICJlbmRwb2ludF9sb29rdXAiLCAiZG5zIiwgInRjcF81NDMyIiwgIm9hdXRoX2NyZWRlbnRpYWwiLAogICAgInBvc3RncmVzX2Nvbm5lY3Rpb24iLCAidGxzIiwgImRhdGFiYXNlX2lkZW50aXR5IiwgInRlc3RfdGFibGUiLCAiaW5zZXJ0IiwKICAgICJ1cGRhdGUiLCAicGVyc2lzdGVkX3JlYWQiLAopCgpTVEFHRV9HVUlEQU5DRSA9IHsKICAgICJydW50aW1lX2lkZW50aXR5IjogIlRoZSBKb2IgbXVzdCBydW4gYXMgdGhlIHNhbWUgRGF0YWJyaWNrcyB1c2VyIHdobyBsYXVuY2hlZCB0aGUgbm90ZWJvb2suIiwKICAgICJlbmRwb2ludF9sb29rdXAiOiAiQ2hlY2sgYWNjZXNzIHRvIHRoZSBleGFjdCBMYWtlYmFzZSBwcm9kdWN0aW9uL3ByaW1hcnkgZW5kcG9pbnQuIiwKICAgICJkbnMiOiAiQ2hlY2sgRE5TIHJlc29sdXRpb24gb2YgdGhlIHJlcG9ydGVkIExha2ViYXNlIGhvc3RuYW1lIGZyb20gdGhpcyBjb21wdXRlLiIsCiAgICAidGNwXzU0MzIiOiAiQ2hlY2sgdGhpcyBjb21wdXRlJ3MgZWdyZXNzIHBvbGljeSBhbmQgbmV0d29yayBwYXRoIHRvIHRoZSBMYWtlYmFzZSBob3N0IG9uIFRDUCA1NDMyLiIsCiAgICAib2F1dGhfY3JlZGVudGlhbCI6ICJDaGVjayB0aGlzIEpvYiBpZGVudGl0eSdzIHBlcm1pc3Npb24gdG8gZ2VuZXJhdGUgYSBMYWtlYmFzZSBkYXRhYmFzZSBjcmVkZW50aWFsLiIsCiAgICAicG9zdGdyZXNfY29ubmVjdGlvbiI6ICJDaGVjayB0aGUgUG9zdGdyZVNRTCBuZXR3b3JrL1RMUyBwYXRoIGFuZCBPQXV0aCBkYXRhYmFzZSByb2xlIGZvciB0aGUgSm9iIGlkZW50aXR5LiIsCiAgICAidGxzIjogIlRoZSBQb3N0Z3JlU1FMIGNvbm5lY3Rpb24gbXVzdCBuZWdvdGlhdGUgVExTIHVzaW5nIHNzbG1vZGU9cmVxdWlyZS4iLAogICAgImRhdGFiYXNlX2lkZW50aXR5IjogIlRoZSBPQXV0aCBQb3N0Z3JlU1FMIHJvbGUgbXVzdCBtYXRjaCB0aGUgSm9iJ3MgRGF0YWJyaWNrcyB1c2VyLiIsCiAgICAidGVzdF90YWJsZSI6ICJUaGUgdXNlciBuZWVkcyBDUkVBVEUgb24gdGhlIGRhdGFiYXNlIGFuZCBvd25lcnNoaXAgb2YgaXRzIGRlZGljYXRlZCBwcm9iZSBzY2hlbWEuIiwKICAgICJpbnNlcnQiOiAiQ2hlY2sgSU5TRVJUIHByaXZpbGVnZXMsIHRyYW5zYWN0aW9uIGVycm9ycywgYW5kIHRoZSBkZWRpY2F0ZWQgcHJvYmUgdGFibGUuIiwKICAgICJ1cGRhdGUiOiAiQ2hlY2sgVVBEQVRFIHByaXZpbGVnZXMsIHRyYW5zYWN0aW9uIGVycm9ycywgYW5kIHRoZSBkZWRpY2F0ZWQgcHJvYmUgdGFibGUuIiwKICAgICJwZXJzaXN0ZWRfcmVhZCI6ICJBIGZyZXNoIGNvbm5lY3Rpb24gbXVzdCByZWFkIGJhY2sgdGhlIGNvbW1pdHRlZCB1cGRhdGVkIHJvdy4iLAp9CgoKZGVmIHJ1bl9wcm9iZSh3LCByZXF1ZXN0LCAqLCBjb25uZWN0PXBzeWNvcGcuY29ubmVjdCwgcmVzb2x2ZT1zb2NrZXQuZ2V0YWRkcmluZm8sCiAgICAgICAgICAgICAgb3Blbl9zb2NrZXQ9c29ja2V0LmNyZWF0ZV9jb25uZWN0aW9uLCBzbGVlcD10aW1lLnNsZWVwKToKICAgICIiIlJldHVybiBhIGNyZWRlbnRpYWwtZnJlZSByZXN1bHQ7IGVhY2ggZmFpbGVkIHN0YWdlIGxlYXZlcyBsYXRlciBzdGFnZXMgdW5ydW4uIiIiCiAgICByZXN1bHQgPSB7CiAgICAgICAgInN0YXR1cyI6ICJGQUlMIiwgInByb2JlX2lkIjogcmVxdWVzdFsicHJvYmVfaWQiXSwKICAgICAgICAiY29tcHV0ZV9tb2RlIjogcmVxdWVzdFsiY29tcHV0ZV9tb2RlIl0sICJlbmRwb2ludF9uYW1lIjogcmVxdWVzdFsiZW5kcG9pbnRfbmFtZSJdLAogICAgICAgICJwcm9qZWN0X2lkIjogcmVxdWVzdFsicHJvamVjdF9pZCJdLCAiZGF0YWJhc2UiOiAiZGF0YWJyaWNrc19wb3N0Z3JlcyIsCiAgICAgICAgInN0YWdlcyI6IHtuYW1lOiAiTk9UX1JVTiIgZm9yIG5hbWUgaW4gUFJPQkVfU1RBR0VTfSwKICAgIH0KICAgIHN0YWdlID0gInJ1bnRpbWVfaWRlbnRpdHkiCiAgICBjb25uID0gTm9uZQoKICAgIGRlZiBwYXNzZWQobmFtZSk6CiAgICAgICAgcmVzdWx0WyJzdGFnZXMiXVtuYW1lXSA9ICJQQVNTIgoKICAgIHRyeToKICAgICAgICBpZiBub3QgcmUuZnVsbG1hdGNoKHIiWzAtOWEtZl17MzJ9IiwgcmVxdWVzdFsicHJvYmVfaWQiXSk6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoIkludmFsaWQgcHJvYmUgSUQiKQogICAgICAgIGV4cGVjdGVkX2VuZHBvaW50ID0gZiJwcm9qZWN0cy97cmVxdWVzdFsncHJvamVjdF9pZCddfS9icmFuY2hlcy9wcm9kdWN0aW9uL2VuZHBvaW50cy9wcmltYXJ5IgogICAgICAgIGlmIHJlcXVlc3RbImVuZHBvaW50X25hbWUiXSAhPSBleHBlY3RlZF9lbmRwb2ludDoKICAgICAgICAgICAgcmFpc2UgVmFsdWVFcnJvcigiVW5leHBlY3RlZCBlbmRwb2ludCIpCiAgICAgICAgaWRlbnRpdHkgPSB3LmN1cnJlbnRfdXNlci5tZSgpLnVzZXJfbmFtZQogICAgICAgIHJlc3VsdFsicnVudGltZV9pZGVudGl0eSJdID0gaWRlbnRpdHkKICAgICAgICBpZiBub3QgaWRlbnRpdHkgb3IgaWRlbnRpdHkuY2FzZWZvbGQoKSAhPSByZXF1ZXN0WyJleHBlY3RlZF9pZGVudGl0eSJdLmNhc2Vmb2xkKCk6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoIlVuZXhwZWN0ZWQgcnVudGltZSBpZGVudGl0eSIpCiAgICAgICAgc2NoZW1hID0gImxha2ViYXNlX3Byb2JlXyIgKyBoYXNobGliLnNoYTI1NihpZGVudGl0eS5jYXNlZm9sZCgpLmVuY29kZSgpKS5oZXhkaWdlc3QoKVs6MTZdCiAgICAgICAgcmVzdWx0WyJ0YWJsZSJdID0gZiJ7c2NoZW1hfS5jb25uZWN0aXZpdHlfcHJvYmUiCiAgICAgICAgcGFzc2VkKHN0YWdlKQoKICAgICAgICBzdGFnZSA9ICJlbmRwb2ludF9sb29rdXAiCiAgICAgICAgZW5kcG9pbnQgPSB3LnBvc3RncmVzLmdldF9lbmRwb2ludChuYW1lPXJlcXVlc3RbImVuZHBvaW50X25hbWUiXSkKICAgICAgICBpZiBlbmRwb2ludC5uYW1lICE9IHJlcXVlc3RbImVuZHBvaW50X25hbWUiXToKICAgICAgICAgICAgcmFpc2UgVmFsdWVFcnJvcigiVW5leHBlY3RlZCBlbmRwb2ludCByZXNwb25zZSIpCiAgICAgICAgaG9zdCA9IGVuZHBvaW50LnN0YXR1cy5ob3N0cy5ob3N0CiAgICAgICAgaWYgbm90IGhvc3Qgb3IgaG9zdCAhPSByZXF1ZXN0WyJleHBlY3RlZF9ob3N0Il06CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoIkVuZHBvaW50IGhvc3RuYW1lIGNoYW5nZWQ7IHJlcnVuIHRoZSBsYXVuY2hlciIpCiAgICAgICAgcmVzdWx0WyJob3N0Il0gPSBob3N0CiAgICAgICAgcGFzc2VkKHN0YWdlKQoKICAgICAgICBzdGFnZSA9ICJkbnMiCiAgICAgICAgaWYgbm90IHJlc29sdmUoaG9zdCwgNTQzMiwgdHlwZT1zb2NrZXQuU09DS19TVFJFQU0pOgogICAgICAgICAgICByYWlzZSBPU0Vycm9yKCJObyBETlMgYWRkcmVzc2VzIikKICAgICAgICBwYXNzZWQoc3RhZ2UpCiAgICAgICAgc3RhZ2UgPSAidGNwXzU0MzIiCiAgICAgICAgd2l0aCBvcGVuX3NvY2tldCgoaG9zdCwgNTQzMiksIHRpbWVvdXQ9MTApOgogICAgICAgICAgICBwYXNzCiAgICAgICAgcGFzc2VkKHN0YWdlKQoKICAgICAgICBkZWYgZnJlc2hfY29ubmVjdGlvbigpOgogICAgICAgICAgICAjIENyZWRlbnRpYWxzIGFyZSBtaW50ZWQgYnkgdGhpcyBKb2IncyBvd24gU0RLIGlkZW50aXR5IGFuZCBzdGF5IGluIG1lbW9yeS4KICAgICAgICAgICAgbm9ubG9jYWwgc3RhZ2UKICAgICAgICAgICAgZm9yIGF0dGVtcHQgaW4gcmFuZ2UoMyk6CiAgICAgICAgICAgICAgICBzdGFnZSA9ICJvYXV0aF9jcmVkZW50aWFsIgogICAgICAgICAgICAgICAgY3JlZGVudGlhbCA9IHcucG9zdGdyZXMuZ2VuZXJhdGVfZGF0YWJhc2VfY3JlZGVudGlhbChlbmRwb2ludD1yZXF1ZXN0WyJlbmRwb2ludF9uYW1lIl0pCiAgICAgICAgICAgICAgICBpZiBub3QgZ2V0YXR0cihjcmVkZW50aWFsLCAidG9rZW4iLCBOb25lKToKICAgICAgICAgICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJFbXB0eSBjcmVkZW50aWFsIikKICAgICAgICAgICAgICAgIHBhc3NlZChzdGFnZSkKICAgICAgICAgICAgICAgIHN0YWdlID0gInBvc3RncmVzX2Nvbm5lY3Rpb24iCiAgICAgICAgICAgICAgICB0cnk6CiAgICAgICAgICAgICAgICAgICAgcmV0dXJuIGNvbm5lY3QoCiAgICAgICAgICAgICAgICAgICAgICAgIGhvc3Q9aG9zdCwgZGJuYW1lPSJkYXRhYnJpY2tzX3Bvc3RncmVzIiwgdXNlcj1pZGVudGl0eSwKICAgICAgICAgICAgICAgICAgICAgICAgcGFzc3dvcmQ9Y3JlZGVudGlhbC50b2tlbiwgc3NsbW9kZT0icmVxdWlyZSIsIGNvbm5lY3RfdGltZW91dD0xNSwKICAgICAgICAgICAgICAgICAgICAgICAgYXBwbGljYXRpb25fbmFtZT0ibGFrZWJhc2UtY29ubmVjdGl2aXR5LXByb2JlIiwKICAgICAgICAgICAgICAgICAgICAgICAgb3B0aW9ucz0iLWMgc3RhdGVtZW50X3RpbWVvdXQ9MTUwMDAgLWMgbG9ja190aW1lb3V0PTUwMDAiLAogICAgICAgICAgICAgICAgICAgICkKICAgICAgICAgICAgICAgIGV4Y2VwdCBwc3ljb3BnLk9wZXJhdGlvbmFsRXJyb3IgYXMgZXhjOgogICAgICAgICAgICAgICAgICAgICMgQXV0aGVudGljYXRpb24vcGVybWlzc2lvbiBmYWlsdXJlcyB3aWxsIG5vdCBpbXByb3ZlIHdpdGggYSB3YWtlLXVwIHJldHJ5LgogICAgICAgICAgICAgICAgICAgIGlmIChnZXRhdHRyKGV4YywgInNxbHN0YXRlIiwgTm9uZSkgb3IgIiIpLnN0YXJ0c3dpdGgoKCIyOCIsICI0MiIpKSBvciBhdHRlbXB0ID09IDI6CiAgICAgICAgICAgICAgICAgICAgICAgIHJhaXNlCiAgICAgICAgICAgICAgICAgICAgc2xlZXAoMykKCiAgICAgICAgY29ubiA9IGZyZXNoX2Nvbm5lY3Rpb24oKQogICAgICAgIHBhc3NlZCgicG9zdGdyZXNfY29ubmVjdGlvbiIpCiAgICAgICAgc3RhZ2UgPSAidGxzIgogICAgICAgIGlmIG5vdCBjb25uLnBnY29ubi5zc2xfaW5fdXNlOgogICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJUTFMgd2FzIG5vdCBuZWdvdGlhdGVkIikKICAgICAgICBwYXNzZWQoc3RhZ2UpCiAgICAgICAgc3RhZ2UgPSAiZGF0YWJhc2VfaWRlbnRpdHkiCiAgICAgICAgd2l0aCBjb25uLmN1cnNvcigpIGFzIGN1cjoKICAgICAgICAgICAgY3VyLmV4ZWN1dGUoIlNFTEVDVCBjdXJyZW50X3VzZXIiKQogICAgICAgICAgICByb2xlID0gY3VyLmZldGNob25lKClbMF0KICAgICAgICByZXN1bHRbImRhdGFiYXNlX2lkZW50aXR5Il0gPSByb2xlCiAgICAgICAgaWYgcm9sZS5jYXNlZm9sZCgpICE9IGlkZW50aXR5LmNhc2Vmb2xkKCk6CiAgICAgICAgICAgIHJhaXNlIFZhbHVlRXJyb3IoIlVuZXhwZWN0ZWQgUG9zdGdyZVNRTCByb2xlIikKICAgICAgICBwYXNzZWQoc3RhZ2UpCgogICAgICAgIHRhYmxlID0gc3FsLklkZW50aWZpZXIoc2NoZW1hLCAiY29ubmVjdGl2aXR5X3Byb2JlIikKICAgICAgICBzdGFnZSA9ICJ0ZXN0X3RhYmxlIgogICAgICAgIHdpdGggY29ubi5jdXJzb3IoKSBhcyBjdXI6CiAgICAgICAgICAgIGN1ci5leGVjdXRlKCJTRUxFQ1QgcGdfZ2V0X3VzZXJieWlkKG5zcG93bmVyKSBGUk9NIHBnX25hbWVzcGFjZSBXSEVSRSBuc3BuYW1lID0gJXMiLCAoc2NoZW1hLCkpCiAgICAgICAgICAgIGV4aXN0aW5nID0gY3VyLmZldGNob25lKCkKICAgICAgICAgICAgaWYgZXhpc3RpbmcgYW5kIGV4aXN0aW5nWzBdICE9IHJvbGU6CiAgICAgICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJQcm9iZSBzY2hlbWEgaXMgb3duZWQgYnkgYW5vdGhlciByb2xlIikKICAgICAgICAgICAgY3VyLmV4ZWN1dGUoc3FsLlNRTCgiQ1JFQVRFIFNDSEVNQSBJRiBOT1QgRVhJU1RTIHt9IikuZm9ybWF0KHNxbC5JZGVudGlmaWVyKHNjaGVtYSkpKQogICAgICAgICAgICBjdXIuZXhlY3V0ZShzcWwuU1FMKCIiIkNSRUFURSBUQUJMRSBJRiBOT1QgRVhJU1RTIHt9ICgKICAgICAgICAgICAgICAgIHByb2JlX2lkIFRFWFQgUFJJTUFSWSBLRVksIHN0YXR1cyBURVhUIE5PVCBOVUxMLCByZXZpc2lvbiBJTlRFR0VSIE5PVCBOVUxMLAogICAgICAgICAgICAgICAgY3JlYXRlZF9ieSBURVhUIE5PVCBOVUxMIERFRkFVTFQgY3VycmVudF91c2VyLAogICAgICAgICAgICAgICAgdXBkYXRlZF9hdCBUSU1FU1RBTVBUWiBOT1QgTlVMTCBERUZBVUxUIGN1cnJlbnRfdGltZXN0YW1wCiAgICAgICAgICAgICkiIiIpLmZvcm1hdCh0YWJsZSkpCiAgICAgICAgY29ubi5jb21taXQoKQogICAgICAgIHBhc3NlZChzdGFnZSkKCiAgICAgICAgc3RhZ2UgPSAiaW5zZXJ0IgogICAgICAgIHdpdGggY29ubi5jdXJzb3IoKSBhcyBjdXI6CiAgICAgICAgICAgIGN1ci5leGVjdXRlKHNxbC5TUUwoIklOU0VSVCBJTlRPIHt9IChwcm9iZV9pZCwgc3RhdHVzLCByZXZpc2lvbikgVkFMVUVTICglcywgJXMsICVzKSIpLmZvcm1hdCh0YWJsZSksCiAgICAgICAgICAgICAgICAgICAgICAgIChyZXF1ZXN0WyJwcm9iZV9pZCJdLCAiSU5TRVJURUQiLCAxKSkKICAgICAgICAgICAgaWYgY3VyLnJvd2NvdW50ICE9IDE6CiAgICAgICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJFeHBlY3RlZCBvbmUgaW5zZXJ0ZWQgcm93IikKICAgICAgICBjb25uLmNvbW1pdCgpCiAgICAgICAgcGFzc2VkKHN0YWdlKQoKICAgICAgICBzdGFnZSA9ICJ1cGRhdGUiCiAgICAgICAgd2l0aCBjb25uLmN1cnNvcigpIGFzIGN1cjoKICAgICAgICAgICAgY3VyLmV4ZWN1dGUoc3FsLlNRTCgiVVBEQVRFIHt9IFNFVCBzdGF0dXMgPSAlcywgcmV2aXNpb24gPSAlcywgdXBkYXRlZF9hdCA9IGN1cnJlbnRfdGltZXN0YW1wIFdIRVJFIHByb2JlX2lkID0gJXMiKS5mb3JtYXQodGFibGUpLAogICAgICAgICAgICAgICAgICAgICAgICAoIlVQREFURUQiLCAyLCByZXF1ZXN0WyJwcm9iZV9pZCJdKSkKICAgICAgICAgICAgaWYgY3VyLnJvd2NvdW50ICE9IDE6CiAgICAgICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJFeHBlY3RlZCBvbmUgdXBkYXRlZCByb3ciKQogICAgICAgIGNvbm4uY29tbWl0KCkKICAgICAgICBwYXNzZWQoc3RhZ2UpCiAgICAgICAgY29ubi5jbG9zZSgpCiAgICAgICAgY29ubiA9IE5vbmUKCiAgICAgICAgc3RhZ2UgPSAicGVyc2lzdGVkX3JlYWQiCiAgICAgICAgY29ubiA9IGZyZXNoX2Nvbm5lY3Rpb24oKQogICAgICAgIHN0YWdlID0gInBlcnNpc3RlZF9yZWFkIgogICAgICAgIGlmIG5vdCBjb25uLnBnY29ubi5zc2xfaW5fdXNlOgogICAgICAgICAgICByYWlzZSBWYWx1ZUVycm9yKCJSZWFkIGNvbm5lY3Rpb24gZGlkIG5vdCBuZWdvdGlhdGUgVExTIikKICAgICAgICB3aXRoIGNvbm4uY3Vyc29yKCkgYXMgY3VyOgogICAgICAgICAgICBjdXIuZXhlY3V0ZShzcWwuU1FMKCJTRUxFQ1Qgc3RhdHVzLCByZXZpc2lvbiwgY3JlYXRlZF9ieSBGUk9NIHt9IFdIRVJFIHByb2JlX2lkID0gJXMiKS5mb3JtYXQodGFibGUpLAogICAgICAgICAgICAgICAgICAgICAgICAocmVxdWVzdFsicHJvYmVfaWQiXSwpKQogICAgICAgICAgICByb3cgPSBjdXIuZmV0Y2hvbmUoKQogICAgICAgIGlmIHJvdyAhPSAoIlVQREFURUQiLCAyLCByb2xlKToKICAgICAgICAgICAgcmFpc2UgVmFsdWVFcnJvcigiQ29tbWl0dGVkIHVwZGF0ZSB3YXMgbm90IHJlYWQgYmFjayBjb3JyZWN0bHkiKQogICAgICAgIGNvbm4uY29tbWl0KCkKICAgICAgICByZXN1bHRbInZlcmlmaWVkX3JvdyJdID0geyJwcm9iZV9pZCI6IHJlcXVlc3RbInByb2JlX2lkIl0sICJzdGF0dXMiOiByb3dbMF0sICJyZXZpc2lvbiI6IHJvd1sxXSwgImNyZWF0ZWRfYnkiOiByb3dbMl19CiAgICAgICAgcGFzc2VkKHN0YWdlKQogICAgICAgIHJlc3VsdFsic3RhdHVzIl0gPSAiUEFTUyIKICAgIGV4Y2VwdCBFeGNlcHRpb24gYXMgZXhjOgogICAgICAgIHJlc3VsdFsic3RhZ2VzIl1bc3RhZ2VdID0gIkZBSUwiCiAgICAgICAgcmVzdWx0WyJmYWlsZWRfc3RhZ2UiXSA9IHN0YWdlCiAgICAgICAgcmVzdWx0WyJlcnJvcl90eXBlIl0gPSB0eXBlKGV4YykuX19uYW1lX18KICAgICAgICBpZiBnZXRhdHRyKGV4YywgInNxbHN0YXRlIiwgTm9uZSk6CiAgICAgICAgICAgIHJlc3VsdFsic3Fsc3RhdGUiXSA9IGV4Yy5zcWxzdGF0ZQogICAgICAgIHJlc3VsdFsiZ3VpZGFuY2UiXSA9IFNUQUdFX0dVSURBTkNFW3N0YWdlXQogICAgICAgICMgUmF3IGV4Y2VwdGlvbiBzdHJpbmdzL3RyYWNlYmFja3MgY2FuIGNvbnRhaW4gY29ubmVjdGlvbiBwYXJhbWV0ZXJzLgogICAgICAgICMgVGhlIGNhbGxlciByZWNlaXZlcyBvbmx5IHRoZSBzYWZlIHN0YWdlLCBleGNlcHRpb24gdHlwZSBhbmQgU1FMU1RBVEUuCiAgICBmaW5hbGx5OgogICAgICAgIGlmIGNvbm4gaXMgbm90IE5vbmU6CiAgICAgICAgICAgIHRyeToKICAgICAgICAgICAgICAgIGNvbm4uY2xvc2UoKQogICAgICAgICAgICBleGNlcHQgRXhjZXB0aW9uOgogICAgICAgICAgICAgICAgcGFzcwogICAgcmV0dXJuIHJlc3VsdAoKIyBDT01NQU5EIC0tLS0tLS0tLS0KCmltcG9ydCBqc29uCmZyb20gZGF0YWJyaWNrcy5zZGsgaW1wb3J0IFdvcmtzcGFjZUNsaWVudAoKZGJ1dGlscy53aWRnZXRzLnRleHQoInByb2JlX3JlcXVlc3QiLCAiIikKcmVxdWVzdCA9IGpzb24ubG9hZHMoZGJ1dGlscy53aWRnZXRzLmdldCgicHJvYmVfcmVxdWVzdCIpKQpwcm9iZV9yZXN1bHQgPSBydW5fcHJvYmUoV29ya3NwYWNlQ2xpZW50KCksIHJlcXVlc3QpCnByaW50KGpzb24uZHVtcHMocHJvYmVfcmVzdWx0LCBpbmRlbnQ9MikpCmlmIHByb2JlX3Jlc3VsdFsic3RhdHVzIl0gIT0gIlBBU1MiOgogICAgcmFpc2UgUnVudGltZUVycm9yKFBST0JFX1JFU1VMVF9NQVJLRVIgKyBqc29uLmR1bXBzKHByb2JlX3Jlc3VsdCwgc2VwYXJhdG9ycz0oIiwiLCAiOiIpKSkgZnJvbSBOb25lCmRidXRpbHMubm90ZWJvb2suZXhpdChqc29uLmR1bXBzKHByb2JlX3Jlc3VsdCwgc2VwYXJhdG9ycz0oIiwiLCAiOiIpKSkK').decode("utf-8")

# COMMAND ----------

"""Install the embedded worker notebook, create a Job, and verify its result.

Modification notice: added on 2026-12-01; generalized on 2026-12-02.
"""

import base64
import hashlib
import json
import time
import uuid

from databricks.sdk.errors import NotFound, ResourceAlreadyExists
from databricks.sdk.service import jobs, workspace


def build_job_settings(worker_path, identity, request, classic_cluster_id=""):
    """Omitting all cluster selectors chooses serverless for a notebook task."""
    task = jobs.Task(
        task_key="lakebase_read_write",
        notebook_task=jobs.NotebookTask(
            notebook_path=worker_path, source=jobs.Source.WORKSPACE,
            base_parameters={"probe_request": json.dumps(request, separators=(",", ":"))},
        ),
        timeout_seconds=600,
        max_retries=0,
    )
    if classic_cluster_id:
        task.existing_cluster_id = classic_cluster_id
    return jobs.JobSettings(
        name=f"Lakebase read-write validation - {request['probe_id'][:8]}",
        description="Single connectivity check: committed INSERT, UPDATE and fresh-connection SELECT from a Databricks Job.",
        tasks=[task],
        run_as=jobs.JobRunAs(user_name=identity),
        timeout_seconds=1200, max_concurrent_runs=1,
        tags={"purpose": "lakebase-connectivity-check", "compute": request["compute_mode"]},
    )


def install_worker(w, identity, worker_source):
    """Content-addressed worker names keep reruns from overwriting other code."""
    digest = hashlib.sha256(worker_source.encode()).hexdigest()[:16]
    folder = f"/Users/{identity}/lakebase-connectivity-check"
    path = f"{folder}/Read_Write_Probe_{digest}"
    w.workspace.mkdirs(path=folder)
    try:
        w.workspace.get_status(path=path)
    except NotFound:
        try:
            w.workspace.import_(path=path, language=workspace.Language.PYTHON,
                                format=workspace.ImportFormat.SOURCE,
                                content=base64.b64encode(worker_source.encode()).decode(), overwrite=False)
        except ResourceAlreadyExists:
            pass
    exported = w.workspace.export(path=path, format=workspace.ExportFormat.SOURCE)
    actual = base64.b64decode(exported.content or "").decode().replace("\r\n", "\n").strip()
    if actual != worker_source.replace("\r\n", "\n").strip():
        raise RuntimeError("The generated worker path contains different code. No existing notebook was overwritten.")
    return path


def extract_probe_result(output):
    """Read success output or our structured failure marker, without printing tracebacks."""
    notebook = getattr(output, "notebook_output", None)
    if notebook and getattr(notebook, "result", None):
        return json.loads(notebook.result)
    marker = "LAKEBASE_PROBE_RESULT="
    for text in (getattr(output, "error", None), getattr(output, "error_trace", None)):
        if text and marker in text:
            tail = text.split(marker, 1)[1]
            try:
                return json.JSONDecoder().raw_decode(tail)[0]
            except ValueError:
                continue
    return None


def launch_validation(w, identity, prepared, worker_source, classic_cluster_id="", *,
                      sleep=time.sleep, clock=time.monotonic, emit=print):
    request = {
        "probe_id": uuid.uuid4().hex, "expected_identity": identity,
        "project_id": prepared["project_id"], "endpoint_name": prepared["endpoint_name"],
        "expected_host": prepared["host"],
        "compute_mode": "classic" if classic_cluster_id else "serverless",
    }
    worker_path = install_worker(w, identity, worker_source)
    settings = build_job_settings(worker_path, identity, request, classic_cluster_id)
    created = w.jobs.create(**settings.as_shallow_dict())
    if not created.job_id:
        raise RuntimeError("The Jobs API did not return a job ID.")
    run = w.jobs.run_now(job_id=created.job_id, idempotency_token=request["probe_id"])
    run_id = run.run_id
    run_url = f"{w.config.host.rstrip('/')}/jobs/{created.job_id}/runs/{run_id}"
    emit(f"Job created ({request['compute_mode']}): {run_url}")
    emit("Waiting for the Job runtime to install dependencies and perform the read/write check...")
    deadline = clock() + 1500
    last_state = None
    while clock() < deadline:
        state = w.jobs.get_run(run_id=run_id)
        lifecycle = str(getattr(state.state, "life_cycle_state", "UNKNOWN")).split(".")[-1]
        if lifecycle != last_state:
            emit(f"Job state: {lifecycle}")
            last_state = lifecycle
        if lifecycle in {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}:
            break
        sleep(10)
    else:
        raise TimeoutError(f"The Job has not finished. It was kept for inspection: {run_url}")

    tasks = state.tasks or []
    task = next((task for task in tasks if task.task_key == "lakebase_read_write"), None)
    output = w.jobs.get_run_output(run_id=task.run_id) if task and task.run_id else None
    result = extract_probe_result(output) if output else None
    job_success = str(getattr(state.state, "result_state", "")).split(".")[-1] == "SUCCESS"
    if result is None:
        result = {"status": "FAIL", "failed_stage": "job_startup_or_dependencies",
                  "guidance": "The Job did not return a probe result. Open its run to inspect startup, package installation, or runtime errors."}
    expected = {"probe_id": request["probe_id"], "endpoint_name": request["endpoint_name"],
                "runtime_identity": identity, "compute_mode": request["compute_mode"]}
    if result.get("status") == "PASS" and any(result.get(key) != value for key, value in expected.items()):
        raise RuntimeError(f"The Job returned a result for a different probe, identity, or endpoint. Inspect {run_url}")
    if result.get("status") == "PASS" and (
        not {"insert", "update", "persisted_read", "database_identity", "tls"}.issubset(result.get("stages", {}))
        or any(value != "PASS" for value in result["stages"].values())
        or result.get("verified_row", {}).get("revision") != 2
        or result.get("verified_row", {}).get("probe_id") != request["probe_id"]
        or result.get("verified_row", {}).get("status") != "UPDATED"
        or result.get("verified_row", {}).get("created_by", "").casefold() != identity.casefold()
    ):
        raise RuntimeError(f"The Job did not provide complete read/write evidence. Inspect {run_url}")
    if not job_success:
        result["status"] = "FAIL"
    result.update(job_id=created.job_id, run_id=run_id, run_url=run_url,
                  project_id=prepared["project_id"], project_created=prepared["created"],
                  requested_compute=request["compute_mode"])
    return result

# COMMAND ----------

import html
import json

result = launch_validation(w, IDENTITY, prepared, WORKER_SOURCE, CLASSIC_CLUSTER_ID)
print(json.dumps(result, indent=2))
print("\n" + result["status"] + ": " + result.get("requested_compute", "serverless") + " Job → Lakebase")
displayHTML('<a href="' + html.escape(result["run_url"], quote=True) + '" target="_blank">Open Job run and task output</a>')
if result["status"] != "PASS":
    raise RuntimeError("LAKEBASE_VALIDATION_RESULT=" + json.dumps(result, separators=(",", ":"))) from None

# COMMAND ----------

# MAGIC %md
# MAGIC ## Interpret the result
# MAGIC
# MAGIC - **PASS:** the Job authenticated as the expected user, negotiated TLS, committed an INSERT
# MAGIC   and UPDATE, and verified the updated row through a fresh PostgreSQL connection.
# MAGIC - **DNS or TCP failure:** review the reported hostname, port 5432 and the compute's network
# MAGIC   path/egress policy. This check does not change network policy.
# MAGIC - **OAuth or database identity failure:** review project access and the Job user's database role.
# MAGIC - **SQL failure:** review the failed statement stage and SQLSTATE in the result.
# MAGIC - **No probe result:** open the Job run; package installation or runtime startup may have failed
# MAGIC   before the Lakebase check started.
# MAGIC
# MAGIC Serverless success establishes connectivity for this user, project, and compute path. It does
# MAGIC not establish classic-compute connectivity or throughput for the production audit workload.
# MAGIC This is a small connectivity check; contention and performance testing come next.
# MAGIC
# MAGIC ## Resources left for inspection
# MAGIC
# MAGIC The result includes the exact Job/run URL, project, endpoint hostname, PostgreSQL schema/table,
# MAGIC and `probe_id`. Each rerun adds one test row; earlier rows remain available. No application
# MAGIC tables are used. Remove this notebook's test rows/schema, unscheduled Jobs and generated worker
# MAGIC notebooks when no longer needed. Delete the dedicated project only after confirming nobody
# MAGIC needs it; selecting an existing project never changes its endpoint settings.

# COMMAND ----------

# MAGIC %md
# MAGIC ## License and source notice
# MAGIC
# MAGIC ## DB license
# MAGIC
# MAGIC **Definitions**.
# MAGIC
# MAGIC Agreement: The agreement between Databricks, Inc., and you governing the use of the Databricks Services, as that term is defined in the Master Cloud Services Agreement (MCSA) located at www.databricks.com/legal/mcsa.
# MAGIC
# MAGIC Licensed Materials: The source code, object code, data, and/or other works to which this license applies.
# MAGIC
# MAGIC **Scope of Use**. You may not use the Licensed Materials except in connection with your use of the Databricks Services pursuant to the Agreement. Your use of the Licensed Materials must comply at all times with any restrictions applicable to the Databricks Services, generally, and must be used in accordance with any applicable documentation. You may view, use, copy, modify, publish, and/or distribute the Licensed Materials solely for the purposes of using the Licensed Materials within or connecting to the Databricks Services. If you do not agree to these terms, you may not view, use, copy, modify, publish, and/or distribute the Licensed Materials.
# MAGIC
# MAGIC **Redistribution**. You may redistribute and sublicense the Licensed Materials so long as all use is in compliance with these terms. In addition:
# MAGIC
# MAGIC -   You must give any other recipients a copy of this License;
# MAGIC -   You must cause any modified files to carry prominent notices stating that you changed the files;
# MAGIC -   You must retain, in any derivative works that you distribute, all copyright, patent, trademark, and attribution notices, excluding those notices that do not pertain to any part of the derivative works; and
# MAGIC -   If a "NOTICE" text file is provided as part of its distribution, then any derivative works that you distribute must include a readable copy of the attribution notices contained within such NOTICE file, excluding those notices that do not pertain to any part of the derivative works.
# MAGIC
# MAGIC You may add your own copyright statement to your modifications and may provide additional license terms and conditions for use, reproduction, or distribution of your modifications, or for any such derivative works as a whole, provided your use, reproduction, and distribution of the Licensed Materials otherwise complies with the conditions stated in this License.
# MAGIC
# MAGIC **Termination**. This license terminates automatically upon your breach of these terms or upon the termination of your Agreement. Additionally, Databricks may terminate this license at any time on notice. Upon termination, you must permanently delete the Licensed Materials and all copies thereof.  
# MAGIC
# MAGIC **DISCLAIMER; LIMITATION OF LIABILITY.**
# MAGIC
# MAGIC THE LICENSED MATERIALS ARE PROVIDED “AS-IS” AND WITH ALL FAULTS. DATABRICKS, ON BEHALF OF ITSELF AND ITS LICENSORS, SPECIFICALLY DISCLAIMS ALL WARRANTIES RELATING TO THE LICENSED MATERIALS, EXPRESS AND IMPLIED, INCLUDING, WITHOUT LIMITATION, IMPLIED WARRANTIES, CONDITIONS AND OTHER TERMS OF MERCHANTABILITY, SATISFACTORY QUALITY OR FITNESS FOR A PARTICULAR PURPOSE, AND NON-INFRINGEMENT. DATABRICKS AND ITS LICENSORS TOTAL AGGREGATE LIABILITY RELATING TO OR ARISING OUT OF YOUR USE OF OR DATABRICKS’ PROVISIONING OF THE LICENSED MATERIALS SHALL BE LIMITED TO ONE THOUSAND ($1,000) DOLLARS. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE LICENSED MATERIALS OR THE USE OR OTHER DEALINGS IN THE LICENSED MATERIALS.
# MAGIC
# MAGIC
# MAGIC ## Support
# MAGIC Databricks does not offer official support for Databricks Solutions and its repository.
# MAGIC For any issue with this assets or the demos installed, please open an issue using github and the team will have a look on a best effort basis.
# MAGIC
# MAGIC ## Source and modifications
# MAGIC
# MAGIC Adapted from Ryan Cicak's `lakebase-workshop`, commit
# MAGIC `2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b`, under its DB License.
# MAGIC Project creation follows `labs/_setup.py::prepare_retail_search_lab`.
# MAGIC
# MAGIC Modified on December 1, 2026 to add the standalone connectivity notebook,
# MAGIC separate Job, and committed read/write probe. Modified on December 2, 2026
# MAGIC to use generic resource names and prepare this standalone repository.

# COMMAND ----------

# Return the same evidence when this launcher is itself run as a Job.
dbutils.notebook.exit(json.dumps(result, separators=(",", ":")))
