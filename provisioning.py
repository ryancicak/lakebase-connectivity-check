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
