"""Offline safety and lifecycle checks for the Lakebase provisioning boundary."""

from copy import deepcopy
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from databricks.sdk.errors import (  # noqa: E402
    AlreadyExists,
    NotFound,
    PermissionDenied,
    ResourceAlreadyExists,
    ResourceConflict,
)

from provisioning import ProvisioningError, derive_project_id, prepare_project  # noqa: E402


IDENTITY = "probe.owner@example.com"
PROJECT_ID = derive_project_id(IDENTITY)
PROJECT = f"projects/{PROJECT_ID}"
BRANCH = f"{PROJECT}/branches/production"
ENDPOINT = f"{BRANCH}/endpoints/primary"
OPERATION = f"{PROJECT}/operations/create-123"
HOST = "ep-probe.example.databricks.com"
SETTINGS = {
    "autoscaling_limit_min_cu": 1,
    "autoscaling_limit_max_cu": 1,
    "suspend_timeout_duration": "3600s",
}


def owned_project():
    return {
        "name": PROJECT,
        "project_id": PROJECT_ID,
        "spec": {
            "display_name": "Lakebase Connectivity: "
            + PROJECT_ID.removeprefix("lakebase-probe-"),
            "pg_version": 17,
            "custom_tags": [
                {"key": "purpose", "value": "lakebase-connectivity-check"},
                {"key": "lab", "value": "connectivity-check"},
            ],
            "default_endpoint_settings": deepcopy(SETTINGS),
        },
        "status": {"owner": IDENTITY},
    }


def endpoint(name=ENDPOINT, state="ACTIVE"):
    return {
        "name": name,
        "status": {**deepcopy(SETTINGS), "current_state": state, "hosts": {"host": HOST}},
    }


class FakeApi:
    """Return scripted project lookups, repeating the last visibility result."""

    def __init__(self, project_results, post_result=None):
        self.project_results = list(project_results)
        self.post_result = post_result or {"name": OPERATION}
        self.calls = []
        self.get_count = 0

    def do(self, method, path, **kwargs):
        self.calls.append((method, path, deepcopy(kwargs)))
        if method == "GET":
            result = self.project_results[min(self.get_count, len(self.project_results) - 1)]
            self.get_count += 1
        elif method == "POST":
            result = self.post_result
        else:
            pytest.fail(f"Unexpected API method: {method}")
        if isinstance(result, Exception):
            raise result
        return result

    @property
    def posts(self):
        return [call for call in self.calls if call[0] == "POST"]


def workspace(project_results=None, post_result=None):
    return SimpleNamespace(
        config=SimpleNamespace(workspace_id=123456),
        api_client=FakeApi(
            [owned_project()] if project_results is None else project_results, post_result
        ),
        postgres=SimpleNamespace(
            get_operation=Mock(return_value={"done": True, "response": {"name": PROJECT}}),
            get_branch=Mock(return_value={"name": BRANCH}),
            get_endpoint=Mock(return_value=endpoint()),
        ),
    )


def prepare(w, project_id="", **kwargs):
    # A deliberately frozen clock also exercises the attempt-limit safety net.
    return prepare_project(w, IDENTITY, project_id, sleep=lambda _: None, clock=lambda: 0, **kwargs)


def assert_no_create(w):
    assert not w.api_client.posts
    w.postgres.get_operation.assert_not_called()


def test_new_project_uses_working_raw_creation_contract_and_exact_resources():
    w = workspace([NotFound("missing"), owned_project()])

    result = prepare(w)

    assert result == {
        "project_id": PROJECT_ID,
        "project_name": PROJECT,
        "endpoint_name": ENDPOINT,
        "host": HOST,
        "created": True,
    }
    [(_, path, request)] = w.api_client.posts
    assert path == "/api/2.0/postgres/projects"
    assert request["query"] == {"project_id": PROJECT_ID}
    assert request["headers"]["X-Databricks-Workspace-Id"] == "123456"
    assert request["headers"]["Content-Type"] == "application/json"
    posted_spec = deepcopy(request["body"]["spec"])
    expected_spec = owned_project()["spec"]
    assert {
        (tag["key"], tag["value"]) for tag in posted_spec.pop("custom_tags")
    } == {(tag["key"], tag["value"]) for tag in expected_spec.pop("custom_tags")}
    assert posted_spec == expected_spec
    assert request["body"]["initial_endpoint_spec"] == {
        **SETTINGS,
        "group": {"min": 1, "max": 1, "enable_readable_secondaries": False},
    }
    assert set(request["body"]) == {"spec", "initial_endpoint_spec"}
    assert {
        path for method, path, _ in w.api_client.calls if method == "GET"
    } == {f"/api/2.0/postgres/{PROJECT}"}
    w.postgres.get_operation.assert_called_once_with(name=OPERATION)
    w.postgres.get_branch.assert_called_once_with(name=BRANCH)
    w.postgres.get_endpoint.assert_called_once_with(name=ENDPOINT)


class EndpointState(Enum):
    IDLE = "IDLE"


@pytest.mark.parametrize("state", ["ACTIVE", "IDLE", EndpointState.IDLE])
def test_existing_selected_project_accepts_idle_endpoint_without_changing_settings(state):
    selected = "existing-project"
    project_name = f"projects/{selected}"
    branch_name = f"{project_name}/branches/production"
    endpoint_name = f"{branch_name}/endpoints/primary"
    # Explicit selection must not require probe ownership, tags, PG17, or sizing.
    w = workspace([{"name": project_name, "spec": {"pg_version": 16}}])
    w.postgres.get_branch.return_value = SimpleNamespace(name=branch_name)
    w.postgres.get_endpoint.return_value = SimpleNamespace(
        name=endpoint_name,
        status=SimpleNamespace(current_state=state, hosts=SimpleNamespace(host=HOST)),
    )

    result = prepare(w, selected)

    assert result["created"] is False
    assert result["project_name"] == project_name
    assert result["endpoint_name"] == endpoint_name
    assert result["host"] == HOST
    assert_no_create(w)
    assert w.api_client.calls[0][1] == f"/api/2.0/postgres/{project_name}"
    w.postgres.get_branch.assert_called_once_with(name=branch_name)
    w.postgres.get_endpoint.assert_called_once_with(name=endpoint_name)


def test_explicit_missing_project_never_creates_a_replacement():
    w = workspace([NotFound("missing")])

    with pytest.raises(ProvisioningError, match="does not exist.*No project was created"):
        prepare(w, "existing-project")

    assert w.api_client.get_count == 1
    assert_no_create(w)
    w.postgres.get_branch.assert_not_called()
    w.postgres.get_endpoint.assert_not_called()


@pytest.mark.parametrize("project_id", ["", "existing-project"])
def test_inspection_permission_denied_is_never_treated_as_not_found(project_id):
    w = workspace([PermissionDenied("not allowed")])

    with pytest.raises(ProvisioningError, match="permission denial.*missing"):
        prepare(w, project_id)

    assert_no_create(w)
    w.postgres.get_branch.assert_not_called()


@pytest.mark.parametrize(
    "path,value",
    [
        (("status", "owner"), "somebody.else@example.com"),
        (("status", "owner"), ""),
        (("spec", "display_name"), "A different application"),
        (("spec", "custom_tags"), []),
        (("status", "custom_tags"), [{"key": "purpose", "value": "other-purpose"}]),
        (("spec", "pg_version"), 16),
        (("spec", "default_endpoint_settings", "autoscaling_limit_min_cu"), 0.5),
        (("spec", "default_endpoint_settings", "autoscaling_limit_max_cu"), 2),
        (("spec", "default_endpoint_settings", "suspend_timeout_duration"), "300s"),
        (("spec", "default_endpoint_settings", "no_suspension"), True),
    ],
)
def test_default_project_with_wrong_owner_identity_tags_or_settings_is_left_unchanged(path, value):
    project = owned_project()
    target = project
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    before = deepcopy(project)
    w = workspace([project])

    with pytest.raises(ProvisioningError):
        prepare(w)

    assert project == before
    assert_no_create(w)
    w.postgres.get_branch.assert_not_called()
    w.postgres.get_endpoint.assert_not_called()


@pytest.mark.parametrize(
    "setting,value",
    [("autoscaling_limit_max_cu", 2), ("suspend_timeout_duration", "300s"), ("no_suspension", True)],
)
def test_default_project_endpoint_is_checked_independently_of_project_defaults(setting, value):
    w = workspace()
    w.postgres.get_endpoint.return_value["status"][setting] = value
    before = deepcopy(w.postgres.get_endpoint.return_value)

    with pytest.raises(ProvisioningError, match="endpoint.*must use"):
        prepare(w)

    assert w.postgres.get_endpoint.return_value == before
    assert_no_create(w)


@pytest.mark.parametrize("conflict", [AlreadyExists, ResourceAlreadyExists, ResourceConflict])
def test_concurrent_create_conflict_resumes_the_same_exact_project(conflict):
    w = workspace([NotFound("missing"), owned_project()], conflict("created concurrently"))

    result = prepare(w)

    assert result["project_name"] == PROJECT
    assert result["created"] is False
    assert len(w.api_client.posts) == 1
    assert {path for method, path, _ in w.api_client.calls if method == "GET"} == {
        f"/api/2.0/postgres/{PROJECT}"
    }
    w.postgres.get_operation.assert_not_called()
    w.postgres.get_endpoint.assert_called_once_with(name=ENDPOINT)


def test_concurrent_create_does_not_bypass_ownership_check():
    other = owned_project()
    other["status"]["owner"] = "other@example.com"
    w = workspace([NotFound("missing"), other], ResourceConflict("created concurrently"))

    with pytest.raises(ProvisioningError, match="not owned"):
        prepare(w)

    w.postgres.get_endpoint.assert_not_called()


@pytest.mark.parametrize(
    "operation_name",
    [None, "", "projects/other/operations/create-123", f"{PROJECT}/operations/", f"{OPERATION}/nested"],
)
def test_unexpected_operation_name_is_rejected_before_polling(operation_name):
    w = workspace([NotFound("missing"), owned_project()], {"name": operation_name})

    with pytest.raises(ProvisioningError, match="unexpected operation name"):
        prepare(w)

    w.postgres.get_operation.assert_not_called()
    w.postgres.get_branch.assert_not_called()


@pytest.mark.parametrize("response", [None, {}, {"name": "projects/other"}])
def test_creation_must_return_the_exact_project(response):
    w = workspace([NotFound("missing"), owned_project()])
    w.postgres.get_operation.return_value = {"done": True, "response": response}

    with pytest.raises(ProvisioningError, match="expected project response"):
        prepare(w)

    w.postgres.get_branch.assert_not_called()


@pytest.mark.parametrize("resource", ["project", "branch", "endpoint"])
def test_lookup_never_accepts_a_different_resource(resource):
    w = workspace()
    if resource == "project":
        w.api_client.project_results[0]["name"] = "projects/other"
    elif resource == "branch":
        w.postgres.get_branch.return_value = {"name": f"{PROJECT}/branches/other"}
    else:
        w.postgres.get_endpoint.return_value["name"] = f"{BRANCH}/endpoints/other"

    with pytest.raises(ProvisioningError, match="unexpected resource name"):
        prepare(w)

    assert_no_create(w)


@pytest.mark.parametrize("stage", ["operation", "visibility", "branch", "endpoint"])
def test_resource_polling_is_bounded_even_when_clock_does_not_advance(stage):
    w = workspace()
    if stage in {"operation", "visibility"}:
        w.api_client.project_results = [NotFound("missing"), owned_project()]
    if stage == "operation":
        w.postgres.get_operation.return_value = {"done": False}
    elif stage == "visibility":
        w.api_client.project_results = [NotFound("not visible yet")]
    elif stage == "branch":
        w.postgres.get_branch.side_effect = NotFound("not ready")
    else:
        w.postgres.get_endpoint.return_value["status"]["current_state"] = "STARTING"

    with pytest.raises(ProvisioningError, match="did not finish within.*kept; wait"):
        prepare(w)

    assert w.api_client.get_count < 130
    assert w.postgres.get_operation.call_count < 130
    assert w.postgres.get_branch.call_count < 130
    assert w.postgres.get_endpoint.call_count < 130
    assert len(w.api_client.posts) <= 1


def test_creation_error_is_reported_without_attempting_sql_or_another_creation():
    w = workspace([NotFound("missing"), owned_project()])
    w.postgres.get_operation.return_value = {
        "done": True,
        "error": {"error_code": "RESOURCE_EXHAUSTED", "message": "Project quota reached"},
    }

    with pytest.raises(ProvisioningError, match="RESOURCE_EXHAUSTED.*Project quota reached"):
        prepare(w)

    assert len(w.api_client.posts) == 1
    w.postgres.get_branch.assert_not_called()
    w.postgres.get_endpoint.assert_not_called()


def test_default_project_ids_do_not_collide_for_same_local_part_in_different_domains():
    assert derive_project_id(" Person@EXAMPLE.COM ") == derive_project_id("person@example.com")
    assert derive_project_id("person@example.com") != derive_project_id("person@example.org")
    assert len(derive_project_id("very.long.identity." * 20 + "@example.com")) <= 63


@pytest.mark.parametrize("project_id", ["UPPERCASE", "projects/another", "a/../b", "x" * 64])
def test_invalid_project_id_is_rejected_before_any_api_request(project_id):
    w = workspace()

    with pytest.raises(ValueError, match="Project ID"):
        prepare(w, project_id)

    assert not w.api_client.calls
