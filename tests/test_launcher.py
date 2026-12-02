import base64
import copy
import json
from pathlib import Path
import sys
from types import SimpleNamespace as NS
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import launcher


IDENTITY = "user@example.com"
PROBE_ID = "a" * 32
PREPARED = {"project_id": "probe-project", "endpoint_name": "projects/probe-project/branches/production/endpoints/primary",
            "host": "lakebase.example.com", "created": True}
REQUEST = {"probe_id": PROBE_ID, "project_id": PREPARED["project_id"],
           "endpoint_name": PREPARED["endpoint_name"], "expected_identity": IDENTITY,
           "expected_host": PREPARED["host"], "compute_mode": "serverless"}
PASS = {"status": "PASS", "probe_id": PROBE_ID, "endpoint_name": PREPARED["endpoint_name"],
        "runtime_identity": IDENTITY, "compute_mode": "serverless",
        "stages": {key: "PASS" for key in ("insert", "update", "persisted_read", "database_identity", "tls")},
        "verified_row": {"probe_id": PROBE_ID, "revision": 2, "status": "UPDATED", "created_by": IDENTITY}}


def fake_client(result, *, job_success=True):
    w = NS(config=NS(host="https://example.gcp.databricks.com"), jobs=Mock(), workspace=Mock())
    w.workspace.export.return_value = NS(content=base64.b64encode(b"source").decode())
    w.jobs.create.return_value = NS(job_id=123)
    w.jobs.run_now.return_value = NS(run_id=456)
    w.jobs.get_run.return_value = NS(
        state=NS(life_cycle_state="TERMINATED", result_state="SUCCESS" if job_success else "FAILED"),
        tasks=[NS(task_key="lakebase_read_write", run_id=789)],
    )
    w.jobs.get_run_output.return_value = NS(notebook_output=NS(result=json.dumps(result)) if result else None)
    return w


def test_serverless_job_has_no_cluster_selector_and_explicit_run_identity():
    config = launcher.build_job_settings("/Users/u/probe", IDENTITY, REQUEST).as_dict()
    task = config["tasks"][0]
    assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"}.intersection(task)
    assert "job_clusters" not in config
    assert "schedule" not in config
    assert config["run_as"] == {"user_name": IDENTITY}
    assert json.loads(task["notebook_task"]["base_parameters"]["probe_request"]) == REQUEST
    assert "password" not in task["notebook_task"]["base_parameters"]["probe_request"]


def test_optional_classic_job_uses_only_explicit_existing_cluster():
    config = launcher.build_job_settings("/Users/u/probe", IDENTITY, REQUEST, "cluster-123").as_dict()
    assert config["tasks"][0]["existing_cluster_id"] == "cluster-123"
    assert "new_cluster" not in config["tasks"][0]


def test_worker_cannot_be_replaced_by_an_existing_different_notebook():
    w = fake_client(PASS)
    w.workspace.export.return_value = NS(content=base64.b64encode(b"different code").decode())
    with pytest.raises(RuntimeError, match="different code"):
        launcher.install_worker(w, IDENTITY, "source")
    w.workspace.import_.assert_not_called()
    w.jobs.create.assert_not_called()


def test_launch_requires_worker_task_output_and_returns_actual_job_link(monkeypatch):
    monkeypatch.setattr(launcher.uuid, "uuid4", lambda: NS(hex=PROBE_ID))
    w = fake_client(PASS)
    result = launcher.launch_validation(w, IDENTITY, PREPARED, "source", emit=lambda _: None)
    assert result["status"] == "PASS"
    assert result["run_url"] == "https://example.gcp.databricks.com/jobs/123/runs/456"
    w.jobs.get_run_output.assert_called_once_with(run_id=789)
    assert w.jobs.create.call_args.kwargs["run_as"].user_name == IDENTITY


@pytest.mark.parametrize("mutation", [
    lambda r: r.update(probe_id="b" * 32),
    lambda r: r.update(runtime_identity="other@example.com"),
    lambda r: r.update(endpoint_name="projects/other/branches/production/endpoints/primary"),
    lambda r: r["stages"].update(update="FAIL"),
    lambda r: r.update(stages={"insert": "PASS"}),
    lambda r: r["verified_row"].update(revision=1),
    lambda r: r["verified_row"].update(probe_id="b" * 32),
])
def test_mismatched_or_incomplete_pass_is_rejected(monkeypatch, mutation):
    monkeypatch.setattr(launcher.uuid, "uuid4", lambda: NS(hex=PROBE_ID))
    result = copy.deepcopy(PASS)
    mutation(result)
    with pytest.raises(RuntimeError):
        launcher.launch_validation(fake_client(result), IDENTITY, PREPARED, "source", emit=lambda _: None)


def test_failed_job_cannot_be_reported_as_pass(monkeypatch):
    monkeypatch.setattr(launcher.uuid, "uuid4", lambda: NS(hex=PROBE_ID))
    result = launcher.launch_validation(fake_client(PASS, job_success=False), IDENTITY, PREPARED, "source", emit=lambda _: None)
    assert result["status"] == "FAIL"


def test_bootstrap_failure_does_not_claim_lakebase_network_failure(monkeypatch):
    monkeypatch.setattr(launcher.uuid, "uuid4", lambda: NS(hex=PROBE_ID))
    result = launcher.launch_validation(fake_client(None, job_success=False), IDENTITY, PREPARED, "source", emit=lambda _: None)
    assert result["status"] == "FAIL"
    assert result["failed_stage"] == "job_startup_or_dependencies"


def test_structured_worker_failure_survives_job_exception_wrapping():
    failure = {"status": "FAIL", "failed_stage": "tcp_5432", "stages": {"dns": "PASS", "tcp_5432": "FAIL"}}
    output = NS(notebook_output=None, error="RuntimeError: " + launcher.json.dumps(failure),
                error_trace="Traceback...\nRuntimeError: LAKEBASE_PROBE_RESULT=" + json.dumps(failure) + "\n")
    assert launcher.extract_probe_result(output) == failure
