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
