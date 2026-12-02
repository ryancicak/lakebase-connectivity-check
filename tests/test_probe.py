"""Behavioral checks for committed Job-side writes and safe failure reporting."""

import copy
import json
from pathlib import Path
from types import SimpleNamespace
import sys

import psycopg
from psycopg import sql
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from probe import run_probe


IDENTITY = "probe.user@example.com"
PROBE_ID = "7b" * 16
ENDPOINT = "projects/probe-test/branches/production/endpoints/primary"
HOST = "lakebase.example.invalid"
ERROR_DETAIL = "Synthetic SQL failure: password=test-credential-1; private driver detail"


def request():
    return {
        "probe_id": PROBE_ID,
        "compute_mode": "serverless",
        "project_id": "probe-test",
        "endpoint_name": ENDPOINT,
        "expected_identity": IDENTITY,
        "expected_host": HOST,
    }


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = -1
        self.row = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query, params=()):
        # Render actual psycopg Composed/Identifier objects, rather than treating
        # SQL construction as a string implementation detail.
        rendered = query.as_string() if isinstance(query, sql.Composable) else query
        upper = " ".join(rendered.upper().split())
        self.conn.db.events.append(("execute", self.conn.number, upper, params))
        self.rowcount = 0
        if upper == "SELECT CURRENT_USER":
            self.row = (self.conn.db.database_identity,)
        elif upper.startswith("SELECT PG_GET_USERBYID"):
            self.row = None
        elif upper.startswith("CREATE SCHEMA") or upper.startswith("CREATE TABLE"):
            # The real database schema/table persist, but row visibility is the
            # transaction behavior this fake models.
            assert '"lakebase_probe_' in rendered
        elif upper.startswith("INSERT INTO"):
            self.conn.db.maybe_fail("insert")
            probe_id, status, revision = params
            assert probe_id not in self.conn.pending_rows
            self.conn.pending_rows[probe_id] = (status, revision, self.conn.db.database_identity)
            self.rowcount = 1
        elif upper.startswith("UPDATE"):
            self.conn.db.maybe_fail("update")
            status, revision, probe_id = params
            if probe_id in self.conn.pending_rows:
                created_by = self.conn.pending_rows[probe_id][2]
                self.conn.pending_rows[probe_id] = (status, revision, created_by)
                self.rowcount = 1
        elif upper.startswith("SELECT STATUS, REVISION, CREATED_BY"):
            self.row = self.conn.pending_rows.get(params[0])
            if self.row and self.conn.db.read_revision is not None:
                self.row = (self.row[0], self.conn.db.read_revision, self.row[2])
        else:
            raise AssertionError(f"Unexpected query: {rendered}")

    def fetchone(self):
        return self.row


class FakeConnection:
    def __init__(self, db, number):
        self.db = db
        self.number = number
        self.closed = False
        self.pgconn = SimpleNamespace(ssl_in_use=number not in db.tls_disabled)
        # Deliberately provide no conn.info.ssl_in_use: psycopg exposes this on
        # conn.pgconn, and the test should catch regressions to the wrong API.
        self.pending_rows = copy.deepcopy(db.committed_rows)
        self.commits = []

    def cursor(self):
        assert not self.closed
        return FakeCursor(self)

    def commit(self):
        assert not self.closed
        self.db.committed_rows = copy.deepcopy(self.pending_rows)
        self.commits.append(copy.deepcopy(self.pending_rows))
        self.db.events.append(("commit", self.number, copy.deepcopy(self.pending_rows)))

    def close(self):
        self.closed = True
        self.db.events.append(("close", self.number))
        # Uncommitted changes disappear on close, as they would in PostgreSQL.
        self.pending_rows = {}
        if self.db.raise_on_close:
            raise RuntimeError("Synthetic close failure: test-credential-1")


class FakeDatabase:
    def __init__(self, *, fail_stage=None, read_revision=None,
                 tls_disabled=(), database_identity=IDENTITY, raise_on_close=False):
        self.fail_stage = fail_stage
        self.read_revision = read_revision
        self.tls_disabled = set(tls_disabled)
        self.database_identity = database_identity
        self.raise_on_close = raise_on_close
        self.committed_rows = {}
        self.connections = []
        self.connect_kwargs = []
        self.events = []

    def connect(self, **kwargs):
        self.connect_kwargs.append(kwargs)
        conn = FakeConnection(self, len(self.connections) + 1)
        self.connections.append(conn)
        self.events.append(("connect", conn.number))
        return conn

    def maybe_fail(self, stage):
        if self.fail_stage == stage:
            raise psycopg.errors.InsufficientPrivilege(ERROR_DETAIL)


class FakeSocket:
    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


class FakeWorkspace:
    def __init__(self, identity=IDENTITY):
        self.endpoint_calls = []
        self.credential_calls = []
        self.current_user = SimpleNamespace(me=lambda: SimpleNamespace(user_name=identity))
        self.postgres = SimpleNamespace(
            get_endpoint=self.get_endpoint,
            generate_database_credential=self.generate_credential,
        )

    def get_endpoint(self, *, name):
        self.endpoint_calls.append(name)
        return SimpleNamespace(name=name, status=SimpleNamespace(hosts=SimpleNamespace(host=HOST)))

    def generate_credential(self, *, endpoint):
        self.credential_calls.append(endpoint)
        return SimpleNamespace(token=f"test-credential-{len(self.credential_calls)}")


def execute(db=None, workspace=None, open_socket=None):
    db = db or FakeDatabase()
    workspace = workspace or FakeWorkspace()
    result = run_probe(
        workspace, request(), connect=db.connect,
        resolve=lambda *args, **kwargs: [(2, 1, 6, "", ("192.0.2.1", 5432))],
        open_socket=open_socket or (lambda *args, **kwargs: FakeSocket()),
        sleep=lambda _: None,
    )
    return result, db, workspace


def test_pass_requires_separate_commits_and_new_authenticated_read_connection():
    result, db, workspace = execute()

    assert result["status"] == "PASS"
    assert set(result["stages"].values()) == {"PASS"}
    assert result["verified_row"] == {
        "probe_id": PROBE_ID, "status": "UPDATED", "revision": 2, "created_by": IDENTITY,
    }
    assert workspace.credential_calls == [ENDPOINT, ENDPOINT]
    assert len(db.connections) == 2
    first, second = db.connections
    assert len(first.commits) == 3
    assert first.commits[0] == {}
    assert first.commits[1][PROBE_ID] == ("INSERTED", 1, IDENTITY)
    assert first.commits[2][PROBE_ID] == ("UPDATED", 2, IDENTITY)
    assert len(second.commits) == 1
    assert db.events.index(("close", 1)) < db.events.index(("connect", 2))
    assert all(conn.closed for conn in db.connections)
    assert [kwargs["password"] for kwargs in db.connect_kwargs] == ["test-credential-1", "test-credential-2"]
    assert all(kwargs["sslmode"] == "require" and kwargs["connect_timeout"] == 15 for kwargs in db.connect_kwargs)
    assert "test-credential-" not in json.dumps(result)


def test_wrong_job_identity_stops_before_endpoint_authentication_or_sql():
    result, db, workspace = execute(workspace=FakeWorkspace("different@example.com"))

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == "runtime_identity"
    assert result["stages"]["runtime_identity"] == "FAIL"
    assert all(status == "NOT_RUN" for stage, status in result["stages"].items() if stage != "runtime_identity")
    assert workspace.endpoint_calls == []
    assert workspace.credential_calls == []
    assert db.connections == []


def test_tcp_rejection_is_not_mistaken_for_an_authenticated_database_test():
    def reject(*args, **kwargs):
        raise TimeoutError("Synthetic egress timeout")

    result, db, workspace = execute(open_socket=reject)

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == "tcp_5432"
    assert result["stages"]["dns"] == "PASS"
    assert result["stages"]["oauth_credential"] == "NOT_RUN"
    assert result["stages"]["insert"] == "NOT_RUN"
    assert workspace.credential_calls == []
    assert db.connections == []


@pytest.mark.parametrize("stage", ["insert", "update"])
def test_sql_failure_preserves_completed_stages_and_redacts_driver_details(stage):
    result, db, workspace = execute(FakeDatabase(fail_stage=stage))

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == stage
    assert result["error_type"] == "InsufficientPrivilege"
    assert result["sqlstate"] == "42501"
    assert result["stages"]["test_table"] == "PASS"
    assert result["stages"][stage] == "FAIL"
    assert result["stages"]["persisted_read"] == "NOT_RUN"
    assert len(workspace.credential_calls) == 1
    assert len(db.connections) == 1 and db.connections[0].closed
    if stage == "insert":
        assert result["stages"]["update"] == "NOT_RUN"
        assert db.committed_rows == {}
    else:
        assert result["stages"]["insert"] == "PASS"
        assert db.committed_rows[PROBE_ID] == ("INSERTED", 1, IDENTITY)
    serialized = json.dumps(result)
    assert ERROR_DETAIL not in serialized
    assert "test-credential-" not in serialized
    assert "private driver detail" not in serialized


def test_wrong_readback_revision_cannot_pass_after_successful_writes():
    result, db, workspace = execute(FakeDatabase(read_revision=1))

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == "persisted_read"
    assert result["stages"]["insert"] == result["stages"]["update"] == "PASS"
    assert result["stages"]["persisted_read"] == "FAIL"
    assert "verified_row" not in result
    assert len(db.connections) == len(workspace.credential_calls) == 2


@pytest.mark.parametrize("connection_number,failed_stage", [(1, "tls"), (2, "persisted_read")])
def test_each_sql_connection_requires_negotiated_tls(connection_number, failed_stage):
    result, db, workspace = execute(FakeDatabase(tls_disabled={connection_number}))

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == failed_stage
    assert len(db.connections) == connection_number
    assert all(conn.closed for conn in db.connections)
    if connection_number == 1:
        assert not any(event[0] == "execute" for event in db.events)
        assert result["stages"]["test_table"] == "NOT_RUN"
    else:
        assert result["stages"]["insert"] == result["stages"]["update"] == "PASS"


def test_cleanup_failure_does_not_replace_a_structured_sql_failure():
    result, db, workspace = execute(FakeDatabase(fail_stage="update", raise_on_close=True))

    assert result["status"] == "FAIL"
    assert result["failed_stage"] == "update"
    assert result["error_type"] == "InsufficientPrivilege"
    assert db.connections[0].closed
    assert "test-credential-" not in json.dumps(result)
