# Databricks notebook source

# MAGIC %md
# MAGIC # Lakebase read/write probe
# MAGIC
# MAGIC Generated worker for the Lakebase Connectivity Check. Run the launcher notebook to supply its parameters.

# COMMAND ----------

# MAGIC %pip install "databricks-sdk>=0.81.0" "psycopg[binary]>=3.0" --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

"""The SQL probe executed exclusively inside the Databricks Job task.

Modification notice: added on 2026-12-01; generalized on 2026-12-02. OAuth/TLS connection shape
follows Ryan Cicak's Lakebase Workshop, commit 2dfa8e7496ba4952ce15f3fa124ecd856a1e7a6b.
"""

import hashlib
import re
import socket
import time

import psycopg
from psycopg import sql


PROBE_RESULT_MARKER = "LAKEBASE_PROBE_RESULT="
PROBE_STAGES = (
    "runtime_identity", "endpoint_lookup", "dns", "tcp_5432", "oauth_credential",
    "postgres_connection", "tls", "database_identity", "test_table", "insert",
    "update", "persisted_read",
)

STAGE_GUIDANCE = {
    "runtime_identity": "The Job must run as the same Databricks user who launched the notebook.",
    "endpoint_lookup": "Check access to the exact Lakebase production/primary endpoint.",
    "dns": "Check DNS resolution of the reported Lakebase hostname from this compute.",
    "tcp_5432": "Check this compute's egress policy and network path to the Lakebase host on TCP 5432.",
    "oauth_credential": "Check this Job identity's permission to generate a Lakebase database credential.",
    "postgres_connection": "Check the PostgreSQL network/TLS path and OAuth database role for the Job identity.",
    "tls": "The PostgreSQL connection must negotiate TLS using sslmode=require.",
    "database_identity": "The OAuth PostgreSQL role must match the Job's Databricks user.",
    "test_table": "The user needs CREATE on the database and ownership of its dedicated probe schema.",
    "insert": "Check INSERT privileges, transaction errors, and the dedicated probe table.",
    "update": "Check UPDATE privileges, transaction errors, and the dedicated probe table.",
    "persisted_read": "A fresh connection must read back the committed updated row.",
}


def run_probe(w, request, *, connect=psycopg.connect, resolve=socket.getaddrinfo,
              open_socket=socket.create_connection, sleep=time.sleep):
    """Return a credential-free result; each failed stage leaves later stages unrun."""
    result = {
        "status": "FAIL", "probe_id": request["probe_id"],
        "compute_mode": request["compute_mode"], "endpoint_name": request["endpoint_name"],
        "project_id": request["project_id"], "database": "databricks_postgres",
        "stages": {name: "NOT_RUN" for name in PROBE_STAGES},
    }
    stage = "runtime_identity"
    conn = None

    def passed(name):
        result["stages"][name] = "PASS"

    try:
        if not re.fullmatch(r"[0-9a-f]{32}", request["probe_id"]):
            raise ValueError("Invalid probe ID")
        expected_endpoint = f"projects/{request['project_id']}/branches/production/endpoints/primary"
        if request["endpoint_name"] != expected_endpoint:
            raise ValueError("Unexpected endpoint")
        identity = w.current_user.me().user_name
        result["runtime_identity"] = identity
        if not identity or identity.casefold() != request["expected_identity"].casefold():
            raise ValueError("Unexpected runtime identity")
        schema = "lakebase_probe_" + hashlib.sha256(identity.casefold().encode()).hexdigest()[:16]
        result["table"] = f"{schema}.connectivity_probe"
        passed(stage)

        stage = "endpoint_lookup"
        endpoint = w.postgres.get_endpoint(name=request["endpoint_name"])
        if endpoint.name != request["endpoint_name"]:
            raise ValueError("Unexpected endpoint response")
        host = endpoint.status.hosts.host
        if not host or host != request["expected_host"]:
            raise ValueError("Endpoint hostname changed; rerun the launcher")
        result["host"] = host
        passed(stage)

        stage = "dns"
        if not resolve(host, 5432, type=socket.SOCK_STREAM):
            raise OSError("No DNS addresses")
        passed(stage)
        stage = "tcp_5432"
        with open_socket((host, 5432), timeout=10):
            pass
        passed(stage)

        def fresh_connection():
            # Credentials are minted by this Job's own SDK identity and stay in memory.
            nonlocal stage
            for attempt in range(3):
                stage = "oauth_credential"
                credential = w.postgres.generate_database_credential(endpoint=request["endpoint_name"])
                if not getattr(credential, "token", None):
                    raise ValueError("Empty credential")
                passed(stage)
                stage = "postgres_connection"
                try:
                    return connect(
                        host=host, dbname="databricks_postgres", user=identity,
                        password=credential.token, sslmode="require", connect_timeout=15,
                        application_name="lakebase-connectivity-probe",
                        options="-c statement_timeout=15000 -c lock_timeout=5000",
                    )
                except psycopg.OperationalError as exc:
                    # Authentication/permission failures will not improve with a wake-up retry.
                    if (getattr(exc, "sqlstate", None) or "").startswith(("28", "42")) or attempt == 2:
                        raise
                    sleep(3)

        conn = fresh_connection()
        passed("postgres_connection")
        stage = "tls"
        if not conn.pgconn.ssl_in_use:
            raise ValueError("TLS was not negotiated")
        passed(stage)
        stage = "database_identity"
        with conn.cursor() as cur:
            cur.execute("SELECT current_user")
            role = cur.fetchone()[0]
        result["database_identity"] = role
        if role.casefold() != identity.casefold():
            raise ValueError("Unexpected PostgreSQL role")
        passed(stage)

        table = sql.Identifier(schema, "connectivity_probe")
        stage = "test_table"
        with conn.cursor() as cur:
            cur.execute("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = %s", (schema,))
            existing = cur.fetchone()
            if existing and existing[0] != role:
                raise ValueError("Probe schema is owned by another role")
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
            cur.execute(sql.SQL("""CREATE TABLE IF NOT EXISTS {} (
                probe_id TEXT PRIMARY KEY, status TEXT NOT NULL, revision INTEGER NOT NULL,
                created_by TEXT NOT NULL DEFAULT current_user,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
            )""").format(table))
        conn.commit()
        passed(stage)

        stage = "insert"
        with conn.cursor() as cur:
            cur.execute(sql.SQL("INSERT INTO {} (probe_id, status, revision) VALUES (%s, %s, %s)").format(table),
                        (request["probe_id"], "INSERTED", 1))
            if cur.rowcount != 1:
                raise ValueError("Expected one inserted row")
        conn.commit()
        passed(stage)

        stage = "update"
        with conn.cursor() as cur:
            cur.execute(sql.SQL("UPDATE {} SET status = %s, revision = %s, updated_at = current_timestamp WHERE probe_id = %s").format(table),
                        ("UPDATED", 2, request["probe_id"]))
            if cur.rowcount != 1:
                raise ValueError("Expected one updated row")
        conn.commit()
        passed(stage)
        conn.close()
        conn = None

        stage = "persisted_read"
        conn = fresh_connection()
        stage = "persisted_read"
        if not conn.pgconn.ssl_in_use:
            raise ValueError("Read connection did not negotiate TLS")
        with conn.cursor() as cur:
            cur.execute(sql.SQL("SELECT status, revision, created_by FROM {} WHERE probe_id = %s").format(table),
                        (request["probe_id"],))
            row = cur.fetchone()
        if row != ("UPDATED", 2, role):
            raise ValueError("Committed update was not read back correctly")
        conn.commit()
        result["verified_row"] = {"probe_id": request["probe_id"], "status": row[0], "revision": row[1], "created_by": row[2]}
        passed(stage)
        result["status"] = "PASS"
    except Exception as exc:
        result["stages"][stage] = "FAIL"
        result["failed_stage"] = stage
        result["error_type"] = type(exc).__name__
        if getattr(exc, "sqlstate", None):
            result["sqlstate"] = exc.sqlstate
        result["guidance"] = STAGE_GUIDANCE[stage]
        # Raw exception strings/tracebacks can contain connection parameters.
        # The caller receives only the safe stage, exception type and SQLSTATE.
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return result

# COMMAND ----------

import json
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("probe_request", "")
request = json.loads(dbutils.widgets.get("probe_request"))
probe_result = run_probe(WorkspaceClient(), request)
print(json.dumps(probe_result, indent=2))
if probe_result["status"] != "PASS":
    raise RuntimeError(PROBE_RESULT_MARKER + json.dumps(probe_result, separators=(",", ":"))) from None
dbutils.notebook.exit(json.dumps(probe_result, separators=(",", ":")))
