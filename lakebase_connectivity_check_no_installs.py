# Databricks notebook source
# MAGIC %md
# MAGIC # Lakebase connectivity check (no package installs)
# MAGIC
# MAGIC Checks that this compute can reach a Lakebase Autoscaling endpoint on port 5432, log in with an OAuth database credential, and write and read a row. It uses the Python standard library and the Databricks SDK already available in the runtime. It does not install packages or contact PyPI.
# MAGIC
# MAGIC **How to run**
# MAGIC 1. Import this file into a workspace folder (Workspace > your folder > Import).
# MAGIC 2. Attach the notebook to **Serverless** compute.
# MAGIC 3. Click **Run all** once. It creates the widgets at the top and stops with a message asking for `project_id`.
# MAGIC 4. Enter `project_id` (required). Change `branch_id` (default `production`) and `endpoint_id` (default `primary`) only if the project uses other names.
# MAGIC 5. Click **Run all** again. The check cell prints a stage-by-stage result and a JSON line. Please send back the JSON from that run.
# MAGIC
# MAGIC The notebook finishes normally even when a stage fails, so a job run shows Succeeded either way: read `Overall` and `status` in the output. To run it as a job, set a `project_id` task parameter.
# MAGIC
# MAGIC Run the notebook on the compute you want to diagnose. To check a serverless Job rather than interactive compute, import this file as a serverless notebook task.
# MAGIC
# MAGIC **What it touches**
# MAGIC - Workspace API: reads the current identity (`/api/2.0/preview/scim/v2/Me`) and the endpoint, then requests a database credential for that identity (the token expires after one hour).
# MAGIC - Lakebase: a TCP check on port 5432, then one login as that identity to database `databricks_postgres`. The write test uses a temporary table, which Postgres drops when the session ends, so no tables or rows persist. Connecting wakes the compute if it was suspended. Remove the notebook, and any job you create for it, when you're done.
# MAGIC
# MAGIC **Before you run it:** the identity running the notebook needs access to the project and a Postgres role on the branch. The project's creator has both.
# MAGIC
# MAGIC **Stages:** `identity`, `endpoint_lookup`, `dns`, `tcp_5432`, `ssl_request`, `tls`, `credential`, `pg_login`, `query`, `write_read`. A failed stage stops the later ones; its `hint` says where to look.

# COMMAND ----------

dbutils.widgets.text("project_id", "")
dbutils.widgets.text("branch_id", "production")
dbutils.widgets.text("endpoint_id", "primary")
if not dbutils.widgets.get("project_id").strip():
    print("Enter project_id in the widget at the top of the notebook, then click Run all again.")
    dbutils.notebook.exit('{"status": "NOT RUN", "reason": "project_id is empty"}')

# COMMAND ----------

import base64, hashlib, hmac, ipaddress, json, os, socket, ssl, struct, time

PROJECT = dbutils.widgets.get("project_id").strip()
BRANCH = dbutils.widgets.get("branch_id").strip() or "production"
ENDPOINT_ID = dbutils.widgets.get("endpoint_id").strip() or "primary"
DB = "databricks_postgres"
PORT = 5432

res = {"check": "lakebase-connectivity-no-installs", "version": "2026-12-11",
       "runtime": os.environ.get("DATABRICKS_RUNTIME_VERSION", ""),
       "stages": {}, "detail": {}}
state = {}

HINTS = {
    "identity": "Check that the runtime includes the Databricks SDK and that it can authenticate as the notebook execution identity.",
    "endpoint_lookup": "Check project_id, branch_id, and endpoint_id (in the Lakebase App: the project, then the branch's Computes tab), and that this identity has access to the project.",
    "dns": "The endpoint hostname didn't resolve. On classic compute, check the VPC's Cloud DNS zones for database.<region>.gcp.databricks.com.",
    "tcp_5432": "No TCP connection on 5432. On classic compute, check egress firewall rules and the route to the Lakebase endpoint. On serverless, check system.access.outbound_network for a denial.",
    "ssl_request": "The connection on port 5432 closed, timed out, or declined the Postgres TLS request (answered N).",
    "tls": "TLS to the endpoint failed. Check for a proxy or TLS inspection on the path.",
    "credential": "Couldn't get a database credential. Check that the project is in this workspace and that this identity has access to it.",
    "pg_login": "Postgres refused the login. Check the message: a missing role means the identity needs a Postgres role on the branch; 'External authorization failed' points to the ingress path and workspace access settings.",
    "query": "Logged in, but a simple query failed.",
    "write_read": "Logged in, but the temporary-table write or read failed. Check the role's privileges on databricks_postgres.",
}

def stage(name, fn):
    t = time.time()
    try:
        out = fn()
        res["stages"][name] = "PASS"
        if out is not None:
            res["detail"][name] = out
        return out
    except Exception as e:
        res["stages"][name] = "FAIL"
        res["detail"][name] = f"{type(e).__name__}: {e}"[:800]
        res["hint"] = HINTS.get(name, "")
        raise
    finally:
        res["detail"][name + "_ms"] = int((time.time() - t) * 1000)

def api(method, path, body=None):
    if "api_client" not in state:
        from databricks.sdk import WorkspaceClient

        state["api_client"] = WorkspaceClient().api_client
    return state["api_client"].do(method, path, body=body)

def identity():
    me = api("GET", "/api/2.0/preview/scim/v2/Me")
    state["user"] = me["userName"]
    return {"user": me["userName"]}

def endpoint_lookup():
    if not PROJECT:
        raise ValueError("project_id widget is empty")
    name = f"projects/{PROJECT}/branches/{BRANCH}/endpoints/{ENDPOINT_ID}"
    ep = api("GET", f"/api/2.0/postgres/{name}")
    hosts = ep.get("status", {}).get("hosts", {})
    state["endpoint"], state["host"] = ep["name"], hosts["host"]
    return {"endpoint": ep["name"], "host": hosts["host"], "pooled_host": hosts.get("read_write_pooled_host"),
            "state": ep.get("status", {}).get("current_state"), "type": ep.get("status", {}).get("endpoint_type")}

def dns():
    ips = sorted({i[4][0] for i in socket.getaddrinfo(state["host"], PORT, proto=socket.IPPROTO_TCP)})
    return {"ips": ips, "private": [ipaddress.ip_address(i).is_private for i in ips]}

def tcp():
    s = socket.create_connection((state["host"], PORT), timeout=10)
    peer = s.getpeername()[0]
    s.close()
    return {"peer": peer}

def recv_exact(sock, n):
    b = b""
    while len(b) < n:
        c = sock.recv(n - len(b))
        if not c:
            raise ConnectionError("connection closed by the server")
        b += c
    return b

def read_msg(sock):
    t = recv_exact(sock, 1)
    ln = struct.unpack("!I", recv_exact(sock, 4))[0]
    return t, recv_exact(sock, ln - 4)

def err_fields(body):
    out = {}
    for part in body.split(b"\x00"):
        if part:
            out[chr(part[0])] = part[1:].decode(errors="replace")
    return {k: out[k] for k in ("S", "C", "M") if k in out}

def ssl_request():
    s = socket.create_connection((state["host"], PORT), timeout=10)
    state["raw"] = s
    s.settimeout(30)
    s.sendall(struct.pack("!II", 8, 80877103))
    r = recv_exact(s, 1)
    if r != b"S":
        raise RuntimeError(f"server answered {r!r} to the Postgres SSLRequest")
    return "S"

def tls():
    t = ssl.create_default_context().wrap_socket(state["raw"], server_hostname=state["host"])
    state["tls"] = t
    sans = [v for k, v in t.getpeercert().get("subjectAltName", []) if k == "DNS"][:5]
    return {"version": t.version(), "san": sans}

def credential():
    r = api("POST", "/api/2.0/postgres/credentials", {"endpoint": state["endpoint"]})
    state["token"] = r["token"]
    return {"expire_time": r.get("expire_time")}

def scram(sock, password, mechs):
    if "SCRAM-SHA-256" not in mechs:
        raise RuntimeError(f"server offered {mechs}, no SCRAM-SHA-256")
    nonce = base64.b64encode(os.urandom(18)).decode()
    first_bare = f"n=,r={nonce}"
    first = "n,," + first_bare
    payload = b"SCRAM-SHA-256\x00" + struct.pack("!I", len(first)) + first.encode()
    sock.sendall(b"p" + struct.pack("!I", len(payload) + 4) + payload)
    server_first = scram_reply(sock, 11).decode()
    a = dict(x.split("=", 1) for x in server_first.split(","))
    nonce_from_server = a["r"]
    iterations = int(a["i"])
    if not nonce_from_server.startswith(nonce) or nonce_from_server == nonce or not 1 <= iterations <= 1_000_000:
        raise RuntimeError("Invalid SCRAM server nonce or iteration count")
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), base64.b64decode(a["s"], validate=True), iterations)
    ck = hmac.new(salted, b"Client Key", "sha256").digest()
    final_wo = f"c=biws,r={a['r']}"
    auth_message = f"{first_bare},{server_first},{final_wo}".encode()
    sig = hmac.new(hashlib.sha256(ck).digest(), auth_message, "sha256").digest()
    final = f"{final_wo},p={base64.b64encode(bytes(x ^ y for x, y in zip(ck, sig))).decode()}".encode()
    sock.sendall(b"p" + struct.pack("!I", len(final) + 4) + final)
    server_key = hmac.new(salted, b"Server Key", "sha256").digest()
    signature = hmac.new(server_key, auth_message, "sha256").digest()
    if not hmac.compare_digest(scram_reply(sock, 12), b"v=" + base64.b64encode(signature)):
        raise RuntimeError("Postgres SCRAM server proof did not match")


def scram_reply(sock, code):
    kind, body = read_msg(sock)
    if kind == b"E":
        raise RuntimeError(err_fields(body))
    if kind != b"R" or body[:4] != struct.pack("!I", code):
        raise RuntimeError(f"Expected Postgres SCRAM authentication response {code}")
    return body[4:]

def pg_login():
    sock = state["tls"]
    params = b"".join(k.encode() + b"\x00" + v.encode() + b"\x00" for k, v in
                      (("user", state["user"]), ("database", DB), ("application_name", "lakebase-connectivity-check"))) + b"\x00"
    sock.sendall(struct.pack("!II", len(params) + 8, 196608) + params)
    method = None
    while True:
        t, body = read_msg(sock)
        if t == b"E":
            raise RuntimeError(err_fields(body))
        if t == b"R":
            code = struct.unpack("!I", body[:4])[0]
            if code == 3:
                method = "cleartext (OAuth token over TLS)"
                pw = state["token"].encode() + b"\x00"
                sock.sendall(b"p" + struct.pack("!I", len(pw) + 4) + pw)
            elif code == 10:
                method = "scram-sha-256"
                scram(sock, state["token"], [m.decode() for m in body[4:].split(b"\x00") if m])
            elif code != 0:
                raise RuntimeError(f"unsupported authentication request {code}")
        elif t == b"Z":
            return {"auth": method}

def query(sql_text):
    sock = state["tls"]
    q = sql_text.encode() + b"\x00"
    sock.sendall(b"Q" + struct.pack("!I", len(q) + 4) + q)
    rows, err = [], None
    while True:
        t, body = read_msg(sock)
        if t == b"D":
            n, i, row = struct.unpack("!H", body[:2])[0], 2, []
            for _ in range(n):
                ln = struct.unpack("!i", body[i:i + 4])[0]
                i += 4
                row.append(None if ln < 0 else body[i:i + ln].decode())
                i += max(ln, 0)
            rows.append(row)
        elif t == b"E":
            err = err_fields(body)
        elif t == b"Z":
            if err:
                raise RuntimeError(err)
            return rows

ORDER = ["identity", "endpoint_lookup", "dns", "tcp_5432", "ssl_request", "tls", "credential", "pg_login", "query", "write_read"]
try:
    stage("identity", identity)
    stage("endpoint_lookup", endpoint_lookup)
    res["host"] = state["host"]
    stage("dns", dns)
    stage("tcp_5432", tcp)
    stage("ssl_request", ssl_request)
    stage("tls", tls)
    stage("credential", credential)
    stage("pg_login", pg_login)
    stage("query", lambda: dict(zip(["current_user", "server_version", "server_addr"],
                                    query("select current_user, current_setting('server_version'), inet_server_addr()::text")[0])))
    rid = os.urandom(8).hex()
    def verify_write_read():
        rows = query(
            "create temp table connectivity_check(id text primary key, status text); "
            f"insert into connectivity_check(id, status) values ('{rid}', 'INSERTED'); "
            f"update connectivity_check set status = 'UPDATED' where id = '{rid}'; "
            f"select id, status from connectivity_check where id = '{rid}'"
        )
        if rows != [[rid, "UPDATED"]]:
            raise RuntimeError("The temporary row did not match the expected updated value")
        return rows[0]

    stage("write_read", verify_write_read)
    res["status"] = "PASS"
except Exception:
    res["status"] = "FAIL"
    res["failed_stage"] = next((k for k in ORDER if res["stages"].get(k) == "FAIL"), "unknown")
finally:
    try:
        if state.get("tls"):
            state["tls"].close()
        elif state.get("raw"):
            state["raw"].close()
    except Exception:
        pass
for k in ORDER:
    res["stages"].setdefault(k, "NOT RUN")

print(f"Overall: {res['status']}" + (f"  (failed at {res['failed_stage']})" if res["status"] == "FAIL" else ""))
for k in ORDER:
    d = res["detail"].get(k)
    print(f"  {k:<16} {res['stages'][k]:<8} {json.dumps(d) if d is not None else ''}")
if res.get("hint"):
    print("\nHint:", res["hint"])
print("\nJSON to send back:\n" + json.dumps(res))

# COMMAND ----------

dbutils.notebook.exit(json.dumps(res))
