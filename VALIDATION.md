# Validation

The exact public `.ipynb` passed live serverless validation on AWS `us-west-2` and GCP `us-west1` on December 2, 2026. Both launchers and their separate workers finished successfully on the first attempt, with all 12 worker stages passing per cloud.

## Public artifact validation

| Cloud | Region | Project creation | Worker stages | Fresh-connection readback |
| --- | --- | --- | --- | --- |
| AWS | `us-west-2` | PASS | 12/12 PASS | `UPDATED`, revision `2` |
| GCP | `us-west1` | PASS | 12/12 PASS | `UPDATED`, revision `2` |

Each worker authenticated as the expected runtime/database user, connected with TLS, committed an INSERT, committed a separate UPDATE, and verified its unique row using a new authenticated PostgreSQL connection. Actual parent and child Job configurations selected serverless compute, explicit user identity, and no schedule. Both tests created the generic dedicated probe project without changes to existing application resources.

The tested notebook's SHA-256 is:

```text
53ca33f96441ee47533c5a81c36d102b71a9e600143f3d48ec24ca0beb2a722b
```

The equivalent source-format notebook's SHA-256 is:

```text
453c0d47977e78215640091e0d411d3296ec1ba96cab8565824feb69dc9ee6b2
```

The public files remained byte-identical before and after both tests. Both workspace exports matched all 15 local cell types and sources after newline normalization; notebook metadata is excluded from that comparison. An independent review correlated parent output with direct child output and checked identities, stages, configurations, and persisted rows.

Earlier live tests of the same flow on December 1 also covered blank-ID project reuse and explicit existing-project selection. These reused the same project and worker, created distinct probe rows, and left project/endpoint specifications unchanged.

## Offline checks

The offline suite uses synthetic example identities, hosts, and IDs. It covers:

- Exact project/branch/endpoint matching, creation payloads, ownership, concurrent creation, and bounded polling.
- Existing-project selection without creation or configuration changes.
- Serverless Job configuration, content-addressed worker integrity, and result correlation.
- Identity, TLS, transaction failures, and committed readback over a new connection.
- Generated notebook parsing, embedded worker consistency, and preservation of the runtime's protobuf version.

All 70 offline tests passed, including a fresh Python 3.13 environment with `databricks-sdk==0.171.0`, `psycopg==3.3.9`, and `pytest==9.2.0`. Run `python -m pytest -q tests`. CI checks Python 3.11 and 3.13 and requires no workspace credentials.

## Scope

Successful runs establish connectivity for the tested users, projects, and serverless compute paths. They do not establish connectivity through another workspace's network policy, classic-compute connectivity, production service-principal permissions, or workload throughput. This is a small synthetic connectivity check, not a performance benchmark.

This repository contains source, documentation, and synthetic test fixtures. Workspace-specific run outputs, resource metadata, credentials, and local validation evidence are excluded.
