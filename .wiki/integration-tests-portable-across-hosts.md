---
type: convention
title: Integration tests must not encode one host's facts
description: Tests and benchmarks run in the dev container, on CI runners and on a PG 15-18 matrix, so never hardcode a PG version, 127.0.0.1, a bridge IP, a bind mount or a wall-clock bound.
tags: [testing, ci, testcontainers, benchmarks, portability]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-11-22T18:11:08Z, commit: fda8dcad99f7}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:45:17Z, commit: c10cfc9e06e1}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:16Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: tests/integration/test_server_facts.py, title: "Assert the server the matrix asked for, not the fixture's default"}
  - {id: s2, resource: tests/integration/conftest.py, title: Resolve container URL via get_connection_url()}
  - {id: s3, resource: benchmarks/_server.py, title: Resolve benchmark server via DATABASE_URI or testcontainer}
  - {id: s4, resource: just test-int in the dev container on Docker Desktop, title: Docker Desktop bridge gateway refuses published ports; TESTCONTAINERS_HOST_OVERRIDE fixes the run}
---

# Integration tests must not encode one host's facts

## Rule

- **Postgres version:** assert against `OPC_POSTGRES_VERSION` (the server the matrix asked for),
  else any supported major (15+) — never `startswith("16")`, which only restates the fixture
  default[^s1].
- **Latency:** no wall-clock assertion in the PR gate. Gate on correctness; make a timing bound
  opt-in through an environment variable, and express cost claims as round-trip counts or buffers,
  which are host-independent.
- **Addresses:** reach containers with `get_connection_url()` / `get_container_host_ip()`, never
  `127.0.0.1` or a Docker bridge IP[^s2][^s3]. Benchmarks resolve servers via `benchmarks/_server.py`
  (`DATABASE_URI`, else a throwaway testcontainer). On Docker Desktop, run the suite with
  `TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal` set in the environment[^s4].
- **Container config:** configure sidecars (a pooler, say) through the image's env passthrough, not
  file or directory bind mounts.

## Why

Each rule prevents host-specific CI failures unrelated to the code. Hardcoded `"16"` assertions
break the `pg-version-matrix` run on 15, 17, and 18[^s1]. Wall-clock bounds pass locally and fail on
slower CI runners. Inside the dev container, testcontainers resolves the Docker host to the bridge
gateway, so `127.0.0.1` refuses connections; on Docker Desktop that gateway refuses published ports
too until `TESTCONTAINERS_HOST_OVERRIDE=host.docker.internal` is set[^s4]. Rootless dockerd on CI
runners rejects single-file and single-directory bind mounts.

## Example

`tests/integration/test_server_facts.py` asserts the server version starts with
`OPC_POSTGRES_VERSION` only when a version was requested, and otherwise accepts any server
`>= 150000`; `conftest.py`'s `postgres_uri` fixture returns `get_connection_url(driver=None)` of the session container.

## Verify

- `tests/integration/test_server_facts.py` :: `os.environ.get("OPC_POSTGRES_VERSION", "")`
- `tests/integration/conftest.py` :: `postgres_container.get_connection_url(driver=None)`
- `tests/integration/conftest.py` :: `PostgresContainer(f"postgres:{version}")`
- `benchmarks/_server.py` :: `os.environ.get("DATABASE_URI")`
