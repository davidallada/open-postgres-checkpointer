"""One way for a benchmark harness to get a PostgreSQL server.

1. ``DATABASE_URI`` from the environment, to point the suite at your own server;
2. otherwise a throwaway ``postgres:<version>`` testcontainer (``OPC_POSTGRES_VERSION``,
   default 16, the same variable ``tests/integration/conftest.py`` reads), started once
   per process and stopped at exit. ``OPC_POSTGRES_MAX_CONNECTIONS`` raises its
   ``max_connections``, which ``run_all.py --jobs`` sets for harnesses sharing it.
"""

from __future__ import annotations

import atexit
import contextlib
import os
from typing import Any

DEFAULT_POSTGRES_VERSION = "16"
MAX_CONNECTIONS_ENV = "OPC_POSTGRES_MAX_CONNECTIONS"

_container: Any = None
_container_digest: str = "n/a (external server)"


def postgres_image() -> str:
    version = os.environ.get("OPC_POSTGRES_VERSION", DEFAULT_POSTGRES_VERSION)
    return f"postgres:{version}"


def _digest_of(container: Any, image: str) -> str:
    """``repo@sha256:...`` for the running image, or a labelled fallback."""
    try:
        wrapped = container.get_wrapped_container()
        digests = wrapped.image.attrs.get("RepoDigests") or []
    except Exception:  # a missing digest must never fail a benchmark
        return f"{image} (digest unavailable)"
    if digests:
        return str(digests[0])
    return f"{image} (no repo digest)"


def _stop_container() -> None:
    global _container
    if _container is not None:
        container, _container = _container, None
        # Teardown must never mask a benchmark's own result.
        with contextlib.suppress(Exception):
            container.stop()


def _start_container() -> Any:
    """Start the process-wide throwaway server, once, and stop it at exit."""
    global _container, _container_digest
    if _container is not None:
        return _container

    # The top-level `testcontainers.postgres` module is deprecated; the community
    # package is the supported path (same import as tests/integration/conftest.py).
    from testcontainers.community.postgres import PostgresContainer

    image = postgres_image()
    # Docker's 64 MB /dev/shm made a parallel hash at 100,000 threads (list_index)
    # fail with DiskFull; a server outside a container has no such cap.
    container = PostgresContainer(image).with_kwargs(shm_size="1g")
    max_connections = os.environ.get(MAX_CONNECTIONS_ENV)
    if max_connections:
        # The image's entrypoint hands arguments starting with "-" to postgres.
        container = container.with_command(f"-c max_connections={int(max_connections)}")
    container.start()
    atexit.register(_stop_container)
    _container = container
    _container_digest = _digest_of(container, image)
    return container


def image_digest() -> str:
    """The digest of the server in use, or a note that it is external."""
    return _container_digest


def database_uri() -> str:
    """``DATABASE_URI``, else the throwaway container's URL."""
    from_env = os.environ.get("DATABASE_URI")
    if from_env:
        return from_env
    return str(_start_container().get_connection_url(driver=None))
