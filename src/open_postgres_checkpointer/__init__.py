"""A LangGraph Postgres checkpointer that stores changed values as small patches on `langgraph-checkpoint-postgres` tables."""

from __future__ import annotations

import importlib
import logging
from typing import TYPE_CHECKING, Any

from open_postgres_checkpointer.__version__ import __version__

if TYPE_CHECKING:
    from open_postgres_checkpointer._connection import open_pool
    from open_postgres_checkpointer._errors import (
        CheckpointerError,
        MigrationError,
        PatchError,
        PoolConfigError,
        ThreadConflictError,
    )
    from open_postgres_checkpointer._patch import DEFAULT_PATCH_CONFIG, PatchConfig
    from open_postgres_checkpointer.aio import (
        AsyncOpenPostgresCheckpointer,
        SaverStats,
        SweepReport,
    )
    from open_postgres_checkpointer.listing import (
        ThreadInfo,
        alist_threads,
        list_threads,
    )
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

# A library adds no output of its own; the application configures logging.
logging.getLogger(__name__).addHandler(logging.NullHandler())

# Now, not with the first export: psycopg's modules import each other, and two threads that
# ask for different exports first, at once, would enter that circle at two ends. One of them
# then gets an ImportError.
importlib.import_module("psycopg")

# Lazy top-level exports keep lightweight subcommands (e.g. `opc-rehydrate`) from
# eagerly importing `langgraph.checkpoint.base` and `langchain_core`.
_EXPORTS: dict[str, str] = {
    "AsyncOpenPostgresCheckpointer": "aio",
    "CheckpointerError": "_errors",
    "DEFAULT_PATCH_CONFIG": "_patch",
    "MigrationError": "_errors",
    "OpenPostgresCheckpointer": "sync",
    "PatchConfig": "_patch",
    "PatchError": "_errors",
    "PoolConfigError": "_errors",
    "SaverStats": "aio",
    "SweepReport": "aio",
    "ThreadConflictError": "_errors",
    "ThreadInfo": "listing",
    "alist_threads": "listing",
    "list_threads": "listing",
    "open_pool": "_connection",
}

__all__ = [
    "DEFAULT_PATCH_CONFIG",
    "AsyncOpenPostgresCheckpointer",
    "CheckpointerError",
    "MigrationError",
    "OpenPostgresCheckpointer",
    "PatchConfig",
    "PatchError",
    "PoolConfigError",
    "SaverStats",
    "SweepReport",
    "ThreadConflictError",
    "ThreadInfo",
    "__version__",
    "alist_threads",
    "list_threads",
    "open_pool",
]


def __getattr__(name: str) -> Any:
    module = _EXPORTS.get(name)
    if module is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    value = getattr(importlib.import_module(f"{__name__}.{module}"), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
