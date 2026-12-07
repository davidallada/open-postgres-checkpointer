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

# Lazy top-level exports keep lightweight subcommands (e.g. `opc-rehydrate`) from
# eagerly importing `langgraph.checkpoint.base` and `langchain_core`.
_EXPORTS: dict[str, tuple[str, str]] = {
    "AsyncOpenPostgresCheckpointer": (
        "open_postgres_checkpointer.aio",
        "AsyncOpenPostgresCheckpointer",
    ),
    "CheckpointerError": ("open_postgres_checkpointer._errors", "CheckpointerError"),
    "DEFAULT_PATCH_CONFIG": (
        "open_postgres_checkpointer._patch",
        "DEFAULT_PATCH_CONFIG",
    ),
    "MigrationError": ("open_postgres_checkpointer._errors", "MigrationError"),
    "OpenPostgresCheckpointer": (
        "open_postgres_checkpointer.sync",
        "OpenPostgresCheckpointer",
    ),
    "PatchConfig": ("open_postgres_checkpointer._patch", "PatchConfig"),
    "PatchError": ("open_postgres_checkpointer._errors", "PatchError"),
    "PoolConfigError": ("open_postgres_checkpointer._errors", "PoolConfigError"),
    "SweepReport": ("open_postgres_checkpointer.aio", "SweepReport"),
    "ThreadConflictError": (
        "open_postgres_checkpointer._errors",
        "ThreadConflictError",
    ),
    "ThreadInfo": ("open_postgres_checkpointer.listing", "ThreadInfo"),
    "alist_threads": ("open_postgres_checkpointer.listing", "alist_threads"),
    "list_threads": ("open_postgres_checkpointer.listing", "list_threads"),
    "open_pool": ("open_postgres_checkpointer._connection", "open_pool"),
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
    "SweepReport",
    "ThreadConflictError",
    "ThreadInfo",
    "__version__",
    "alist_threads",
    "list_threads",
    "open_pool",
]


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attr_name = target
    value = getattr(importlib.import_module(module_name), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
