"""Opt-in extended operations beyond the `BaseCheckpointSaver` contract.

All functions here take an existing
[`AsyncOpenPostgresCheckpointer`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer]
or [`OpenPostgresCheckpointer`][open_postgres_checkpointer.OpenPostgresCheckpointer] and
run on the saver's existing tables and indexes with no additional schema changes
([ADR-0044](adr/0044-ext-module.md)).
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from open_postgres_checkpointer.ext.fork import afork_thread, fork_thread
    from open_postgres_checkpointer.ext.reads import (
        aget_channel_values,
        aget_latest_tuples,
        get_channel_values,
        get_latest_tuples,
    )

_EXPORTS: dict[str, tuple[str, str]] = {
    "afork_thread": ("open_postgres_checkpointer.ext.fork", "afork_thread"),
    "aget_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "aget_channel_values",
    ),
    "aget_latest_tuples": (
        "open_postgres_checkpointer.ext.reads",
        "aget_latest_tuples",
    ),
    "fork_thread": ("open_postgres_checkpointer.ext.fork", "fork_thread"),
    "get_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "get_channel_values",
    ),
    "get_latest_tuples": (
        "open_postgres_checkpointer.ext.reads",
        "get_latest_tuples",
    ),
}

__all__ = [
    "afork_thread",
    "aget_channel_values",
    "aget_latest_tuples",
    "fork_thread",
    "get_channel_values",
    "get_latest_tuples",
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
