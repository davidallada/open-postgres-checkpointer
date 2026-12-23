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
    from open_postgres_checkpointer.ext.history import (
        ChannelVersion,
        aget_channel_history,
        get_channel_history,
    )
    from open_postgres_checkpointer.ext.portability import (
        EXPORT_FORMAT_VERSION,
        ExportedBlob,
        ExportedCheckpoint,
        ExportedWrite,
        ThreadExport,
        aexport_thread,
        aexport_thread_stream,
        aimport_thread,
        aimport_thread_stream,
        export_thread,
        export_thread_stream,
        import_thread,
        import_thread_stream,
    )
    from open_postgres_checkpointer.ext.reads import (
        aget_channel_values,
        aget_latest_channel_values,
        aget_latest_tuples,
        get_channel_values,
        get_latest_channel_values,
        get_latest_tuples,
    )
    from open_postgres_checkpointer.ext.retention import (
        ThinReport,
        asweep_thin,
        sweep_thin,
    )
    from open_postgres_checkpointer.ext.usage import (
        ChannelUsage,
        StoredSize,
        ThreadUsage,
        ValueUsage,
        aget_thread_usage,
        get_thread_usage,
    )

_EXPORTS: dict[str, tuple[str, str]] = {
    "EXPORT_FORMAT_VERSION": (
        "open_postgres_checkpointer.ext.portability",
        "EXPORT_FORMAT_VERSION",
    ),
    "ChannelUsage": ("open_postgres_checkpointer.ext.usage", "ChannelUsage"),
    "ChannelVersion": ("open_postgres_checkpointer.ext.history", "ChannelVersion"),
    "ExportedBlob": ("open_postgres_checkpointer.ext.portability", "ExportedBlob"),
    "ExportedCheckpoint": (
        "open_postgres_checkpointer.ext.portability",
        "ExportedCheckpoint",
    ),
    "ExportedWrite": ("open_postgres_checkpointer.ext.portability", "ExportedWrite"),
    "StoredSize": ("open_postgres_checkpointer.ext.usage", "StoredSize"),
    "ThinReport": ("open_postgres_checkpointer.ext.retention", "ThinReport"),
    "ThreadExport": ("open_postgres_checkpointer.ext.portability", "ThreadExport"),
    "ThreadUsage": ("open_postgres_checkpointer.ext.usage", "ThreadUsage"),
    "ValueUsage": ("open_postgres_checkpointer.ext.usage", "ValueUsage"),
    "aexport_thread": ("open_postgres_checkpointer.ext.portability", "aexport_thread"),
    "aexport_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "aexport_thread_stream",
    ),
    "afork_thread": ("open_postgres_checkpointer.ext.fork", "afork_thread"),
    "aget_channel_history": (
        "open_postgres_checkpointer.ext.history",
        "aget_channel_history",
    ),
    "aget_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "aget_channel_values",
    ),
    "aget_latest_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "aget_latest_channel_values",
    ),
    "aget_latest_tuples": (
        "open_postgres_checkpointer.ext.reads",
        "aget_latest_tuples",
    ),
    "aget_thread_usage": ("open_postgres_checkpointer.ext.usage", "aget_thread_usage"),
    "aimport_thread": ("open_postgres_checkpointer.ext.portability", "aimport_thread"),
    "aimport_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "aimport_thread_stream",
    ),
    "asweep_thin": ("open_postgres_checkpointer.ext.retention", "asweep_thin"),
    "export_thread": ("open_postgres_checkpointer.ext.portability", "export_thread"),
    "export_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "export_thread_stream",
    ),
    "fork_thread": ("open_postgres_checkpointer.ext.fork", "fork_thread"),
    "get_channel_history": (
        "open_postgres_checkpointer.ext.history",
        "get_channel_history",
    ),
    "get_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "get_channel_values",
    ),
    "get_latest_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "get_latest_channel_values",
    ),
    "get_latest_tuples": (
        "open_postgres_checkpointer.ext.reads",
        "get_latest_tuples",
    ),
    "get_thread_usage": ("open_postgres_checkpointer.ext.usage", "get_thread_usage"),
    "import_thread": ("open_postgres_checkpointer.ext.portability", "import_thread"),
    "import_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "import_thread_stream",
    ),
    "sweep_thin": ("open_postgres_checkpointer.ext.retention", "sweep_thin"),
}

__all__ = [
    "EXPORT_FORMAT_VERSION",
    "ChannelUsage",
    "ChannelVersion",
    "ExportedBlob",
    "ExportedCheckpoint",
    "ExportedWrite",
    "StoredSize",
    "ThinReport",
    "ThreadExport",
    "ThreadUsage",
    "ValueUsage",
    "aexport_thread",
    "aexport_thread_stream",
    "afork_thread",
    "aget_channel_history",
    "aget_channel_values",
    "aget_latest_channel_values",
    "aget_latest_tuples",
    "aget_thread_usage",
    "aimport_thread",
    "aimport_thread_stream",
    "asweep_thin",
    "export_thread",
    "export_thread_stream",
    "fork_thread",
    "get_channel_history",
    "get_channel_values",
    "get_latest_channel_values",
    "get_latest_tuples",
    "get_thread_usage",
    "import_thread",
    "import_thread_stream",
    "sweep_thin",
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
