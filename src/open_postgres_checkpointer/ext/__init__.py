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
    from open_postgres_checkpointer.ext.lineage import (
        Branch,
        NamespaceInfo,
        aget_branches,
        alist_namespaces,
        get_branches,
        list_namespaces,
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
    from open_postgres_checkpointer.ext.rewind import (
        RewindReport,
        arewind_thread,
        rewind_thread,
    )
    from open_postgres_checkpointer.ext.status import (
        DatabaseStatus,
        StatusFinding,
        TableStatus,
        aget_status,
        get_status,
    )
    from open_postgres_checkpointer.ext.timeline import (
        CheckpointInfo,
        alist_checkpoints,
        list_checkpoints,
    )

_EXPORTS: dict[str, tuple[str, str]] = {
    "EXPORT_FORMAT_VERSION": (
        "open_postgres_checkpointer.ext.portability",
        "EXPORT_FORMAT_VERSION",
    ),
    "Branch": ("open_postgres_checkpointer.ext.lineage", "Branch"),
    "ChannelVersion": ("open_postgres_checkpointer.ext.history", "ChannelVersion"),
    "DatabaseStatus": ("open_postgres_checkpointer.ext.status", "DatabaseStatus"),
    "CheckpointInfo": ("open_postgres_checkpointer.ext.timeline", "CheckpointInfo"),
    "ExportedBlob": ("open_postgres_checkpointer.ext.portability", "ExportedBlob"),
    "ExportedCheckpoint": (
        "open_postgres_checkpointer.ext.portability",
        "ExportedCheckpoint",
    ),
    "ExportedWrite": ("open_postgres_checkpointer.ext.portability", "ExportedWrite"),
    "NamespaceInfo": ("open_postgres_checkpointer.ext.lineage", "NamespaceInfo"),
    "RewindReport": ("open_postgres_checkpointer.ext.rewind", "RewindReport"),
    "StatusFinding": ("open_postgres_checkpointer.ext.status", "StatusFinding"),
    "TableStatus": ("open_postgres_checkpointer.ext.status", "TableStatus"),
    "ThinReport": ("open_postgres_checkpointer.ext.retention", "ThinReport"),
    "ThreadExport": ("open_postgres_checkpointer.ext.portability", "ThreadExport"),
    "aexport_thread": ("open_postgres_checkpointer.ext.portability", "aexport_thread"),
    "aexport_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "aexport_thread_stream",
    ),
    "afork_thread": ("open_postgres_checkpointer.ext.fork", "afork_thread"),
    "aget_branches": ("open_postgres_checkpointer.ext.lineage", "aget_branches"),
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
    "aget_status": ("open_postgres_checkpointer.ext.status", "aget_status"),
    "aimport_thread": ("open_postgres_checkpointer.ext.portability", "aimport_thread"),
    "aimport_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "aimport_thread_stream",
    ),
    "alist_namespaces": ("open_postgres_checkpointer.ext.lineage", "alist_namespaces"),
    "alist_checkpoints": (
        "open_postgres_checkpointer.ext.timeline",
        "alist_checkpoints",
    ),
    "arewind_thread": ("open_postgres_checkpointer.ext.rewind", "arewind_thread"),
    "asweep_thin": ("open_postgres_checkpointer.ext.retention", "asweep_thin"),
    "export_thread": ("open_postgres_checkpointer.ext.portability", "export_thread"),
    "export_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "export_thread_stream",
    ),
    "fork_thread": ("open_postgres_checkpointer.ext.fork", "fork_thread"),
    "get_branches": ("open_postgres_checkpointer.ext.lineage", "get_branches"),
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
    "get_status": ("open_postgres_checkpointer.ext.status", "get_status"),
    "import_thread": ("open_postgres_checkpointer.ext.portability", "import_thread"),
    "import_thread_stream": (
        "open_postgres_checkpointer.ext.portability",
        "import_thread_stream",
    ),
    "list_namespaces": ("open_postgres_checkpointer.ext.lineage", "list_namespaces"),
    "list_checkpoints": (
        "open_postgres_checkpointer.ext.timeline",
        "list_checkpoints",
    ),
    "rewind_thread": ("open_postgres_checkpointer.ext.rewind", "rewind_thread"),
    "sweep_thin": ("open_postgres_checkpointer.ext.retention", "sweep_thin"),
}

__all__ = [
    "EXPORT_FORMAT_VERSION",
    "Branch",
    "ChannelVersion",
    "CheckpointInfo",
    "DatabaseStatus",
    "ExportedBlob",
    "ExportedCheckpoint",
    "ExportedWrite",
    "NamespaceInfo",
    "RewindReport",
    "StatusFinding",
    "TableStatus",
    "ThinReport",
    "ThreadExport",
    "aexport_thread",
    "aexport_thread_stream",
    "afork_thread",
    "aget_branches",
    "aget_channel_history",
    "aget_channel_values",
    "aget_latest_channel_values",
    "aget_latest_tuples",
    "aget_status",
    "aimport_thread",
    "aimport_thread_stream",
    "alist_checkpoints",
    "alist_namespaces",
    "arewind_thread",
    "asweep_thin",
    "export_thread",
    "export_thread_stream",
    "fork_thread",
    "get_branches",
    "get_channel_history",
    "get_channel_values",
    "get_latest_channel_values",
    "get_latest_tuples",
    "get_status",
    "import_thread",
    "import_thread_stream",
    "list_checkpoints",
    "list_namespaces",
    "rewind_thread",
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
