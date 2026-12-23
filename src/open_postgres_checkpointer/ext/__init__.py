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
    from open_postgres_checkpointer.ext.age import (
        AgeSweepReport,
        aprune_older_than,
        asweep_older_than,
        prune_older_than,
        sweep_older_than,
    )
    from open_postgres_checkpointer.ext.archive import (
        ArchiveReport,
        aarchive_expired,
        archive_expired,
    )
    from open_postgres_checkpointer.ext.as_of import (
        aget_checkpoint_at,
        get_checkpoint_at,
    )
    from open_postgres_checkpointer.ext.digest import athread_digest, thread_digest
    from open_postgres_checkpointer.ext.fork import afork_thread, fork_thread
    from open_postgres_checkpointer.ext.heads import (
        SeedReport,
        aseed_thread_heads,
        seed_thread_heads,
    )
    from open_postgres_checkpointer.ext.history import (
        ChannelVersion,
        aget_channel_history,
        get_channel_history,
    )
    from open_postgres_checkpointer.ext.integrity import (
        VerifyProblem,
        VerifyReport,
        averify,
        verify,
    )
    from open_postgres_checkpointer.ext.interrupts import (
        InterruptedThread,
        ThreadStatus,
        aget_thread_statuses,
        alist_interrupted_threads,
        get_thread_statuses,
        list_interrupted_threads,
    )
    from open_postgres_checkpointer.ext.lineage import (
        Branch,
        NamespaceInfo,
        aget_branches,
        alist_namespaces,
        get_branches,
        list_namespaces,
    )
    from open_postgres_checkpointer.ext.matching import (
        DeleteReport,
        adelete_threads_matching,
        delete_threads_matching,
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
    from open_postgres_checkpointer.ext.steps import (
        Step,
        StepTask,
        alist_steps,
        list_steps,
    )
    from open_postgres_checkpointer.ext.timeline import (
        CheckpointInfo,
        alist_checkpoints,
        list_checkpoints,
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
    "Branch": ("open_postgres_checkpointer.ext.lineage", "Branch"),
    "ChannelUsage": ("open_postgres_checkpointer.ext.usage", "ChannelUsage"),
    "ArchiveReport": ("open_postgres_checkpointer.ext.archive", "ArchiveReport"),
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
    "Step": ("open_postgres_checkpointer.ext.steps", "Step"),
    "StepTask": ("open_postgres_checkpointer.ext.steps", "StepTask"),
    "TableStatus": ("open_postgres_checkpointer.ext.status", "TableStatus"),
    "StoredSize": ("open_postgres_checkpointer.ext.usage", "StoredSize"),
    "SeedReport": ("open_postgres_checkpointer.ext.heads", "SeedReport"),
    "InterruptedThread": (
        "open_postgres_checkpointer.ext.interrupts",
        "InterruptedThread",
    ),
    "DeleteReport": ("open_postgres_checkpointer.ext.matching", "DeleteReport"),
    "ThinReport": ("open_postgres_checkpointer.ext.retention", "ThinReport"),
    "ThreadExport": ("open_postgres_checkpointer.ext.portability", "ThreadExport"),
    "VerifyProblem": ("open_postgres_checkpointer.ext.integrity", "VerifyProblem"),
    "VerifyReport": ("open_postgres_checkpointer.ext.integrity", "VerifyReport"),
    "ThreadUsage": ("open_postgres_checkpointer.ext.usage", "ThreadUsage"),
    "ValueUsage": ("open_postgres_checkpointer.ext.usage", "ValueUsage"),
    "aarchive_expired": ("open_postgres_checkpointer.ext.archive", "aarchive_expired"),
    "ThreadStatus": ("open_postgres_checkpointer.ext.interrupts", "ThreadStatus"),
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
    "aget_checkpoint_at": (
        "open_postgres_checkpointer.ext.as_of",
        "aget_checkpoint_at",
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
    "aget_thread_usage": ("open_postgres_checkpointer.ext.usage", "aget_thread_usage"),
    "aget_thread_statuses": (
        "open_postgres_checkpointer.ext.interrupts",
        "aget_thread_statuses",
    ),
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
    "alist_steps": ("open_postgres_checkpointer.ext.steps", "alist_steps"),
    "aseed_thread_heads": (
        "open_postgres_checkpointer.ext.heads",
        "aseed_thread_heads",
    ),
    "arewind_thread": ("open_postgres_checkpointer.ext.rewind", "arewind_thread"),
    "alist_interrupted_threads": (
        "open_postgres_checkpointer.ext.interrupts",
        "alist_interrupted_threads",
    ),
    "AgeSweepReport": ("open_postgres_checkpointer.ext.age", "AgeSweepReport"),
    "aprune_older_than": ("open_postgres_checkpointer.ext.age", "aprune_older_than"),
    "asweep_older_than": ("open_postgres_checkpointer.ext.age", "asweep_older_than"),
    "asweep_thin": ("open_postgres_checkpointer.ext.retention", "asweep_thin"),
    "adelete_threads_matching": (
        "open_postgres_checkpointer.ext.matching",
        "adelete_threads_matching",
    ),
    "athread_digest": ("open_postgres_checkpointer.ext.digest", "athread_digest"),
    "averify": ("open_postgres_checkpointer.ext.integrity", "averify"),
    "archive_expired": ("open_postgres_checkpointer.ext.archive", "archive_expired"),
    "delete_threads_matching": (
        "open_postgres_checkpointer.ext.matching",
        "delete_threads_matching",
    ),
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
    "get_checkpoint_at": ("open_postgres_checkpointer.ext.as_of", "get_checkpoint_at"),
    "get_latest_channel_values": (
        "open_postgres_checkpointer.ext.reads",
        "get_latest_channel_values",
    ),
    "get_latest_tuples": (
        "open_postgres_checkpointer.ext.reads",
        "get_latest_tuples",
    ),
    "get_status": ("open_postgres_checkpointer.ext.status", "get_status"),
    "get_thread_usage": ("open_postgres_checkpointer.ext.usage", "get_thread_usage"),
    "get_thread_statuses": (
        "open_postgres_checkpointer.ext.interrupts",
        "get_thread_statuses",
    ),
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
    "list_steps": ("open_postgres_checkpointer.ext.steps", "list_steps"),
    "seed_thread_heads": ("open_postgres_checkpointer.ext.heads", "seed_thread_heads"),
    "rewind_thread": ("open_postgres_checkpointer.ext.rewind", "rewind_thread"),
    "list_interrupted_threads": (
        "open_postgres_checkpointer.ext.interrupts",
        "list_interrupted_threads",
    ),
    "prune_older_than": ("open_postgres_checkpointer.ext.age", "prune_older_than"),
    "sweep_older_than": ("open_postgres_checkpointer.ext.age", "sweep_older_than"),
    "sweep_thin": ("open_postgres_checkpointer.ext.retention", "sweep_thin"),
    "thread_digest": ("open_postgres_checkpointer.ext.digest", "thread_digest"),
    "verify": ("open_postgres_checkpointer.ext.integrity", "verify"),
}

__all__ = [
    "EXPORT_FORMAT_VERSION",
    "AgeSweepReport",
    "ArchiveReport",
    "Branch",
    "ChannelUsage",
    "ChannelVersion",
    "CheckpointInfo",
    "DatabaseStatus",
    "DeleteReport",
    "ExportedBlob",
    "ExportedCheckpoint",
    "ExportedWrite",
    "InterruptedThread",
    "NamespaceInfo",
    "RewindReport",
    "SeedReport",
    "StatusFinding",
    "Step",
    "StepTask",
    "StoredSize",
    "TableStatus",
    "ThinReport",
    "ThreadExport",
    "ThreadStatus",
    "ThreadUsage",
    "ValueUsage",
    "VerifyProblem",
    "VerifyReport",
    "aarchive_expired",
    "adelete_threads_matching",
    "aexport_thread",
    "aexport_thread_stream",
    "afork_thread",
    "aget_branches",
    "aget_channel_history",
    "aget_channel_values",
    "aget_checkpoint_at",
    "aget_latest_channel_values",
    "aget_latest_tuples",
    "aget_status",
    "aget_thread_statuses",
    "aget_thread_usage",
    "aimport_thread",
    "aimport_thread_stream",
    "alist_checkpoints",
    "alist_interrupted_threads",
    "alist_namespaces",
    "alist_steps",
    "aprune_older_than",
    "archive_expired",
    "arewind_thread",
    "aseed_thread_heads",
    "asweep_older_than",
    "asweep_thin",
    "athread_digest",
    "averify",
    "delete_threads_matching",
    "export_thread",
    "export_thread_stream",
    "fork_thread",
    "get_branches",
    "get_channel_history",
    "get_channel_values",
    "get_checkpoint_at",
    "get_latest_channel_values",
    "get_latest_tuples",
    "get_status",
    "get_thread_statuses",
    "get_thread_usage",
    "import_thread",
    "import_thread_stream",
    "list_checkpoints",
    "list_interrupted_threads",
    "list_namespaces",
    "list_steps",
    "prune_older_than",
    "rewind_thread",
    "seed_thread_heads",
    "sweep_older_than",
    "sweep_thin",
    "thread_digest",
    "verify",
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
