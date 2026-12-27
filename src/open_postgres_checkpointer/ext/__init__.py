"""Opt-in extended operations beyond the `BaseCheckpointSaver` contract.

All functions here take an existing
[`AsyncOpenPostgresCheckpointer`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer]
or [`OpenPostgresCheckpointer`][open_postgres_checkpointer.OpenPostgresCheckpointer] and
run on the tables and indexes the saver's `setup()` makes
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
    from open_postgres_checkpointer.ext.expiry import aset_expiry, set_expiry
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

_EXPORTS: dict[str, str] = {
    "EXPORT_FORMAT_VERSION": "portability",
    "Branch": "lineage",
    "ChannelUsage": "usage",
    "ArchiveReport": "archive",
    "ChannelVersion": "history",
    "DatabaseStatus": "status",
    "CheckpointInfo": "timeline",
    "ExportedBlob": "portability",
    "ExportedCheckpoint": "portability",
    "ExportedWrite": "portability",
    "NamespaceInfo": "lineage",
    "RewindReport": "rewind",
    "StatusFinding": "status",
    "Step": "steps",
    "StepTask": "steps",
    "TableStatus": "status",
    "StoredSize": "usage",
    "SeedReport": "heads",
    "InterruptedThread": "interrupts",
    "DeleteReport": "matching",
    "ThinReport": "retention",
    "ThreadExport": "portability",
    "VerifyProblem": "integrity",
    "VerifyReport": "integrity",
    "ThreadUsage": "usage",
    "ValueUsage": "usage",
    "aarchive_expired": "archive",
    "ThreadStatus": "interrupts",
    "aexport_thread": "portability",
    "aexport_thread_stream": "portability",
    "afork_thread": "fork",
    "aget_branches": "lineage",
    "aget_channel_history": "history",
    "aget_channel_values": "reads",
    "aget_checkpoint_at": "as_of",
    "aget_latest_channel_values": "reads",
    "aget_latest_tuples": "reads",
    "aget_status": "status",
    "aget_thread_usage": "usage",
    "aget_thread_statuses": "interrupts",
    "aimport_thread": "portability",
    "aimport_thread_stream": "portability",
    "alist_namespaces": "lineage",
    "alist_checkpoints": "timeline",
    "alist_steps": "steps",
    "aseed_thread_heads": "heads",
    "aset_expiry": "expiry",
    "arewind_thread": "rewind",
    "alist_interrupted_threads": "interrupts",
    "AgeSweepReport": "age",
    "aprune_older_than": "age",
    "asweep_older_than": "age",
    "asweep_thin": "retention",
    "adelete_threads_matching": "matching",
    "athread_digest": "digest",
    "averify": "integrity",
    "archive_expired": "archive",
    "delete_threads_matching": "matching",
    "export_thread": "portability",
    "export_thread_stream": "portability",
    "fork_thread": "fork",
    "get_branches": "lineage",
    "get_channel_history": "history",
    "get_channel_values": "reads",
    "get_checkpoint_at": "as_of",
    "get_latest_channel_values": "reads",
    "get_latest_tuples": "reads",
    "get_status": "status",
    "get_thread_usage": "usage",
    "get_thread_statuses": "interrupts",
    "import_thread": "portability",
    "import_thread_stream": "portability",
    "list_namespaces": "lineage",
    "list_checkpoints": "timeline",
    "list_steps": "steps",
    "seed_thread_heads": "heads",
    "set_expiry": "expiry",
    "rewind_thread": "rewind",
    "list_interrupted_threads": "interrupts",
    "prune_older_than": "age",
    "sweep_older_than": "age",
    "sweep_thin": "retention",
    "thread_digest": "digest",
    "verify": "integrity",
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
    "aset_expiry",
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
    "set_expiry",
    "sweep_older_than",
    "sweep_thin",
    "thread_digest",
    "verify",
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
