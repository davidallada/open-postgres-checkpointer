"""The async saver, ``AsyncOpenPostgresCheckpointer``.

What it does
------------
LangGraph saves a checkpoint after every step of a run. Upstream's saver
(``langgraph-checkpoint-postgres``, ``langgraph/checkpoint/postgres/aio.py``) writes
each changed channel value again in full, so a list that grows by one item per step costs
O(N²) bytes. This saver uses the same four tables, reads every row upstream wrote, and
writes checkpoint rows and values under 256 bytes as upstream does, except that a text of
1,024 characters or more is a value of its own and not in the row (ADR-0096), and so is every
text, number and boolean when the serializer encrypts (ADR-0100). So a database
upstream wrote is used as it is ("adopted in place"). A changed value of 1 KiB or more can
be stored instead as a small zstd *patch* against an earlier copy of the same channel; other
values and pending writes of 256 bytes or more are zstd-compressed when that is smaller.
In full-copies mode (below) every row is written as upstream writes it, but for the encrypted
ones.

Terms
-----
- **upstream**: ``langgraph-checkpoint-postgres``'s own saver and the rows it writes.
- **ours**: a stored value or pending write whose type tag starts with ``opc:``, which
  upstream cannot read; and the saver's own ``opc_*`` tables, which upstream never reads.
- **Stored forms** of a value in ``checkpoint_blobs`` (details in ``_patch.py``):

  - *plain*: the serializer's own bytes, exactly as upstream writes them;
  - *compressed full copy*: the whole value, zstd-compressed (type ``opc:zstd:…``);
  - *patch*: only what changed since a base (type ``opc:zstd-patch:…``); a side row in
    ``opc_blob_patch`` names the base's version.

  A *full copy* is either of the first two: the whole value, readable on its own.
- **base**: the full copy a patch is made against, from the same thread, namespace and
  channel. A base is always a full copy, never a patch, so a read applies at most one patch.
- **base cache** (``self._base_cache``): each saver keeps the latest base per channel in
  memory, so a put can patch without first reading the base back from the database.
- **rehydrate** (``rehydrate.py``, run as a command): rolls a database back to plain rows so
  upstream's saver can read it again. It first sets a switch in the database
  (``opc_patching_off``); from then on a put or write holding a value of ours is refused,
  and this saver retries it as plain rows and stays in full-copies mode (next).
- **full-copies mode**: puts write plain rows only, which upstream can read. Chosen with
  ``full_copies_only=True`` (to roll out beside upstream savers), or forced for good once
  ``rehydrate`` has run. Patches already stored are still read.
- **head row** (``opc_thread_head``): one row per thread with the thread's latest root
  checkpoint id, a *generation* number (``seq`` in the code) that changes each time that
  head moves, the time of the last write, and the thread's own expiry period if it has one.
  It serves the fence and expiry (``asweep_expired``).
- **token**: what every read hands out with the configs it returns: the thread, the head
  row's generation at the read, and the checkpoint id read. LangGraph passes it on to every
  put of the run.
- **fence**: stops two runs on one thread from silently forking it. A put that carries a
  token is refused with ``ThreadConflictError`` when another writer moved the head since
  that read. The exact rules are in ``aput``'s docstring and above ``_sql.PUT_SQL``.
- **pending writes**: a task's outputs, saved during a step by ``aput_writes`` so a crashed
  run can resume. Never patched: compressed at most.
- **DeltaChannel**: an opt-in upstream channel type whose value lives in pending writes, with a
  periodic snapshot (``_DeltaSnapshot``) stored as a blob.

Rules a change must keep
------------------------
1. Every patch names its base row, and the database refuses a patch whose base row is gone
   (a deferred foreign key on ``opc_blob_patch``) or is not the row the patch was made
   against (its ``xmin``, checked in ``_sql.PUT_SQL``; ADR-0080). So the base cache is only a
   speed-up: a stale or missing entry costs bytes or a query, never a wrong value. When
   another process deleted or replaced a base, the put fails whole and ``aput`` writes it
   again as full copies, or as it was when the row still holds the same value.
2. The base cache holds only bases the database has: rows a read returned (primed via
   ``_load_page``), rows ``_fetch_and_encode_missing`` fetched, and a put's new full copies
   once that put has committed.
   A base's ``text`` follows the same rule, and more hangs on it: ``aput`` leaves that text
   out of the checkpoint, so its row must be one this saver read or stored (ADR-0096). When
   the thread is deleted during a subgraph's run, whose puts no fence refuses, the run's later
   checkpoints lack the text, as they lack an unchanged list. So do its ``scalars``, the texts,
   numbers and booleans that an encrypting serializer keeps out of every checkpoint (ADR-0100).
3. One put is one statement (``_sql.PUT_SQL``): blobs, patch rows, the checkpoint row and the
   head move commit together or not at all. A refused or failed put wrote nothing, and a
   retried one stores the same rows again.
4. No lock in the saver: LangGraph sends one run's puts in order, and two runs on one thread
   meet the fence inside the database.
5. Serializing, compressing, patching and decoding run on the saver's codec thread
   (``_on_codec_thread``, and ``_ListedPages`` for ``alist``), never on the event loop. Large
   conversations have a second one, so that the others do not wait for them (ADR-0101): the
   base cache and the counters are the event loop's alone. Two exceptions:
   ``aput_writes`` serializes on the event loop and compresses there
   too when its writes total at most ``_INLINE_WRITES_BYTES`` (ADR-0049), and a delta
   history decompresses up to that many bytes of small writes there before the codec
   thread deserializes them (ADR-0075). The bulk ``ext/`` reads
   (``aexport_thread``, ``aget_latest_tuples``, ``aget_channel_history``) decode on
   ``asyncio.to_thread`` instead, so they do not hold up live puts and reads. After the main
   thread has ended there is no codec thread, and its work runs on the event loop
   (``_refused_at_exit``, ADR-0095). A new connection to a host name fails there.

More: docs/architecture.md and docs/adr/.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import sys
import time
import uuid
import warnings
from collections import Counter, OrderedDict, deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from contextvars import Context, copy_context
from copy import copy
from dataclasses import dataclass, field, replace
from datetime import timedelta
from decimal import Decimal
from functools import partial
from math import isfinite
from operator import itemgetter
from typing import TYPE_CHECKING, Any, Final, LiteralString, NamedTuple, TypeVar, cast
from weakref import WeakSet

from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    CheckpointTuple,
    get_checkpoint_id,
    get_serializable_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.serde import types as _serde_types
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.checkpoint.serde.types import (
    TASKS,
    _DeltaSnapshot,  # pyright: ignore[reportPrivateUsage] -- upstream's aput keys on it too
)
from psycopg import AsyncConnection, Connection, Error
from psycopg.errors import (
    ForeignKeyViolation,
    NotNullViolation,
    QueryCanceled,
    SerializationFailure,
    UniqueViolation,
)
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
from psycopg.types.numeric import Int4, Int8
from psycopg_pool import (
    AsyncConnectionPool,
    AsyncNullConnectionPool,
    ConnectionPool,
    PoolClosed,
)

from open_postgres_checkpointer import _connection, _patch, _schema, _sql
from open_postgres_checkpointer._bridge import SaverLoop, SyncMethods
from open_postgres_checkpointer._errors import (
    CONFLICTS,
    REFERENCED,
    CheckpointerError,
    PatchError,
    ThreadConflictError,
    timed_out,
    without_stop_iteration,
)
from open_postgres_checkpointer._migrations import check_head, migrate
from open_postgres_checkpointer._typing import override

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Collection,
        Iterator,
        Mapping,
        Sequence,
    )
    from types import TracebackType
    from typing import Self

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        DeltaChannelHistory,
        PendingWrite,
    )
    from langgraph.checkpoint.serde.base import SerializerProtocol
    from psycopg.rows import AsyncRowFactory, DictRow

# What a `TranscriptChannel` puts in a checkpoint. Looked up by name: langgraph-checkpoint
# has them from 4.4.0 on, and this package also runs on 4.3.
_TRANSCRIPT_TYPES: Final[tuple[type[Any], ...]] = tuple(
    getattr(_serde_types, name)
    for name in ("_TranscriptWrite", "_TranscriptRef")
    if hasattr(_serde_types, name)
)

_T = TypeVar("_T")
_Row = TypeVar("_Row")
_log = logging.getLogger(__name__)
_checkpoint_key = itemgetter("checkpoint_ns", "checkpoint_id")

_STORED_ONCE = (
    "An encrypted value is stored once for each version, so give the channel a new one, as "
    "`graph.update_state` does"
)

# Rows read per `alist` round trip; also bounds the values one page holds in memory.
_LIST_PAGE_SIZE = 100

# A conversation goes to the codec thread for large ones from this many serialized bytes in one
# save or read: some milliseconds of work, where a small one takes a fraction of one.
_LARGE_BYTES: Final = 1024 * 1024
# How many large conversations a saver remembers. The next save of a forgotten one runs beside
# the small ones once.
_LARGE_HELD: Final = 1024

# How long `alist` decodes on a codec thread before it lets the saver's waiting puts and
# reads go first. One checkpoint always loads whole, as it does for `aget_tuple`. Not
# `asyncio.to_thread`: `def` nodes waiting for a synchronous `list` hold its threads, and
# enough of them would leave none to decode on.
_LIST_STEP_SECONDS: Final = 0.005

# The most bytes of pending writes that one `aput_writes` compresses, or one delta history
# decompresses, on the event loop (rule 5 above).
_INLINE_WRITES_BYTES: Final = 64 * 1024


#: The default bound on base bytes held per saver, counted as the serde's bytes of each base.
DEFAULT_BASE_CACHE_BYTES: Final = _patch.DEFAULT_BASE_CACHE_BYTES

#: The ``configurable`` key a read's fence token rides in. LangGraph merges the read's
#: ``configurable`` into every put of the run; the ``__`` prefix keeps it out of checkpoint
#: metadata.
HEAD_TOKEN_KEY: Final = "__opc_head"  # noqa: S105 -- a config key's name, not a secret


def _mint_head_token(
    thread_id: str, seq: int, checkpoint_id: str, read_id: str | None = None
) -> str:
    """The token a read hands out: ``thread_id``, ``seq`` (the thread's head generation
    when the read returned ``checkpoint_id``), and optionally ``read_id`` (a per-read
    claim id minted by ``aget_tuple`` so all ``aput_writes`` and ``aput`` calls of one run
    share ownership, ADR-0047). An opaque string, so it survives JSON and msgpack round
    trips."""
    if read_id is None:
        return json.dumps([thread_id, seq, checkpoint_id])
    return json.dumps([thread_id, seq, checkpoint_id, read_id])


class _HeadToken(NamedTuple):
    """What a put's or write's fence checks, read back from the token the read handed out."""

    seq: int
    """The thread's head generation at the read."""
    checkpoint_id: str
    """The checkpoint the read returned."""
    read_id: str | None = None
    """Per-read claim id minted by ``aget_tuple`` (None for 3-element tokens from ``alist``
    or older replicas)."""


def _head_token(configurable: Mapping[str, Any], thread_id: str) -> _HeadToken | None:
    """``(seq, checkpoint_id, read_id)`` from the caller's token (see ``_mint_head_token``),
    or None when there is none for ``thread_id``: a token from another thread or in a shape
    this version does not know is treated as absent, never an error."""
    raw = configurable.get(HEAD_TOKEN_KEY)
    if not isinstance(raw, str):
        return None
    try:
        decoded: Any = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(decoded, list):
        return None
    parts = cast("list[Any]", decoded)
    if len(parts) == 3:
        token_thread, seq, checkpoint_id = parts
        read_id: Any = None
    elif len(parts) == 4:
        token_thread, seq, checkpoint_id, read_id = parts
        if not isinstance(read_id, str) or not read_id:
            return None
    else:
        return None
    if (
        token_thread != thread_id
        # not isinstance: JSON's true loads as a bool, which is an int
        or type(seq) is not int
        # outside bigint, the put's ::bigint cast would raise
        or not -(2**63) <= seq < 2**63
        or not isinstance(checkpoint_id, str)
    ):
        return None
    return _HeadToken(seq, checkpoint_id, read_id)


def _locks_its_parent(params: Mapping[str, Any]) -> bool:
    """Whether a put or write also locks the checkpoint it goes on from: a root one of a run
    that read generation 0 (ADR-0078)."""
    generation: str | None = params["token_seq"]
    return params["checkpoint_ns"] == "" and generation == "0"


@dataclass(frozen=True, slots=True)
class SweepReport:
    """What one [`asweep_expired`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.asweep_expired]
    call did, or with `dry_run=True` would do."""

    swept: int
    """Threads deleted."""
    skipped: int
    """Candidates left alone: a put held the head row, or the thread was written, deleted,
    re-created or given a longer period since it was picked, or upstream wrote a newer
    checkpoint."""
    failed: int
    """Candidates whose delete failed; the next call tries them again. Either another
    transaction got in the way (``SerializationFailure`` or ``DeadlockDetected``: a prune of
    the same thread), or the delete can fail on every call, and the thread is also logged: a
    foreign key of another table refers to it, or the delete ran into the server's
    ``statement_timeout`` or ``lock_timeout``."""
    more: bool
    """Whether more idle threads were found than the call's ``max_threads``, or an error
    ended the call after it had deleted some."""
    thread_ids: tuple[str, ...] = field(default=(), compare=False)
    """The threads counted in ``swept``, longest idle first, so an application can delete
    what it keeps beside each thread. Two reports are equal when their counts are."""


@dataclass(frozen=True, slots=True)
class SaverStats:
    """What a saver has counted since it was created, from
    [`stats()`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.stats].

    The counters are plain in-process integers, never reset, and shared with every
    ``with_allowlist`` clone. Only the event loop's thread writes them, so no count is
    lost, but they are read one by one without a lock: a snapshot taken while calls run is
    not atomic, so two counters may disagree by the calls in flight.
    """

    base_cache_hits: int
    """Changed channels whose put found a base held in the base cache."""
    base_cache_misses: int
    """Changed channels (not LangGraph's internal ``__*`` channels) whose put found no base
    held; such a put fetches the parent's full copy when the value is large enough to patch."""
    base_cache_evictions: int
    """Bases the base cache pushed out, least recently used first, to stay within
    ``base_cache_bytes``."""
    wire_skip_hits: int
    """Full copies an ``aget_tuple`` used from the base cache instead of reading them from
    the database: a patch's base, or the value itself."""
    patch_writes: int
    """Values a put stored as a patch."""
    full_copy_writes: int
    """Values a put stored whole: compressed, or exactly as upstream stores them."""
    thread_conflicts: int
    """Puts and pending writes refused with
    [`ThreadConflictError`][open_postgres_checkpointer.ThreadConflictError]."""
    fk_retries: int
    """Puts written again, as a rule as full copies, after the database refused a patch
    whose base was deleted or replaced (``ForeignKeyViolation``, ``NotNullViolation``)."""


def _refused_at_exit(executor: ThreadPoolExecutor, error: RuntimeError) -> bool:
    """Whether ``executor`` refused a job because Python has ended its threads, which it does as
    soon as the main thread is done: before ``atexit`` hooks, and before threads that go on
    longer. The caller then does the job itself. The thread of ``executor`` has done its last
    one when this returns, so still only one thread at a time touches what is that thread's."""
    if "cannot schedule new futures" not in str(error):
        return False  # no thread could be started: a later call may get one
    executor.shutdown(wait=True)
    return True


class _ListedPage(NamedTuple):
    context: Context
    tuples: Iterator[CheckpointTuple]
    done: Future[list[CheckpointTuple]]


class _ListedPages:
    """Decodes `alist`'s pages on a codec thread, a step of `_LIST_STEP_SECONDS` at a time.

    The next step queues behind the puts and reads that wait. Pages go one after the other:
    if several took turns, each would hold its half-decoded values in memory meanwhile. Only
    the codec thread touches the queue, so listings on several event loops can share it,
    which an `asyncio.Lock` does not allow.
    """

    def __init__(self, executor: ThreadPoolExecutor) -> None:
        self._executor = executor
        self._pages: deque[_ListedPage] = deque()
        self._decoded: list[CheckpointTuple] = []  # of the first page

    def decode(self, page: Iterator[CheckpointTuple]) -> Future[list[CheckpointTuple]]:
        """Queue ``page``: the future has all its tuples, or what decoding it raised.

        A serializer sees the caller's context variables, such as a cipher its tenant's key.
        """
        done: Future[list[CheckpointTuple]] = Future()
        new = [_ListedPage(copy_context(), page, done)]
        try:
            self._executor.submit(self._add, new)
        except RuntimeError as e:
            if not _refused_at_exit(self._executor, e):
                raise
            self._add(new)
        return done

    def _add(self, new: list[_ListedPage]) -> None:
        self._pages.append(new.pop())  # out of the call's arguments too, see `_step`
        if len(self._pages) == 1:
            self._submit()

    def _submit(self) -> None:
        with suppress(RuntimeError):
            self._executor.submit(self._run)
            return
        while self._pages:  # the saver closes: finish here what was queued before that
            self._step()

    def _run(self) -> None:
        self._step()
        if self._pages:
            self._submit()

    def _step(self) -> None:
        """Decode the next checkpoints of the first page."""
        context, tuples, done = self._pages[0]
        try:
            if not done.cancelled() and context.run(self._decode_some, tuples):
                return
        except BaseException as exc:  # the listing raises it
            if done.set_running_or_notify_cancel():
                done.set_exception(exc)
        else:
            if done.set_running_or_notify_cancel():
                done.set_result(self._decoded)
        # The exception's traceback leads to this frame and its callers. If one still had `done`,
        # that cycle would keep the page and the saver until the garbage collector runs. So would
        # `context` if the application keeps the exception where a variable leads to it.
        del done, context
        self._pages.popleft()
        self._decoded = []

    def _decode_some(self, tuples: Iterator[CheckpointTuple]) -> bool:
        """Decode for `_LIST_STEP_SECONDS`, at least one checkpoint; whether more may follow."""
        end = time.perf_counter() + _LIST_STEP_SECONDS
        for loaded in tuples:
            self._decoded.append(loaded)
            if time.perf_counter() >= end:
                return True
        return False


class _Lane:
    """A codec thread, which starts at its first job, and the listings it decodes."""

    def __init__(self, name: str) -> None:
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=name)
        self.listed_pages = _ListedPages(self.executor)


@dataclass(slots=True)
class _CodecState:
    """Mutable state shared across a saver and its ``with_allowlist()`` shallow clones.

    Sharing this box ensures closing the owning saver, turning patching off after
    ``rehydrate``, and confirming migration heads stay consistent across the owner and
    every clone, while closing a clone never stops the owning saver's threads. It also holds
    the counters ``stats()`` reports beside the base cache's, which only the event loop
    writes, so none needs a lock.
    """

    lane: _Lane = field(default_factory=lambda: _Lane("opc-codec"))
    large_lane: _Lane = field(default_factory=lambda: _Lane("opc-codec-large"))
    #: The ``(thread_id, checkpoint_ns)`` of the large conversations, the latest last. A save
    #: does not know how much it will serialize, but the one before it, or the run's read, did.
    large: OrderedDict[tuple[str, str], None] = field(default_factory=OrderedDict)
    closed: bool = False
    patching_off: bool = False
    migrations_checked: bool = False
    wire_skip_hits: int = 0
    patch_writes: int = 0
    full_copy_writes: int = 0
    thread_conflicts: int = 0
    fk_retries: int = 0

    def lane_for(self, *, large: bool) -> _Lane:
        return self.large_lane if large else self.lane

    def note_size(self, scope: tuple[str, str], *, large: bool) -> None:
        if not large:
            self.large.pop(scope, None)
            return
        self.large[scope] = None
        self.large.move_to_end(scope)
        if len(self.large) > _LARGE_HELD:
            self.large.popitem(last=False)

    def shutdown(self, *, wait: bool = True) -> None:
        for lane in (self.lane, self.large_lane):
            lane.executor.shutdown(wait=wait)


def _has_large_checkpoint(
    rows: Sequence[tuple[Any, ...]], held: Mapping[str, _patch.Base] | None = None
) -> bool:
    """Whether a checkpoint of a page's rows (`_load_page`) has ``_LARGE_BYTES`` serialized: its
    values, pending writes and pending sends. A page lets other jobs go first between two
    checkpoints, but decodes each one whole. ``held`` has the full copies, by channel, that
    the read left in the database.

    The full copy that a patch needs is not counted. It has at most four times the value's
    bytes, by default, and is decompressed in milliseconds."""
    sizes: dict[tuple[Any, ...], int] = {}
    for r in rows:
        if r[0] is not None:
            continue
        if r[14] is not None:
            sizes[r[1], r[2], r[11], r[12]] = _patch.raw_len(r[13], r[14])
        elif held and r[11] in held and _came_without_bytes(r):
            sizes[r[1], r[2], r[11], r[12]] = held[r[11]].raw_len
    return any(
        sum(sizes.get((r[1], r[2], *named), 0) for named in r[8] or ())
        + sum(_patch.raw_len(w[2].decode(), w[3]) for w in r[9] or ())
        + sum(_patch.raw_len(typ.decode(), blob) for typ, blob in r[10] or ())
        >= _LARGE_BYTES
        for r in rows
        if r[0] is not None
    )


def _came_without_bytes(row: tuple[Any, ...]) -> bool:
    """Whether ``row`` of a page is a full copy that the read left in the database, since the
    saver holds it. An ``empty`` value has no bytes."""
    return row[0] is None and row[14] is None and row[13] != "empty"


def _json_copy(value: Any) -> Any:
    """``value`` with its dicts and lists copied. `copy.deepcopy` would also copy, or fail to
    copy, what a caller's own dict class holds beside its items."""
    if isinstance(value, dict):
        return {k: _json_copy(v) for k, v in cast("dict[Any, Any]", value).items()}
    if isinstance(value, list | tuple):
        return [_json_copy(v) for v in cast("Sequence[Any]", value)]
    return value


def _fits_jsonb(value: str | float) -> bool:
    """Whether ``value`` stays in the checkpoint's jsonb, which takes no NUL character and no
    NaN or infinity (ADR-0086). It takes no lone surrogate either, but the serializer would
    store that as ``?``, so such a save fails as it does upstream."""
    if isinstance(value, str):
        return "\0" not in value
    return not isinstance(value, float) or isfinite(value)


def _as_json(value: str | float) -> str | float:
    """``value`` as the checkpoint's JSON gives it back: an enum as its text or number."""
    return value if _patch.is_scalar(value) else json.loads(json.dumps(value))


def _from_jsonb(value: str | float) -> str | float:
    """``value`` as Postgres gives it back from the checkpoint's JSON, where a number is a
    decimal: a large float comes back as an int, and ``-0.0`` as ``0.0``."""
    value = _as_json(value)
    if type(value) is not float or not isfinite(value):
        return value
    return json.loads(f"{Decimal(repr(value or 0.0)):f}")


def _utf8_len(text: str) -> int:
    """The bytes of ``text``, or -1 if it has a lone surrogate. A save with one fails, as it
    does upstream: the serializer would store ``?`` (ADR-0086)."""
    try:
        return len(text) if text.isascii() else len(text.encode())
    except UnicodeEncodeError:
        return -1


def keep_latest(
    rows: Sequence[DictRow], *, keep_last: int | None
) -> set[tuple[str, str]]:
    """The policy of ``aprune``'s ``"keep_latest"`` and of ``ext.asweep_thin``, for ``_retain``:
    each namespace's latest checkpoint or, with ``keep_last``, its latest ``keep_last`` and the
    latest of each run."""
    keep_per_ns = keep_last or 1
    kept: set[tuple[str, str]] = set()
    rank_in_ns: dict[str, int] = {}
    runs_seen: set[tuple[str, str]] = set()  # (checkpoint_ns, run_id)
    for r in rows:  # newest first per namespace
        ns = r["checkpoint_ns"]
        key = _checkpoint_key(r)
        rank_in_ns[ns] = rank_in_ns.get(ns, 0) + 1
        if rank_in_ns[ns] <= keep_per_ns:
            kept.add(key)
        # Thinning also keeps each run's first row in the namespace: its newest.
        run_id = r["run_id"]
        if keep_last is not None and run_id is not None:
            if (ns, run_id) not in runs_seen:
                kept.add(key)
            runs_seen.add((ns, run_id))
    return kept


def _is_cacheable_channel(channel: str) -> bool:
    """Whether a channel's full copy should be cached as a patch base.

    Internal LangGraph channels such as ``__start__`` (run inputs) and
    ``__pregel_tasks`` are never worth caching or patching.
    """
    return not channel.startswith("__")


def _inflate_small_writes(rows: Sequence[DictRow]) -> None:
    """Decompress a delta history's pending writes in place, up to ``_INLINE_WRITES_BYTES``
    of them in all; the others stay as stored, for the codec thread.

    Called on the event loop: zstd gives the interpreter lock up at every value, and a
    codec-thread job of many small ones has to win it back from the event loop each time,
    which costs more than decompressing them (ADR-0075).
    """
    left = _INLINE_WRITES_BYTES
    for row in rows:
        if row["kind"] != "w" or not row["type"].startswith(_patch.FULL_PREFIX):
            continue
        # a frame is stored only when it is smaller than its value: no need to open it
        if len(row["blob"]) > left:
            continue
        # a write that is damaged or records no size is the codec thread's to read or report
        with suppress(PatchError):
            size = _patch.frame_len(row["blob"])
            if size <= left:
                left -= size
                row["type"], row["blob"] = _patch.decode(
                    row["type"], row["blob"], None, "pending write"
                )


@dataclass(frozen=True, slots=True)
class _Value:
    """One blob value a put changed: its channel, new version and the serde's output."""

    channel: str
    version: str
    typ: str
    raw: bytes


class AsyncOpenPostgresCheckpointer(SyncMethods):
    """A LangGraph checkpointer on upstream ``langgraph-checkpoint-postgres``'s tables.

    Each operation takes its own connection from ``pool``; nothing serialises the saver.
    Every pooled connection must be in autocommit mode (``kwargs={"autocommit": True}``),
    or the first operation raises [`PoolConfigError`][open_postgres_checkpointer.PoolConfigError].
    The first operation also checks upstream's migration ledger and the saver's own
    (``opc_migrations``), and raises [`MigrationError`][open_postgres_checkpointer.MigrationError]
    unless both are at the heads this saver knows; ``setup()`` brings a database there.

    The synchronous methods (``get_tuple``, ``list``, ``put`` and the rest) are for other threads
    than the event loop's, such as the one LangGraph runs a plain ``def`` node or tool of an async
    graph in: a graph called there with ``subgraph.invoke()`` inherits this saver. Each runs its async
    twin on the event loop of the saver's async calls and waits for it. They raise
    [`CheckpointerError`][open_postgres_checkpointer.CheckpointerError] on that loop's own thread,
    where the wait would never end, and when the loop is not running
    ([ADR-0083](adr/0083-sync-calls-on-the-async-saver.md)). Code without an event loop uses
    [`OpenPostgresCheckpointer`][open_postgres_checkpointer.OpenPostgresCheckpointer].

    Patches are on by default. ``full_copies_only=True`` writes only rows
    upstream's saver can read, and still reads patches: a fleet deploys with it everywhere,
    then turns patches on. ``base_cache_bytes`` bounds the full copies
    held in memory (and fetched on a cache miss) to patch against; ``0`` disables both
    base caching and patching while still compressing full copies and pending writes.

    In the saver's own methods, serializing stored values, compressing, patching
    and decoding them run on one thread per saver, never on the event loop, so zstd's large, short-lived buffers
    come from one allocator arena instead of one per worker thread. Conversations of 1 MiB or
    more have a second thread, so that the others do not wait for them
    ([ADR-0101](adr/0101-large-conversations-have-a-codec-thread-of-their-own.md)). Pending writes
    serialize on the event loop, and a call's small writes compress there
    too ([ADR-0049](adr/0049-small-pending-writes-on-the-event-loop.md)). The checkpoint's
    inline JSON (numbers, booleans and short texts stay there, if JSON can hold them and the
    serializer is no `EncryptedSerializer`)
    and its metadata are encoded and decoded by psycopg on the event loop, as upstream's
    are. glibc may still keep freed buffers
    in the process; an operator who needs the resident size close to the cache bound can
    set `MALLOC_MMAP_THRESHOLD_=131072` in the environment (the saver never changes
    allocator settings itself).

    Lifecycle: use `async with` (or [`from_conn_string`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.from_conn_string])
    or call `await saver.aclose()` on shutdown after active runs have finished. `aclose()`
    marks the saver closed immediately (refusing new calls and any in-flight call's next
    codec or database step with [`CheckpointerError`][open_postgres_checkpointer.CheckpointerError]
    without partial writes or bare `CancelledError`), drains already-queued codec jobs, and
    leaves a caller-owned `pool` open.

    Args:
        pool: `psycopg_pool.AsyncConnectionPool` handing out autocommit connections.
            A single `AsyncConnection`, which upstream's saver takes, raises `TypeError`
            ([ADR-0042](adr/0042-pool-only-constructors.md)).
        serde: Optional checkpoint serializer (defaults to LangGraph's `JsonPlusSerializer`).
        full_copies_only: When True, write only plain `langgraph-checkpoint-postgres` rows
            (useful during rolling deploys) while still reading patches.
        base_cache_bytes: Byte bound on the in-memory LRU cache of full-copy bases and
            on the largest base fetched on a cache miss (default 64 MiB). ``0`` disables
            both base caching and patching: writes store zstd-compressed full copies
            (unlike ``full_copies_only=True``, which writes plain upstream-readable rows),
            while reads still decode existing patches without building cached bases.
        patch_config: Write-side compression and patching thresholds and zstd level
            ([`PatchConfig`][open_postgres_checkpointer.PatchConfig]; defaults to
            `DEFAULT_PATCH_CONFIG`).
        schema: The schema the tables are in, which every statement then names. The
            connection's `search_path` is neither used nor changed, so savers with different
            schemas can share a pool, also behind PgBouncer in transaction mode. `setup()`
            creates the schema if it is missing. None (default) leaves the tables to the
            `search_path` ([ADR-0105](adr/0105-schema-setting.md)).
    """

    def __init__(
        self,
        pool: AsyncConnectionPool[AsyncConnection[Any]],
        *,
        serde: SerializerProtocol | None = None,
        full_copies_only: bool = False,
        base_cache_bytes: int = DEFAULT_BASE_CACHE_BYTES,
        patch_config: _patch.PatchConfig | None = None,
        schema: str | None = None,
    ) -> None:
        # Upstream's saver also takes one connection or a sync pool, so a swapped class
        # name reaches here.
        if isinstance(pool, (AsyncConnection, Connection, ConnectionPool)):
            msg = (
                "pool must be a psycopg_pool.AsyncConnectionPool, not "
                f"{type(pool).__name__}: each operation takes its own connection from it. "
                "For a single connection, use from_conn_string(conn_string, max_size=1), or "
                "lend it to a saver with a pool: on_connection(conn); "
                "for synchronous code, use OpenPostgresCheckpointer.from_conn_string(conn_string)."
            )
            raise TypeError(msg)
        if schema is not None:
            _schema.quoted(schema)  # raises for a name no schema can have
        super().__init__(serde=serde)
        self.pool = pool
        self.schema = schema
        self.full_copies_only = full_copies_only
        self.patch_config = (
            _patch.DEFAULT_PATCH_CONFIG if patch_config is None else patch_config
        )
        # Small pending writes compress on the event loop, whose lag budget (ADR-0049) was
        # measured at the default level, so no writes take a higher one (ADR-0053).
        self._writes_config = replace(
            self.patch_config, compression_level=_patch.COMPRESSION_LEVEL
        )

        # The latest full copy per channel, to patch new values against; LRU, byte-bounded.
        # A per-process speed-up only: every patch names its base row, which the database
        # must hold.
        self._shared_cache = _patch.BaseCache(
            base_cache_bytes, min_base_bytes=self.patch_config.min_base_bytes
        )

        # Shared mutable state across this saver and with_allowlist() clones: the codec
        # threads (they keep zstd off the event loop and in one malloc arena each), closed
        # flag, patching-off switch, and whether migration ledgers were confirmed current.
        self._codec_state = _CodecState()
        # Set on a with_allowlist() clone and by on_connection(): the saver that owns the
        # codec threads, kept alive as long as this one is, because its __del__ shuts them down.
        self._owner: AsyncOpenPostgresCheckpointer | None = None
        _savers.add(self)

    def __del__(self) -> None:
        # no _owner: __init__ failed before it made the codec state
        if getattr(self, "_owner", self) is None and not self._codec_state.closed:
            msg = (
                f"unclosed {type(self).__name__}; use 'async with' or call "
                "'await saver.aclose()' to shut down its codec worker threads"
            )
            warnings.warn(msg, ResourceWarning, stacklevel=2, source=self)
            self._codec_state.shutdown(wait=False)

    @override
    def with_allowlist(
        self, extra_allowlist: Collection[tuple[str, ...]]
    ) -> BaseCheckpointSaver[str]:
        """Clone with a stricter msgpack allowlist; the clone shares this saver's codec
        threads without owning their shutdown, and keeps the owning saver alive."""
        clone = super().with_allowlist(extra_allowlist)
        if clone is not self:
            cast("AsyncOpenPostgresCheckpointer", clone)._owner = self._owner or self
        return clone

    @asynccontextmanager
    async def on_connection(self, conn: AsyncConnection[Any]) -> AsyncGenerator[Self]:
        """A saver like this one whose calls run on ``conn``, a connection the caller holds, for
        as long as the block lasts::

            async with app_pool.connection() as conn, saver.on_connection(conn) as mine:
                async with conn.transaction():
                    await conn.execute("DELETE FROM chats WHERE id = %s", (chat_id,))
                    await mine.adelete_thread(chat_id)

        It shares this saver's codec threads, base cache and counters, so making one for each
        run or request costs next to nothing. Its calls take the connection one after the
        other, and wait for it as long as for one of the saver's pool. Leaving the block waits
        for the call that runs, and refuses every later one, so that a run's late task cannot
        use a connection that somebody else has by then.

        **In a transaction of the caller** (one is open on ``conn``, or it is in pipeline mode or
        not in autocommit mode) every call becomes part of it: what it stored is there once the
        caller commits, and gone after a rollback. In a pipeline without a transaction a delete,
        copy or fork commits by itself, and with it what the pipeline was sent before.

        - A save stores full copies and no patches: Postgres checks that a patch's full copy is
          there only at the commit, when it is too late to store the value whole. Nothing the
          transaction reads or stores is remembered for later saves.
        - The thread's head row stays locked until the transaction ends, and other saves to
          the thread wait for it. Keep the transaction short.
        - Saves, deletes, copies and forks need the isolation level READ COMMITTED, Postgres's
          default.
        - Refused, since they need transactions of their own: ``setup``, the other ``aprune``
          strategies, ``adelete_for_runs``, the sweeps, and in ``ext`` export, import, rewind,
          verify, digest and status.
        - A database error leaves the transaction unusable, as any statement's does. A
          refused save (``ThreadConflictError``) does not.

        Outside a transaction it works as on a pool of one connection, patches included. Only
        ``ext.aexport_thread_stream`` and ``ext.aarchive_expired`` are refused there too: they
        keep the connection while their reader takes the next piece.

        Use it on the event loop this saver runs on. While one of its calls runs, leave the
        connection alone: do not send it a statement of your own, begin or end a transaction,
        or call another saver you lent it to. A graph saves in the background while its nodes
        run, so its nodes need another connection for statements of their own: a save that
        becomes part of a node's transaction is gone after its rollback
        ([ADR-0102](adr/0102-a-saver-on-a-connection-the-caller-holds.md)).

        Raises:
            TypeError: ``conn`` is not a psycopg ``AsyncConnection``.
        """
        given = cast("object", conn)
        if not isinstance(given, AsyncConnection):
            msg = f"conn must be a psycopg.AsyncConnection, not {type(given).__name__}"
            raise TypeError(msg)
        self._check_open()
        held = _connection.HeldConnection(conn, self.pool.timeout)
        saver = copy(self)
        saver.pool = cast("Any", held)
        saver._owner = self._owner or self
        saver._saver_loop = SaverLoop()
        _savers.add(saver)
        try:
            yield saver
        finally:
            await held.end()

    def _check_open(self, *, check_pool: bool = False) -> None:
        """Raise PoolClosed or CheckpointerError if this saver (or its pool) is closed, or was
        in use in the process this one was forked from (`_after_fork_in_child`)."""
        self._saver_loop.refuse_forked()
        if check_pool and self.pool.closed:
            if self._held is not None:
                raise CheckpointerError(_connection.GIVEN_BACK)
            msg = f"the pool {self.pool.name!r} is not open: it was closed, or never opened"
            raise PoolClosed(msg)
        if self._codec_state.closed and (check_pool or not self.pool.closed):
            msg = "this AsyncOpenPostgresCheckpointer is closed"
            raise CheckpointerError(msg)

    async def __aenter__(self) -> Self:
        self._saver_loop.refuse_forked()
        if self._codec_state.closed:
            msg = "this AsyncOpenPostgresCheckpointer is closed"
            raise CheckpointerError(msg)
        self._saver_loop.remember()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Shut down this saver's codec threads and release its cached bases.

        Marks the saver closed immediately and drains already-queued codec jobs instead of
        cancelling them: finish active runs before closing. Any later call, and any
        in-flight call that reaches another codec or database step, raises
        [`CheckpointerError`][open_postgres_checkpointer.CheckpointerError] having written
        nothing (never a bare ``CancelledError``); a call already past its final check
        finishes atomically without repopulating the base cache.

        Idempotent: calling it more than once is a no-op. Leaves ``self.pool`` open,
        since callers who passed a pool own its lifecycle. Calling it on a clone returned
        by ``with_allowlist`` is a no-op so the owning saver stays usable.
        """
        if self._owner is not None or self._codec_state.closed:
            return
        self._codec_state.closed = True
        self._shared_cache.clear()
        shutdown = self._codec_state.shutdown
        # Not the default executor: synchronous calls that wait for this loop can hold all of
        # its threads.
        closer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="opc-close")
        try:
            # Drain queued jobs instead of cancelling them: cancelling a future turns it
            # into a bare CancelledError on callers (e.g. a TaskGroup or LangGraph).
            await asyncio.get_running_loop().run_in_executor(closer, shutdown)
        except RuntimeError:
            # No thread can be started to wait on: the interpreter is exiting (an atexit
            # hook) and has already joined the codec threads.
            shutdown(wait=False)
        except BaseException:
            shutdown(wait=False)
            raise
        finally:
            closer.shutdown(wait=False)

    @classmethod
    @asynccontextmanager
    async def from_conn_string(
        cls,
        conn_string: str,
        *,
        serde: SerializerProtocol | None = None,
        full_copies_only: bool = False,
        base_cache_bytes: int = DEFAULT_BASE_CACHE_BYTES,
        patch_config: _patch.PatchConfig | None = None,
        schema: str | None = None,
        min_size: int | None = None,
        max_size: int | None = None,
        pool_kwargs: Mapping[str, Any] | None = None,
        conn_kwargs: Mapping[str, Any] | None = None,
    ) -> AsyncGenerator[Self]:
        """A saver on its own pool of autocommit connections to ``conn_string``; the pool
        and the saver's codec threads close on exit.

        ``min_size`` and ``max_size`` size the pool (defaulting to a fixed pool of 4, or
        ``min(4, max_size)`` when only ``max_size < 4`` is given). ``pool_kwargs`` are
        forwarded to ``AsyncConnectionPool`` (refusing ``open``, ``kwargs``, ``min_size``
        and ``max_size``). Unless ``pool_kwargs`` specifies ``check``, the pool installs
        a zero-RTT socket-readability check on checkout that falls back to
        ``AsyncConnectionPool.check_connection`` on EOF/RST/activity (and sweeps other
        dead pooled sockets on failure); pass ``pool_kwargs={"check": None}`` to disable
        it or ``pool_kwargs={"check": AsyncConnectionPool.check_connection}`` to ping on
        every checkout. ``conn_kwargs`` are forwarded to each connection (and the
        startup probe), keeping ``prepare_threshold=0``, TCP keepalives
        (``keepalives=1``, ``keepalives_idle=30``, ``keepalives_interval=10``,
        ``keepalives_count=3``), ``tcp_user_timeout=60000``, ``connect_timeout=10``, and
        ``application_name="open-postgres-checkpointer"`` by default (respecting values
        already set in ``conn_string``, ``conn_kwargs``, or ``PGCONNECT_TIMEOUT`` /
        ``PGAPPNAME``), and requiring ``autocommit=True``.

        Opens and closes one connection first, so a bad ``conn_string`` raises psycopg's
        ``OperationalError`` at once, not the pool's ``PoolTimeout`` on the first operation.
        """
        if base_cache_bytes < 0:
            msg = f"base_cache_bytes must be non-negative; got {base_cache_bytes!r}"
            raise ValueError(msg)
        async with (
            _connection.open_pool(
                conn_string,
                min_size=min_size,
                max_size=max_size,
                pool_kwargs=pool_kwargs,
                conn_kwargs=conn_kwargs,
            ) as pool,
            cls(
                pool,
                serde=serde,
                full_copies_only=full_copies_only,
                base_cache_bytes=base_cache_bytes,
                patch_config=patch_config,
                schema=schema,
            ) as saver,
        ):
            yield saver

    def stats(self) -> SaverStats:
        """This saver's counters since it was created: base cache, wire skips, patch and
        full-copy writes, fence refusals and foreign-key retries
        ([`SaverStats`][open_postgres_checkpointer.SaverStats]). A non-atomic snapshot,
        safe to call from any thread, also after the saver closed."""
        cache, state = self._shared_cache, self._codec_state
        return SaverStats(
            base_cache_hits=cache.hits,
            base_cache_misses=cache.misses,
            base_cache_evictions=cache.evictions,
            wire_skip_hits=state.wire_skip_hits,
            patch_writes=state.patch_writes,
            full_copy_writes=state.full_copy_writes,
            thread_conflicts=state.thread_conflicts,
            fk_retries=state.fk_retries,
        )

    @property
    def _held(self) -> _connection.HeldConnection | None:
        """The connection the caller lent this saver (`on_connection`)."""
        pool: object = self.pool
        return pool if isinstance(pool, _connection.HeldConnection) else None

    @property
    def _in_transaction(self) -> bool:
        """Whether what a call stores now is the caller's to commit or roll back."""
        held = self._held
        return held is not None and held.in_transaction

    @property
    def _base_cache(self) -> _patch.BaseCache:
        """What this saver remembers of the database. In the caller's transaction that is
        nothing: a rollback would make it false, and a patch on it could fail their commit."""
        return self._empty_cache() if self._in_transaction else self._shared_cache

    def _empty_cache(self) -> _patch.BaseCache:
        return _patch.BaseCache(0, min_base_bytes=self.patch_config.min_base_bytes)

    def _cache_for_call(self) -> Callable[[], _patch.BaseCache]:
        """``_base_cache`` for a call that waits, which asks for it anew at each use.

        The caller's transaction can begin or end meanwhile: a run saves in the background
        while its nodes use the connection, and a cancelled run leaves calls behind. Once a
        statement of this saver was part of one, what the call found or stored may be rolled
        back, and it gets an empty cache."""
        held, first = self._held, self._base_cache
        if held is None:
            return lambda: first
        joined = held.joined
        return lambda: first if held.joined == joined else self._empty_cache()

    @property
    def _full_copies(self) -> bool:
        """Whether puts write only upstream's rows: by choice, or since `rehydrate`."""
        return self.full_copies_only or self._codec_state.patching_off

    @property
    def _can_cache(self) -> bool:
        """Whether this saver may insert bases into ``_base_cache``."""
        return not self._full_copies and not self._codec_state.closed

    def _is_long_text(self, channel: str, value: object) -> bool:
        """Whether ``value`` is a text stored as a value of its own (ADR-0096). A saver that
        holds no bases stores none: it could not tell later that the text is stored."""
        return (
            type(value) is str  # not a str Enum, which the serde would restore as one
            and len(value) >= _patch.MIN_TEXT_CHARS
            and self._can_cache
            and _is_cacheable_channel(channel)
            and self.patch_config.min_base_bytes
            <= _utf8_len(value)
            <= self._base_cache.bound
        )

    def _dump(self, value: Any) -> tuple[str, bytes]:
        """The serde's ``(type, bytes)`` for ``value``, in bytes nothing else can change.

        LangGraph's serde returns a ``bytearray`` value itself, and a node may grow it while
        the put waits for the database. The stored full copy would then differ from the base
        held for it, and no other saver could read the patches made against that base.
        """
        typ, raw = self.serde.dumps_typed(value)
        _patch.refuse_reserved_type(typ)
        return typ, bytes(raw)  # no copy when it is `bytes` already

    @property
    def _encrypts(self) -> bool:
        return isinstance(self.serde, EncryptedSerializer)

    def _inline_wins(self, stored: object, inline: object) -> bool:
        """Whether a checkpoint whose JSON has ``inline`` was given that, and not ``stored``,
        the value stored for the channel's version: a text (ADR-0096), or with an
        ``EncryptedSerializer`` any that the JSON is no copy of (ADR-0100)."""
        return type(stored) is str or (
            self._encrypts
            and isinstance(stored, (str, int, float, bool))
            # `repr`: 5 and 5.0 are equal, and so are 1 and True
            and repr(_from_jsonb(stored)) != repr(inline)
        )

    def _dump_scalar(self, value: str | float) -> tuple[str, bytes]:
        """`_dump` for a text or number that an ``EncryptedSerializer`` encrypts. LangGraph's
        serde takes no int of more than 64 bits, but reads one from the JSON it once wrote."""
        if type(value) is not int or -(2**63) <= value < 2**64:
            return self._dump(value)
        cipher, raw = cast("EncryptedSerializer", self.serde).cipher.encrypt(
            json.dumps(value).encode()
        )
        typ = f"json+{cipher}"
        self.serde.loads_typed((typ, raw))  # raises for a serde that reads no JSON
        return typ, raw

    async def _on_codec_thread(
        self, fn: Callable[[], _T], *, size: int = 0, large: bool = False
    ) -> _T:
        """Run ``fn`` on the saver's codec thread, with the caller's context variables, and
        return its result. A serializer may read them: a cipher its tenant's key, say. It runs
        on the one for large conversations if it handles ``size`` serialized bytes of one, or
        ``large`` says so."""
        # After from_conn_string exits, the pool and codec threads are shut down: raise
        # PoolClosed, as a database call would, before checking saver-closed.
        self._check_open(check_pool=True)
        return await self._codec_job(fn, large=large or size >= _LARGE_BYTES)

    def _codec_job(self, fn: Callable[[], _T], *, large: bool) -> asyncio.Future[_T]:
        executor = self._codec_state.lane_for(large=large).executor
        loop = asyncio.get_running_loop()
        try:
            return loop.run_in_executor(
                executor, copy_context().run, partial(without_stop_iteration, fn)
            )
        except RuntimeError as e:
            if not _refused_at_exit(executor, e):
                raise
        done: asyncio.Future[_T] = loop.create_future()
        done.set_result(fn())
        return done

    async def setup(self) -> None:
        """Run upstream's migrations, then ours, past their recorded heads.

        When both are current it only reads the two ledgers, so a role without ``CREATE``
        on the schema can call it at boot. When migrations need to run, ``setup()``
        temporarily clears any session ``statement_timeout``, ``lock_timeout`` and
        ``transaction_timeout`` for the migration pass (so short application timeouts do
        not preempt its 1 s DDL lock retries or cancel backfills and ``CREATE INDEX
        CONCURRENTLY``) and restores the prior values on exit
        ([ADR-0055](adr/0055-migration-inherited-timeouts.md)).

        A saver with ``schema`` looks at that schema alone. If it is missing, ``setup()`` creates
        it, for which the role needs ``CREATE`` on the database.

        Raises:
            MigrationError: a ledger is ahead of the heads this saver knows, or setup()
                timed out waiting for the migration lock, colliding with upstream's
                setup(), or waiting for a table an open transaction holds.
        """
        self._check_open()
        self._saver_loop.remember()
        # Not _connection: its ledger check refuses a database that is behind, which is
        # the database this method is for.
        async with self.pool.connection() as conn:
            _connection.require_autocommit(conn)
            await migrate(_schema.in_schema(conn, self.schema))
        self._codec_state.migrations_checked = True

    @asynccontextmanager
    async def _connection(
        self, *, joins: bool = False
    ) -> AsyncGenerator[AsyncConnection[Any]]:
        """A pooled autocommit connection; the saver's first one also checks the ledgers.
        With ``joins``, one the caller lent can be in a transaction of theirs."""
        self._check_open()
        self._saver_loop.remember()
        held = self._held
        async with (
            self.pool.connection() if held is None else held.connection(joins=joins)
        ) as conn:
            if held is None:
                _connection.require_autocommit(conn)
            conn = _schema.in_schema(conn, self.schema)  # itself without a schema
            if not self._codec_state.migrations_checked:
                await check_head(conn)
                self._codec_state.migrations_checked = True
            yield conn

    async def _fetch(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[DictRow]:
        """Run one statement; every row as a dict, bytea as raw bytes."""
        return await self._run_statement(query, params, dict_row)

    async def _fetch_tuples(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[tuple[Any, ...]]:
        """Run one statement; every row as a positional tuple, bytea as raw bytes."""
        return await self._run_statement(query, params, tuple_row)

    async def _run_statement(
        self,
        query: LiteralString,
        params: Mapping[str, Any],
        row_factory: AsyncRowFactory[_Row],
    ) -> list[_Row]:
        """Run one statement in a transaction of its own.

        Where a database or role defaults to ``repeatable read`` or ``serializable``, a
        statement that meets a row changed since its snapshot fails, and wrote nothing: a
        run's own parallel writes share the thread's head row. It is sent once more, at READ
        COMMITTED, where it waits for the row and checks it again (ADR-0085). In the caller's
        transaction it has failed that one, which only they can repeat.
        """
        statement = _sql.shorten(query, params)

        async def send(conn: AsyncConnection[Any]) -> list[_Row]:
            async with conn.cursor(binary=True, row_factory=row_factory) as cur:
                await cur.execute(*statement)
                return await cur.fetchall()

        try:
            async with self._connection(joins=True) as conn:
                return await send(conn)
        except SerializationFailure:
            if self._in_transaction:
                raise
            async with self._connection() as conn, _connection.read_committed(conn):
                return await send(conn)

    # ── writes ──────────────────────────────────────────────────────────────

    async def _require_read_committed(self) -> None:
        """Raise ``CheckpointerError`` in a transaction of the caller at another isolation
        level. Its snapshot can show a parent that was pruned since, and a put that goes on
        from it would be stored without the values it did not change."""
        if self._in_transaction:
            async with self._connection(joins=True) as conn:
                await _connection.require_read_committed(conn)

    @override
    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """Store a checkpoint and its changed values in one statement.

        The fence: a read of this saver hands out a token, and LangGraph passes it on to
        every put of the run. A put in the root namespace that carries a token is admitted
        only when one of these holds:

        - it continues from the thread's head (its parent is the head), and the run put or
          claimed that head itself or read the thread when it was as it is now;
        - no writer of ours has moved the head or stored a task's writes since the read,
          and the put starts from the checkpoint that read returned (time travel, or a
          deliberate fork);
        - it retries a put that already committed (the head is already this checkpoint);
        - the thread has no head row, the read found none either, and the put starts
          from the checkpoint that read returned.

        All but the retry also need the parent checkpoint to still exist. A put without a
        token, or in a subgraph's namespace, is admitted, as upstream's is. The exception is
        a root put without a token, as a thread's first run sends, that names versions not
        in `new_versions` and whose parent is gone: it was deleted under the run.

        Raises:
            ThreadConflictError: the fence refused the put; nothing was written and the
                saver does not retry it.
            CheckpointerError: a channel is a `TranscriptChannel`, which this saver does not
                support; nothing was written. With an `EncryptedSerializer` also: a text,
                number or boolean has no version, or was changed under a version that is
                stored. Nothing was written then either, unless `new_versions` names that
                version: the checkpoint is stored, and the channel keeps the value it had.
        """
        await self._require_read_committed()
        cache = self._cache_for_call()
        configurable = config.get("configurable", {})
        thread_id = configurable["thread_id"]
        checkpoint_ns = configurable["checkpoint_ns"]

        # 1. Split the values. As upstream: primitives stay inline in the checkpoint
        # row, everything else goes to checkpoint_blobs, and a _DeltaSnapshot leaves a
        # `true` marker inline. Unlike upstream, a long text and a primitive that jsonb
        # cannot hold are stored as blobs too, and so is every primitive but None when the
        # serde encrypts, since the checkpoint row is readable (ADR-0100). Copies, so the
        # caller's checkpoint is never changed.
        inline_values: dict[str, Any] = {}
        blob_values: dict[str, Any] = {}
        encrypts = self._encrypts
        encrypted: dict[str, str | int | float] = {}
        for k, v in checkpoint["channel_values"].items():
            if isinstance(v, _DeltaSnapshot):
                inline_values[k] = True
                if k in new_versions:
                    blob_values[k] = v
            elif (
                encrypts
                and isinstance(v, (str, int, float, bool))
                and not (isinstance(v, str) and _utf8_len(v) < 0)
            ):
                encrypted[k] = blob_values[k] = _as_json(v)
            elif v is None or (
                isinstance(v, (str, int, float, bool)) and _fits_jsonb(v)
            ):
                version = str(checkpoint["channel_versions"].get(k))
                held = cache().text((thread_id, checkpoint_ns, k))
                other_version = held is None or held[0] != version
                # not a subclass of `str`: it may have no hash
                same = (
                    not other_version and type(v) is str and held == (version, hash(v))
                )
                if (
                    k in new_versions
                    and str(new_versions[k]) == version
                    and (other_version or same)
                    and self._is_long_text(k, v)
                ):
                    blob_values[k] = v
                elif not same:
                    # Also a long text that is not known to be stored (the thread may be
                    # older than ADR-0096) or that differs from the one stored for its
                    # version, whose row stays: a read takes this one.
                    inline_values[k] = v
            elif isinstance(v, _TRANSCRIPT_TYPES):
                # It carries only the entries this checkpoint adds, so stored as a value
                # it could never be read back. Upstream's serde refuses it; others may not.
                msg = (
                    f"channel {k!r} is a TranscriptChannel, which this saver does not "
                    "support: nothing of this checkpoint was stored. Use `add_messages` or "
                    "a DeltaChannel for it"
                )
                raise CheckpointerError(msg)
            elif k in new_versions:
                blob_values[k] = v
        row_checkpoint = checkpoint.copy()
        row_checkpoint["channel_values"] = inline_values

        # 2 & 3. Serialize and encode the blob values this put changed in one codec-thread
        # hop whenever their bases are already held in memory (the common warm-cache path).
        # Unchanged channels are already stored under their current version, but for encrypted
        # ones that an earlier saver left in its checkpoints' JSON.
        parent_id: str | None = configurable.get("checkpoint_id")
        scalars: dict[str, _patch.ScalarId] = {}
        versions = new_versions
        if encrypted:
            scalars, unsent, readable = await self._encrypted_ids(
                config, checkpoint, encrypted, new_versions
            )
            for k in readable:
                inline_values[k] = encrypted[k]
                del scalars[k]
            versions = {**new_versions, **unsent}
        changed = [k for k in versions if k in blob_values]
        values: list[_Value] = []
        pre_encoded: list[tuple[_Value, _patch.Encoded]] = []
        ready_bases: dict[str, _patch.Base] = {}
        cached_bases: dict[str, _patch.Base] = {}

        if changed:
            # Snapshot held bases on the event loop before entering a codec thread
            # (BaseCache is event-loop-only).
            scope = (thread_id, checkpoint_ns)
            full_copies = self._full_copies
            patch_config = self.patch_config
            if not full_copies:
                for k in changed:
                    if k in encrypted:
                        continue  # stored as it is
                    if (base := cache().get((thread_id, checkpoint_ns, k))) is not None:
                        cached_bases[k] = base
                        cache().hits += 1
                    elif _is_cacheable_channel(k):
                        cache().misses += 1

            def dump_and_encode() -> tuple[
                list[_Value],
                dict[str, _patch.Encoded],
                dict[str, int],
                dict[str, _patch.Base],
            ]:
                vals: list[_Value] = []
                done: dict[str, _patch.Encoded] = {}
                missing_limits: dict[str, int] = {}
                built_bases: dict[str, _patch.Base] = {}
                # One value at a time: compressing a large one while the serialized bytes
                # of all the others wait would raise the put's peak memory.
                for k in changed:
                    dump = self._dump_scalar if k in encrypted else self._dump
                    v = _Value(k, str(versions[k]), *dump(blob_values[k]))
                    vals.append(v)
                    if full_copies or k in encrypted:
                        continue
                    if (
                        k not in cached_bases
                        and _is_cacheable_channel(k)
                        and parent_id is not None
                        and len(v.raw) >= patch_config.min_patch_bytes
                        and (
                            limit := min(
                                cache().bound,
                                _patch.max_base_len(
                                    len(v.raw), patch_config.patch_fraction
                                ),
                            )
                        )
                        >= patch_config.min_base_bytes
                    ):
                        missing_limits[k] = limit
                        continue
                    encoded, built = self._encode_values([v], cached_bases)
                    done |= encoded
                    built_bases |= built
                return vals, done, missing_limits, built_bases

            values, done, missing_limits, ready_bases = await self._on_codec_thread(
                dump_and_encode, large=scope in self._codec_state.large
            )
            if sum(len(v.raw) for v in values) >= _LARGE_BYTES:
                self._codec_state.note_size(scope, large=True)

            # Cold-cache miss: fetch missing parent bases, then decode them and encode the
            # waiting channels together in one second codec hop (two hops total, not three).
            if missing_limits and not self._full_copies and parent_id is not None:
                (
                    fetched_bases,
                    missing_done,
                    missing_bases,
                ) = await self._fetch_and_encode_missing(
                    thread_id,
                    checkpoint_ns,
                    parent_id,
                    [v for v in values if v.channel in missing_limits],
                    missing_limits,
                )
                cached_bases |= fetched_bases
                done |= missing_done
                ready_bases |= missing_bases

            # A value with no entry is written plain: full-copies mode, patching turned off
            # concurrently during hop #1, or an encrypted primitive.
            pre_encoded = [
                (v, done.get(v.channel) or _patch.Encoded(v.typ, v.raw, None))
                for v in values
            ]

        # 4. Write the checkpoint and its values in one statement, behind the fence.
        token = _head_token(configurable, thread_id)
        params: dict[str, Any] = {
            # str(token.seq) keeps OID 0 (TEXT) for both None and ints so psycopg prepares
            # PUT_SQL once instead of splitting across int2/int4/int8/NULL variants.
            "token_seq": None if token is None else str(token.seq),
            "token_at": None if token is None else token.checkpoint_id,
            # `alist`'s tokens have no read id. What such a token names stands in for it, so
            # the fence can tell the puts that go on from this one.
            "read_id": None
            if token is None
            else token.read_id or f"{token.seq}:{token.checkpoint_id}",
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "channels": [v.channel for v in values],
            "versions": [v.version for v in values],
            "checkpoint_id": checkpoint["id"],
            "parent_checkpoint_id": parent_id,
            # Admitted whatever the thread holds: no token, and every version it names is
            # new, as from a caller copying checkpoints one by one. Any other put relies on
            # values stored before, so it needs its parent to still be there. (So does a
            # DeltaChannel whose value is in the parent's writes, which this cannot see.)
            "unfenced": token is None
            and (
                parent_id is None
                or checkpoint["channel_versions"].keys() <= new_versions.keys()
            ),
            "checkpoint": Jsonb(row_checkpoint),
            "metadata": Jsonb(get_serializable_checkpoint_metadata(config, metadata)),
        }
        # No per-(thread, ns) gate: LangGraph chains a run's puts itself; concurrent runs meet
        # the fence in PUT_SQL.
        patched_on = {
            v.channel: cached_bases[v.channel]
            for v, e in pre_encoded
            if e.base_version is not None
        }
        try:
            stored, xid = await self._store(params, pre_encoded, patched_on)
        except (ForeignKeyViolation, NotNullViolation):
            # A base was deleted or replaced (a prune, another process) after this writer
            # last saw it; the database refused the patch and nothing was written, the head
            # move included, so the retry meets the fence afresh.
            self._codec_state.fk_retries += 1
            for v in values:
                cache().drop((thread_id, checkpoint_ns, v.channel))
            stored, xid, ready_bases = await self._store_again(
                params, pre_encoded, patched_on, ready_bases
            )
        patches = sum(1 for _, e in stored if e.base_version is not None)
        self._codec_state.patch_writes += patches
        self._codec_state.full_copy_writes += len(stored) - patches

        # 5. Only now, after the commit, do new full copies become bases (the base cache holds
        # only bases the database has): a base the database never stored would make every
        # later patch against it fail.
        # - Internal channels (`__start__`, `__pregel_tasks`) are never cached or patched.
        # - Checked again, not repeated from step 2: _store turns patching off when
        #   `rehydrate` refused the put, and then no later put patches at all.
        if self._can_cache:
            for v, e in stored:
                key = (thread_id, checkpoint_ns, v.channel)
                value = blob_values[v.channel]
                text = (v.version, hash(value)) if type(value) is str else None
                if e.base_version is not None:
                    cache().count_patch(key, e.base_version, len(e.blob), text)
                elif (new_base := ready_bases.get(v.channel)) is not None:
                    cache().put(key, replace(new_base, xid=xid, text=text))
                else:
                    # An internal channel, or a value below patch_config.min_base_bytes or
                    # past the cache bound.
                    cache().drop(key)
        if encrypts:
            # A version that was stored before keeps its value. After a put that is sent again
            # that is this one, unless the checkpoint was changed in between.
            inserted = {v.channel for v, _ in stored}
            kept = {
                v.channel: v.version
                for v in values
                if v.channel in scalars and v.channel not in inserted
            }
            if kept:
                found = await self._stored_scalars(thread_id, checkpoint_ns, kept)
                for k, scalar in found.items():
                    if scalar != scalars[k]:
                        msg = (
                            f"checkpoint {checkpoint['id']!r} was stored again, but channel "
                            f"{k!r} keeps the value it had. {_STORED_ONCE}"
                        )
                        raise CheckpointerError(msg)
            cache().note_scalars((thread_id, checkpoint_ns, checkpoint["id"]), scalars)
        return {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

    async def _encrypted_ids(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        values: Mapping[str, str | float],
        new_versions: ChannelVersions,
    ) -> tuple[dict[str, _patch.ScalarId], ChannelVersions, set[str]]:
        """How to store ``values``, a checkpoint's texts, numbers and booleans to encrypt: their
        ids, the versions of those to send beside the new ones, and the channels whose value
        stays readable in the JSON, as it already is in a stored checkpoint.

        Raises ``CheckpointerError`` for a value that no read would return: one without a
        version, or one changed under a version that is stored with another value.
        """
        configurable = config.get("configurable", {})
        scope: tuple[str, str] = (
            configurable["thread_id"],
            configurable["checkpoint_ns"],
        )
        parent_id: str | None = configurable.get("checkpoint_id")
        channel_versions = checkpoint["channel_versions"]
        ids: dict[str, _patch.ScalarId] = {}
        for channel, value in values.items():
            version = channel_versions.get(channel)
            if version is None:
                msg = (
                    f"channel {channel!r} has a value but no version, so no read would find "
                    "the encrypted value: nothing of this checkpoint was stored"
                )
                raise CheckpointerError(msg)
            ids[channel] = _patch.scalar_id(str(version), value)

        # 1. What is new is sent, and what the parent is known to have stored is not.
        held = (parent_id and self._base_cache.scalars((*scope, parent_id))) or {}
        unknown = {
            channel: scalar[0]
            for channel, scalar in ids.items()
            if str(new_versions.get(channel)) != scalar[0]
            and held.get(channel) != scalar
        }
        if not unknown:
            return ids, {}, set()
        # 2. The database tells for the others: the parent, or the checkpoint itself when it is
        #    saved again, may be older than ADR-0100, or not have been read, or be changed.
        stored = await self._stored_scalars(*scope, unknown)
        unsent = {k: channel_versions[k] for k in unknown if k not in stored}
        changed = {k for k, scalar in stored.items() if scalar != ids[k]}
        if not changed:
            return ids, unsent, set()
        # 3. Another value is stored for the version. This one may be from the JSON of one of
        #    those checkpoints, or of any other: a copy names the parent of what it copies.
        readable: set[str] = set()
        for statement in (_sql.INLINE_VALUES_OF_SQL, _sql.INLINE_VALUES_SQL):
            rows = await self._fetch(
                statement,
                {
                    "thread_id": scope[0],
                    "checkpoint_ns": scope[1],
                    "checkpoint_ids": [parent_id, checkpoint["id"]],
                    "channels": list(changed),
                    "versions": [ids[k][0] for k in changed],
                },
            )
            readable |= {
                r["channel"]
                for r in rows
                if stored[r["channel"]] is not None  # else a read takes what is stored
                and _patch.is_scalar(r["value"])
                and _patch.scalar_id(ids[r["channel"]][0], r["value"])
                == ids[r["channel"]]
            }
            if readable == changed:
                return ids, unsent, readable
        msg = (
            f"the value of channel {min(changed - readable)!r} changed, but its version did "
            f"not. {_STORED_ONCE}: nothing of this checkpoint was stored"
        )
        raise CheckpointerError(msg)

    async def _stored_scalars(
        self, thread_id: str, checkpoint_ns: str, versions: Mapping[str, str]
    ) -> dict[str, _patch.ScalarId | None]:
        """The ids of what is stored under ``versions``, by channel: ``None`` for anything but
        a text, a number or a boolean. Upstream stored an enum whole up to 2.0.22, and stores an
        ``empty`` row for a version without a value: its id is that of no value."""
        rows = await self._fetch(
            _sql.STORED_VALUES_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "channels": list(versions),
                "versions": list(versions.values()),
            },
        )

        if not rows:
            return {}

        def decode() -> dict[str, _patch.ScalarId | None]:
            stored = _patch.Stored(
                {
                    (thread_id, checkpoint_ns, r["channel"], r["version"]): (
                        _patch.Encoded(r["type"], r["blob"], r["base_version"])
                    )
                    for r in rows
                }
            )
            ids: dict[str, _patch.ScalarId | None] = {}
            for channel, version in versions.items():
                key = (thread_id, checkpoint_ns, channel, version)
                if (row := stored.rows.get(key)) is None:
                    continue
                if row.typ == "empty":  # a read skips it, and takes the JSON's value
                    ids[channel] = _patch.scalar_id(version, None)
                    continue
                value = self.serde.loads_typed(stored.raw(key))
                ids[channel] = (
                    _patch.scalar_id(version, _as_json(value))
                    if isinstance(value, (str, int, float, bool))
                    else None
                )
            return ids

        return await self._on_codec_thread(decode, size=_patch.rows_size(rows))

    def _encode_values(
        self, values: Sequence[_Value], bases: Mapping[str, _patch.Base]
    ) -> tuple[dict[str, _patch.Encoded], dict[str, _patch.Base]]:
        """Encode each value against its base in ``bases`` (if any); also the full-copy base
        to cache of each value stored whole."""
        config = self.patch_config
        done: dict[str, _patch.Encoded] = {}
        built_bases: dict[str, _patch.Base] = {}
        for v in values:
            enc = _patch.encode(
                v.typ, v.raw, bases.get(v.channel), v.version, config=config
            )
            done[v.channel] = enc
            if (
                enc.base_version is None
                and _is_cacheable_channel(v.channel)
                and config.min_base_bytes <= len(v.raw) <= self._base_cache.bound
            ):
                built_bases[v.channel] = _patch.Base.from_raw(
                    v.version, v.raw, len(enc.blob)
                )
        return done, built_bases

    async def _fetch_and_encode_missing(
        self,
        thread_id: str,
        checkpoint_ns: str,
        parent_id: str,
        missing_values: Sequence[_Value],
        missing_limits: Mapping[str, int],
    ) -> tuple[
        dict[str, _patch.Base], dict[str, _patch.Encoded], dict[str, _patch.Base]
    ]:
        """Fetch parent bases for ``missing_values``, decode them and encode the values in
        one codec-thread hop. Returns those bases, then what `_encode_values` returns."""
        cache = self._cache_for_call()
        channels = [v.channel for v in missing_values]
        # read before the wait: a read of a small old checkpoint can change it meanwhile
        large = (thread_id, checkpoint_ns) in self._codec_state.large
        # A base's stored size never exceeds its serde size, so the statement can leave out
        # every base over the limit without reading it. Int8 pins limits to OID 1016
        # (int8[]) so BASES_SQL stays a single prepared statement.
        rows = await self._fetch(
            _sql.BASES_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": parent_id,
                "channels": channels,
                "limits": [Int8(missing_limits[k]) for k in channels],
            },
        )

        def decode_and_encode() -> tuple[
            dict[str, _patch.Base],
            dict[str, _patch.Encoded],
            dict[str, _patch.Base],
        ]:
            fetched: dict[str, _patch.Base] = {}
            for r in rows:
                channel, typ, blob = r["channel"], r["type"], r["blob"]
                if typ.startswith(_patch.PATCH_PREFIX):
                    continue  # a base is always a full copy
                full_len = _patch.full_len(typ, blob)
                # The same floor BaseCache.put keeps: zstd refuses a prefix under
                # 8 bytes, and a patch on a tiny base is never kept.
                too_small = full_len < self.patch_config.min_base_bytes
                if too_small or full_len > missing_limits[channel]:
                    continue
                raw = _patch.decode(typ, blob, None, "a base")[1]
                fetched[channel] = _patch.Base.from_raw(
                    r["version"], raw, len(blob), r["xid"]
                )

            done, built_bases = self._encode_values(missing_values, fetched)
            return fetched, done, built_bases

        fetched, done, built_bases = await self._on_codec_thread(
            decode_and_encode, large=large
        )
        # Committed parent rows: holding them in the base cache before this put commits is
        # safe.
        if self._can_cache:
            for channel, base in fetched.items():
                cache().put((thread_id, checkpoint_ns, channel), base)
        return fetched, done, built_bases

    async def _store_again(
        self,
        params: dict[str, Any],
        encoded: list[tuple[_Value, _patch.Encoded]],
        bases: Mapping[str, _patch.Base],
        ready_bases: dict[str, _patch.Base],
    ) -> tuple[list[tuple[_Value, _patch.Encoded]], str | None, dict[str, _patch.Base]]:
        """Write a put again whose patches on ``bases`` the database refused: as it was when
        the stored rows still hold the bases' bytes (``compact`` rewrites a row and keeps its
        value), else as full copies. Returns what `_store` does, then the put's new bases."""
        cache = self._cache_for_call()
        scope = (params["thread_id"], params["checkpoint_ns"])
        # before the wait, as in `_fetch_and_encode_missing`
        large = scope in self._codec_state.large
        rows = await self._fetch(
            _sql.HELD_BASES_SQL,
            {
                "thread_id": params["thread_id"],
                "checkpoint_ns": params["checkpoint_ns"],
                "channels": list(bases),
                "versions": [b.version for b in bases.values()],
                # a full copy is never stored in more bytes than the value has
                "limits": [Int8(b.raw_len) for b in bases.values()],
            },
        )

        def rewritten() -> dict[str, _patch.Base]:
            same: dict[str, _patch.Base] = {}
            for r in rows:
                base = bases[r["channel"]]
                with suppress(PatchError):  # it is a patch now, or damaged
                    _, raw = _patch.decode(r["type"], r["blob"], None, "a base")
                    if (kept := base.on_new_row(raw, r["xid"])) is not None:
                        same[r["channel"]] = kept
            return same

        same = await self._on_codec_thread(rewritten, large=large)
        if same and len(same) == len(bases):
            with suppress(ForeignKeyViolation, NotNullViolation):  # changed once more
                stored, xid = await self._store(params, encoded, same)
                if self._can_cache:
                    for channel, base in same.items():
                        cache().put((*scope, channel), base)
                return stored, xid, ready_bases
        values = [v for v, _ in encoded]
        done, ready_bases = await self._on_codec_thread(
            lambda: self._encode_values(values, {}), large=large
        )
        stored, xid = await self._store(
            params, [(v, done[v.channel]) for v in values], {}
        )
        return stored, xid, ready_bases

    async def _store(
        self,
        params: dict[str, Any],
        encoded: list[tuple[_Value, _patch.Encoded]],
        bases: Mapping[str, _patch.Base],
    ) -> tuple[list[tuple[_Value, _patch.Encoded]], str | None]:
        """Write one put, whose patches were made against ``bases``; returns each value the
        statement inserted, and the `xmin` their rows got (None when it inserted none).
        Raises ``ThreadConflictError`` when the fence refused the put, and
        ``ForeignKeyViolation`` or ``NotNullViolation`` when a base is not stored as held."""
        # Loops at most twice: a put refused because `rehydrate` turned patching off is
        # written again as upstream's rows.
        while True:
            to_write = (
                [(v, _patch.Encoded(v.typ, v.raw, None)) for v, _ in encoded]
                if self._full_copies
                else encoded
            )
            patched = [(v, e) for v, e in to_write if e.base_version is not None]
            rows = await self._fetch(
                _sql.GENERATION_0_PUT_SQL
                if _locks_its_parent(params)
                else _sql.PUT_SQL,
                {
                    **params,
                    "types": [e.typ for _, e in to_write],
                    # Non-empty list[bytes] keeps OID 1001 (_bytea, BINARY) so psycopg
                    # prepares PUT_SQL once; PUT_SQL filters the placeholder via
                    # `b.channel IS NOT NULL` when `channels` is empty.
                    "blobs": [e.blob for _, e in to_write] or [b""],
                    "patch_channels": [v.channel for v, _ in patched],
                    "base_versions": [e.base_version for _, e in patched],
                    "base_xids": [bases[v.channel].xid for v, _ in patched],
                    "ours": any(
                        e.typ.startswith(_patch.OUR_PREFIX) for _, e in to_write
                    ),
                },
            )
            refusal = rows[0]["refusal"] if rows else None
            if refusal != "patching_off":
                break
            # nothing was written; the retry writes upstream's rows, which hold no tag
            # of ours, so the switch does not refuse it
            self._turn_patching_off()
        if refusal == "fenced":
            if params["token_seq"] is None:
                msg = (
                    f"thread {params['thread_id']!r}: the put goes on from checkpoint "
                    f"{params['parent_checkpoint_id']!r}, which no longer exists: it was "
                    "deleted while this run was going on, by a delete, a sweep or a rewind. "
                    "The put was refused and wrote nothing. Run the turn again from its "
                    "input. If a sweep deleted the thread, its idle period is shorter than "
                    "the run's longest node."
                )
            else:
                msg = (
                    f"thread {params['thread_id']!r}: the put from "
                    f"{params['parent_checkpoint_id']!r} was refused and wrote nothing: "
                    f"{await self._why_fenced(params['thread_id'])} Under the default "
                    'durability="async" the run\'s nodes may already have run, and their '
                    'side effects are lost from the thread; durability="sync" stops a run at '
                    "its refused put."
                )
            self._codec_state.thread_conflicts += 1
            raise ThreadConflictError(msg)
        inserted = {(r["channel"], r["version"]) for r in rows}
        return (
            [(v, e) for v, e in to_write if (v.channel, v.version) in inserted],
            rows[0]["xid"] if rows else None,
        )

    @override
    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        """Save the outputs one task produced during a step (its *pending writes*).

        LangGraph calls this as each task of a step finishes, before the step's next
        checkpoint exists. If the step fails or is interrupted, a resumed run replays these
        saved writes instead of running the finished tasks again.

        Each write is a ``(channel, value)`` pair. All of them go into ``checkpoint_writes``
        in one SQL statement (upstream sends one per write), keyed by the checkpoint the
        step started from (``config``'s ``checkpoint_id``), the task's id and the write's
        index, so either every write of the task is stored or none is.

        A thread with no head row gets one, so a thread whose only rows are writes still
        expires ([`asweep_expired`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.asweep_expired]);
        an existing head row is left as it is for unfenced writes.

        Root-namespace writes carrying an ``aget_tuple`` fence token are fenced via a
        per-read claim (ADR-0047): the first write of a run claims the thread's head,
        subsequent writes of the same run (including parallel ``Send`` tasks and
        ``__interrupt__`` after ``__resume__``) stay admitted, and a concurrent run that
        read the thread before the latest of them (ADR-0074) is refused with
        [`ThreadConflictError`][open_postgres_checkpointer.ThreadConflictError] without
        writing anything. Subgraph writes and tokenless calls are not fenced.

        Raises:
            ThreadConflictError: another run claimed or moved the thread head since this
                run read it; nothing was written.
        """
        if not writes:
            return
        await self._require_read_committed()
        upsert = any(channel in WRITES_IDX_MAP for channel, _ in writes)
        # A special channel has one index, so its last write counts. Upstream sends one
        # statement per write; one statement may not touch a row twice.
        by_idx = {
            WRITES_IDX_MAP.get(channel, position): (channel, value)
            for position, (channel, value) in enumerate(writes)
        }

        # Each write in upstream's exact form, serialized on the event loop;
        # only compressing a large call's writes goes to the codec thread (ADR-0049).
        dumped = [self._dump(v) for _, v in by_idx.values()]

        def plain() -> list[_patch.Encoded]:
            return [_patch.Encoded(t, raw, None) for t, raw in dumped]

        def compressed() -> list[_patch.Encoded]:
            # A write has no base, so it is never a patch: compressed as a full copy when
            # that is smaller. The version only matters against a base.
            return [
                _patch.encode(t, raw, None, version="", config=self._writes_config)
                for t, raw in dumped
            ]

        size = sum(len(raw) for _, raw in dumped)
        if self._full_copies:
            encoded = plain()
        elif size <= _INLINE_WRITES_BYTES:
            encoded = compressed()
        else:
            encoded = await self._on_codec_thread(compressed, size=size)
        configurable = config.get("configurable", {})
        thread_id: str = configurable["thread_id"]
        token = _head_token(configurable, thread_id)
        params = {
            "token_seq": None if token is None else str(token.seq),
            "token_at": None if token is None else token.checkpoint_id,
            "read_id": None if token is None else token.read_id,
            "thread_id": thread_id,
            "checkpoint_ns": configurable["checkpoint_ns"],
            "checkpoint_id": configurable["checkpoint_id"],
            "task_id": task_id,
            "task_path": task_path,
            # Int4 pins idx to OID 1007 (int4[]) so writes statements stay one prepared plan.
            "idx": [Int4(i) for i in by_idx],
            "channels": [c for c, _ in by_idx.values()],
        }
        if _locks_its_parent(params):
            query = (
                _sql.GENERATION_0_UPSERT_WRITES_SQL
                if upsert
                else _sql.GENERATION_0_INSERT_WRITES_SQL
            )
        else:
            query = _sql.UPSERT_WRITES_SQL if upsert else _sql.INSERT_WRITES_SQL
        # Loops at most twice: a call refused because `rehydrate` turned patching off
        # wrote nothing, and is written again as upstream's rows, which hold no tag of
        # ours, so the switch does not refuse them.
        while True:
            if self._full_copies:  # by choice, or since `rehydrate` turned patching off
                encoded = plain()
            rows = await self._fetch(
                query,
                {
                    **params,
                    "types": [e.typ for e in encoded],
                    "blobs": [e.blob for e in encoded],
                    "ours": any(e.typ.startswith(_patch.OUR_PREFIX) for e in encoded),
                },
            )
            refusal = rows[0]["refusal"]
            if refusal != "patching_off":
                break
            self._turn_patching_off()
        if refusal == "fenced":
            msg = (
                f"thread {thread_id!r}: pending writes for {params['checkpoint_id']!r} were "
                f"refused and wrote nothing: {await self._why_fenced(thread_id)}"
            )
            self._codec_state.thread_conflicts += 1
            raise ThreadConflictError(msg)

    async def _why_fenced(self, thread_id: str) -> str:
        """Why the fence refused a run's put or write, and what to do, for its error. It names
        every cause: the head row does not tell a delete from another run, since a subgraph's
        save makes the row anew and upstream's delete leaves it."""
        try:
            head = await self._fetch(_sql.HEAD_SQL, {"thread_id": thread_id})
            now = f" (its head is now {head[0]['head_id'] if head else None!r})"
        except Error:  # no connection free, say: the caller has to know of the refusal
            now = ""
        return (
            "since the thread was read for this run, another run saved to it or it was "
            f"deleted, in whole or in part{now}. Read it again with a config that "
            "holds only the thread_id and go on from there; a config kept from before a "
            "delete is refused every time. A node that calls a graph on its own run's "
            "thread_id must pass it the node's config, or the two runs refuse each other."
        )

    def _turn_patching_off(self) -> None:
        """Called when the database refused a put or write because `rehydrate` turned
        patching off. For good: puts now write as in full-copies mode, which never reads
        or fills the base cache, so the cache is cleared to free its memory."""
        self._codec_state.patching_off = True
        self._shared_cache.clear()

    @override
    async def adelete_thread(self, thread_id: str) -> None:
        """Delete every checkpoint, stored value and write of ``thread_id``, and its head
        row, so a run that read the thread before is refused at its next put.

        One transaction: it first waits for any put or write holding the thread's head row,
        or for this saver's first run on a thread only `langgraph-checkpoint-postgres` wrote,
        so the delete includes what they commit. Rarely, it can miss one: when this saver's
        first writes to a thread are two parallel unfenced ones (or subgraph puts), a delete
        between their two commits does not wait for the second. What that one stored stays,
        and `asweep_expired` does not find it until something writes to the thread again.
        On a thread only `langgraph-checkpoint-postgres` wrote, what a subgraph or a call
        without a head token stores during the delete can stay too, and a sweep finds that.
        Deleting the thread once more removes either.

        Raises:
            psycopg.errors.DeadlockDetected: a prune of the same thread (``aprune``,
                ``adelete_for_runs``) ran at the same moment, or, rarely, this saver's first
                run on a thread only `langgraph-checkpoint-postgres` wrote. That run can get
                the error instead. Nothing was deleted, and retrying is safe.
        """
        await self.aprune([thread_id], strategy="delete")

    @override
    async def aprune(
        self,
        thread_ids: Sequence[str],
        *,
        strategy: str = "keep_latest",
        keep_last: int | None = None,
    ) -> None:
        """Delete checkpoints of ``thread_ids`` that a retention strategy does not keep.

        Strategies:

        - ``"delete"`` removes every row of the threads, in one transaction, as
          ``adelete_thread`` does. The other strategies never touch a thread's head row.
        - ``"keep_latest"`` keeps, per namespace, the latest checkpoint, as upstream's
          ``prune`` does.
        - ``"keep_latest"`` with ``keep_last=N`` thins instead: per namespace, the latest
          ``N`` plus the latest checkpoint of each run, by the ``run_id`` in checkpoint
          metadata (it is there only when the caller passed it in config ``metadata`` or
          ``configurable``).

        Always kept (``"keep_latest"``, either way):

        - As upstream does, a pre-v4 kept checkpoint's parent that holds its pending sends.
        - A subgraph call's namespace is deleted together with the root checkpoint the call
          started from.
        - What a kept checkpoint reads: every stored value it names with each patch's full
          copy.
        - On a ``DeltaChannel`` thread, the ancestors its history walks back to each
          channel's snapshot, with their writes, so a ``DeltaChannel`` thread is pruned, not
          refused. A checkpoint kept only as such an ancestor reads back its own stored
          values, but not necessarily its own ``DeltaChannel`` history.
        - A kept checkpoint whose parent is deleted is left with no parent.

        Concurrency:

        - Each thread is pruned in its own transaction on one snapshot of it, so a run
          appending to the thread meanwhile is safe; forking or replaying from a checkpoint
          being deleted is not, as upstream's.
        - A thread another transaction changes meanwhile fails whole, leaving the threads
          before it pruned, and retrying is safe.
        - It fails with ``psycopg.errors.SerializationFailure`` when the transaction changed
          a row this one changes (a second prune, say).
        - It fails with ``psycopg.errors.ForeignKeyViolation`` when a writer committed a
          patch against a full copy this one deletes (the foreign key's check reads the
          latest snapshot).
        - It, or a delete of the same thread running meanwhile, fails with
          ``psycopg.errors.DeadlockDetected`` when each waits for rows the other locked.

        Raises:
            TypeError: ``thread_ids`` is a single string.
            ValueError: an unknown ``strategy``, ``keep_last`` with a strategy other than
                ``"keep_latest"``, or ``keep_last`` below 1.
        """
        if isinstance(thread_ids, str):
            msg = "thread_ids must be a sequence of thread IDs, not a str"
            raise TypeError(msg)
        if strategy not in ("keep_latest", "delete"):
            msg = f"Unknown prune strategy: {strategy!r}"
            raise ValueError(msg)
        if keep_last is not None and strategy != "keep_latest":
            msg = f"keep_last applies only to strategy='keep_latest', not {strategy!r}"
            raise ValueError(msg)
        if keep_last is not None and keep_last < 1:
            msg = f"keep_last must be at least 1; got {keep_last!r}"
            raise ValueError(msg)
        threads = list(dict.fromkeys(str(t) for t in thread_ids))
        if not threads:
            return
        self._shared_cache.drop_threads(set(threads))
        if strategy == "delete":
            params = {"thread_ids": threads}
            async with (
                self._connection(joins=True) as conn,
                _connection.read_committed(conn),
                _connection.one_round_trip(conn),
            ):
                await conn.execute(_sql.DELETE_ROOTS_SQL, params)
                await conn.execute(_sql.DELETE_LOCK_SQL, params)
                await conn.execute(_sql.DELETE_THREADS_SQL, params)
            return
        for thread_id in threads:
            await self._retain(thread_id, partial(keep_latest, keep_last=keep_last))

    @override
    async def adelete_for_runs(self, run_ids: Sequence[str]) -> None:
        """Delete the checkpoints of the given runs, in every thread and namespace, with
        their writes.

        Matching: a checkpoint belongs to a run when its metadata's ``run_id`` is one of
        ``run_ids``; LangGraph puts it there only when the caller passed ``run_id`` in
        config ``metadata`` (or ``configurable``), so a plain ``invoke`` has none. Each
        affected thread then goes as ``aprune``'s keep_latest does, with every checkpoint
        of another run kept: a subgraph call goes with its root checkpoint, and a kept
        checkpoint whose parent is deleted is left with no parent.

        Not an erasure guarantee:

        - What a kept checkpoint reads stays: a deleted checkpoint's full copy while a kept
          patch rests on it, and on a ``DeltaChannel`` thread every checkpoint, deleted run
          or not, that a kept checkpoint's history walks through back to its snapshot.
        - The newest checkpoint of a subgraph with a history of its own
          (``checkpointer=True``) stays while the thread's newest root checkpoint does: the
          subgraph goes on from it, whichever run stored it. To delete the newest run and
          older ones, name them in one call; otherwise that checkpoint can be left behind.
        - A copied thread (``acopy_thread``) carries its source's run ids, so its
          checkpoints match too.
        - The stored values each namespace's newest checkpoint names stay even when that
          checkpoint goes: a subgraph's put, or one without a token, may commit a checkpoint
          after the thread's snapshot that names them without writing them again. They stay
          until a later prune or delete deletes a checkpoint of the thread, or the thread is
          deleted; a thread left with no checkpoint keeps them until ``adelete_thread``, and
          ``acopy_thread`` refuses it as a target until then.

        Beside a live run:

        - Deleting a run that is not a thread's newest leaves a run going on from the newest
          alone. A fork from an older checkpoint being deleted is unsafe, as for ``aprune``.
        - When a thread's newest root checkpoint goes, a run that read the thread before is
          refused at its next root put or write with ``ThreadConflictError``, whichever
          checkpoint it read. On a thread `langgraph-checkpoint-postgres` created after
          ``setup()``, and this saver has neither written nor seeded, a run whose first put
          or write comes just before the delete, or is under way, may not be refused, nor one
          that reads the thread then. Either can lose its ``DeltaChannel`` values.
        - A subgraph with a history of its own is not refused. When the thread's newest root
          checkpoint goes under a run that has saved none of its own yet, as with
          ``durability="exit"`` or in the first step after a resume, that run is refused,
          but what its subgraph saved can lack its older ``DeltaChannel`` values.

        The count matched and deleted is logged at INFO.

        Raises:
            TypeError: ``run_ids`` is a single string.
            psycopg.errors.SerializationFailure: a run wrote to a thread while its newest
                root checkpoint was being deleted. It also raises what ``aprune`` raises when
                another transaction changes the thread. That thread is left as it was, those
                before it stay done, and calling again is safe.
        """
        if isinstance(run_ids, str):
            msg = "run_ids must be a sequence of run IDs, not a str"
            raise TypeError(msg)
        runs = {str(r) for r in run_ids}
        if not runs:
            return
        thread_rows = await self._fetch(_sql.RUN_THREADS_SQL, {"run_ids": list(runs)})
        # The policy appends each thread's count of matched checkpoints, for the log line.
        matched_per_thread: list[int] = []

        def policy(rows: Sequence[DictRow]) -> set[tuple[str, str]]:
            matched_rows = [r for r in rows if r["run_id"] in runs]
            matched_per_thread.append(len(matched_rows))
            kept = {_checkpoint_key(r) for r in rows if r["run_id"] not in runs}
            # The next run of a subgraph with a history of its own (`checkpointer=True`: no
            # task id in its namespace) goes on from its newest checkpoint, whichever run
            # stored it. It stays while the thread's newest root checkpoint does (ADR-0077).
            newest = {r["checkpoint_ns"]: r["checkpoint_id"] for r in reversed(rows)}
            if ("", newest.get("")) in kept:
                kept |= {(ns, i) for ns, i in newest.items() if ":" not in ns}
            return kept

        self._shared_cache.drop_threads({row["thread_id"] for row in thread_rows})
        deleted = 0
        for row in thread_rows:
            deleted += await self._retain(row["thread_id"], policy)
        _log.info(
            "delete_for_runs: %d checkpoints of %d runs matched in %d threads; %d checkpoints "
            "deleted (a matched checkpoint a kept one reads stays, as does the one a "
            "checkpointer=True subgraph goes on from, while the thread's newest root "
            "checkpoint stays; a subgraph call goes with its root)",
            sum(matched_per_thread),
            len(runs),
            len(thread_rows),
            deleted,
        )

    async def _retain(
        self,
        thread_id: str,
        policy: Callable[[Sequence[DictRow]], set[tuple[str, str]]],
        *,
        dry_run: bool = False,
    ) -> int:
        """Delete the checkpoints of ``thread_id`` that neither ``policy`` keeps nor a kept
        one reads, in one snapshot; returns how many were deleted.

        ``policy`` picks ``(checkpoint_ns, checkpoint_id)`` keys from the thread's
        checkpoints (``_sql.RETAIN_CHECKPOINTS_SQL`` rows, newest first per namespace).
        With ``dry_run`` it stops before its first write, so it locks no row, and returns how
        many it would have deleted.
        """
        async with (
            self._connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=dict_row) as cur,
        ):
            # 1. Read the thread's checkpoints and let the policy pick what it keeps.
            params: dict[str, Any] = {"thread_id": thread_id}
            async with _connection.one_round_trip(conn):
                await conn.execute(_sql.SNAPSHOT_SQL)
                await cur.execute(_sql.RETAIN_CHECKPOINTS_SQL, params)
            rows = await cur.fetchall()
            kept = policy(rows)

            # 2. Keep the ancestors each kept checkpoint's DeltaChannel history walks.
            # Skip completely on plain-channel threads or when nothing is kept.
            delta_kept = [
                key
                for r in rows
                if r["has_delta"] and (key := _checkpoint_key(r)) in kept
            ]
            if delta_kept:
                params["kept_ns"] = [ns for ns, _ in delta_kept]
                params["kept_ids"] = [i for _, i in delta_kept]
                # Unprepared, so Postgres plans each statement knowing its arrays' sizes.
                await cur.execute(_sql.RETAIN_CHAINS_SQL, params, prepare=False)
                kept |= set(map(_checkpoint_key, await cur.fetchall()))

            # 3. Keep the parent that holds a kept pre-v4 checkpoint's pending sends.
            kept |= {
                (r["checkpoint_ns"], r["sends_parent"])
                for r in rows
                if r["sends_parent"] is not None and _checkpoint_key(r) in kept
            }

            # 4. Drop each subgraph call whose root checkpoint goes. A call's namespace
            # has its task id after a ":"; it goes with the root checkpoint it started
            # from once that one is saved (langgraph/checkpoint/postgres/base.py:325-335).
            # Rows are newest first per namespace, so reversed, each namespace's newest
            # row is written last and stays.
            newest_by_ns = {r["checkpoint_ns"]: r for r in reversed(rows)}
            roots = [r["checkpoint_id"] for r in rows if r["checkpoint_ns"] == ""]
            saved_root_ids = set(roots)
            dropped_calls = {
                ns
                for ns, newest in newest_by_ns.items()
                if ":" in ns
                and newest["root"] in saved_root_ids
                and ("", newest["root"]) not in kept
            }
            kept = {(ns, i) for ns, i in kept if ns not in dropped_calls}

            # 5. Delete the rest, unless every checkpoint is kept. A set difference, not two
            # counts: kept can hold a sends parent that has writes but no checkpoint row.
            gone = set(map(_checkpoint_key, rows)) - kept
            if dry_run or not gone:
                return len(gone)
            # When the newest root checkpoint goes, a run going on from it is refused.
            newest_left = next((i for i in roots if ("", i) in kept), None)
            if roots and newest_left != roots[0]:
                params["head_id"] = newest_left
                await cur.execute(_sql.RETAIN_HEAD_SQL, params)
            params["kept_ns"] = [ns for ns, _ in kept]
            params["kept_ids"] = [i for _, i in kept]
            params["calls"] = list(dropped_calls)
            await cur.execute(_sql.RETAIN_DELETE_SQL, params, prepare=False)
            row = await cur.fetchone()
            assert row is not None  # noqa: S101 -- the statement always returns one row
            return row["deleted"]

    async def _copy_rows(
        self,
        statement: LiteralString,
        source_thread_id: str,
        target_thread_id: str,
        operation: str,
        **extra: object,
    ) -> tuple[object, ...]:
        """Run a copy statement and return the columns it reports after its first three.

        ``statement`` is built on `_sql.copy_rows_sql` and returns ``occupied``,
        ``refused`` and ``copied`` first; ``extra`` holds its parameters besides ``source``
        and ``target``. ``operation`` names the caller in the errors, which are the ones
        `acopy_thread` documents.
        """
        params = {
            "source": str(source_thread_id),
            "target": str(target_thread_id),
            **extra,
        }
        target_exists_msg = (
            f"thread {target_thread_id!r} already exists; {operation} wrote nothing"
        )
        async with self._connection(joins=True) as conn:
            try:
                # tuple rows whatever the pool's row factory (upstream's pools use dict_row)
                async with (
                    _connection.read_committed(conn),
                    conn.cursor(row_factory=tuple_row) as cur,
                ):
                    async with _connection.one_round_trip(conn):
                        # 1. Wait for any other copy to the same target.
                        await conn.execute(_sql.COPY_LOCK_SQL, params)
                        # 2. Copy in one statement. It copies nothing when the target has
                        # rows (occupied), or when rehydrate has turned patching off and
                        # the rows to copy hold rows of ours (refused).
                        await cur.execute(statement, params)
                    occupied, refused, copied, *rest = cast(
                        "tuple[bool, bool, int, *tuple[object, ...]]",
                        await cur.fetchone(),
                    )
                    if not (occupied or refused):
                        # 3. Count the target's rows in a newer snapshot. A put to the
                        # target that the copy waited on (its head row) shows here but
                        # not in the copy's snapshot. Refuse, as if the put came first;
                        # raising here rolls the copy back.
                        await cur.execute(_sql.COPY_TARGET_ROWS_SQL, params)
                        (target_rows,) = cast("tuple[int]", await cur.fetchone())
                        if target_rows != copied:
                            raise ValueError(target_exists_msg)
            except UniqueViolation as e:  # a run's put to the target won the race
                raise ValueError(target_exists_msg) from e
        if occupied:
            raise ValueError(target_exists_msg)
        if refused:
            self._turn_patching_off()
            msg = (
                f"thread {source_thread_id!r} still holds rows in this saver's format "
                "(patches, compressed values or compressed pending writes), but "
                f"rehydrate has turned patching off; {operation} wrote nothing. Run "
                "rehydrate to the end first."
            )
            raise CheckpointerError(msg)
        return tuple(rest)

    @override
    async def acopy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """Copy every checkpoint, write and stored value of a thread to another thread.

        The copy keeps checkpoint ids, parents, namespaces and pending writes, and copies
        patches as patches, so each copied checkpoint reads back as its source does,
        ``DeltaChannel`` history included (the whole parent chain comes along). It reads
        one snapshot of the source: a run writing to it meanwhile is copied entirely or
        not at all. A copy that copies rows gives the target a head row of its own, at the
        source's newest root checkpoint under a new generation, so no token read from an
        earlier thread of the target's id admits a put to it. A source with no rows copies
        nothing and leaves the target as it was, its head row included.

        Raises:
            ValueError: the target thread already has rows, including when a concurrent
                copy to the same target won (copies to one target run one at a time) or a
                put to it committed while the copy ran.
            CheckpointerError: ``rehydrate`` has turned patching off but the source still
                holds rows of this saver's; finish ``rehydrate``, then copy.
        """
        await self._copy_rows(
            _sql.COPY_THREAD_SQL, source_thread_id, target_thread_id, "copy_thread"
        )

    async def asweep_expired(
        self,
        idle_for: timedelta,
        *,
        max_threads: int = 100,
        dry_run: bool = False,
        filter: dict[str, Any] | None = None,  # noqa: A002 -- alist's name
    ) -> SweepReport:
        """Delete whole threads that no root-namespace put or fenced root-namespace write
        ([`aput_writes`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aput_writes])
        of this saver touched for `idle_for`, on the database's clock; at most
        `max_threads` per call.

        The application calls it on a schedule of its choosing; the saver starts no task.
        Each thread goes in its own transaction, deleting what `adelete_thread` deletes,
        so a write that committed before the delete is deleted with it. The transactions
        share one pooled connection, given back between two threads whenever another
        client waits for one. Each first locks the thread's head row and checks it again.
        It skips, without waiting, a thread that:

        - a put is writing;
        - was written, deleted, re-created or given a longer period since this call picked it;
        - holds a root checkpoint newer than its head (`langgraph-checkpoint-postgres`
          wrote it, or puts committed out of id order). The thread's head moves to that
          checkpoint, and the thread is counted idle from now.

        With `filter`, only threads whose latest root checkpoint's metadata contains it
        (`@>`, as [`alist_threads`][open_postgres_checkpointer.alist_threads] matches) are
        candidates, so one sweep per tenant or plan gives each its own `idle_for`. A
        thread whose latest root checkpoint lacks the key, or that has none, is left
        alone. A sweep without `filter` takes every idle thread, whatever its metadata.

        A thread that [`aset_expiry`][open_postgres_checkpointer.ext.aset_expiry] gave a
        period of its own is judged by that one instead of `idle_for`, with or without
        `filter`. With `idle_for=timedelta.max` a sweep takes no other threads.

        With `dry_run=True` the call locks nothing and changes nothing. It reports the
        same candidates: `swept` counts those a sweep would delete, `skipped` those
        holding a newer root checkpoint, and `failed` is 0. A sweep can delete fewer: it
        also skips a candidate a put is writing or that changed since it was picked. A
        dry run never clears `more`, so do not call it in a loop.

        A database error, such as a lost connection or a pool with none to give back, is
        raised only while no thread is deleted yet. Later it ends the call, which returns its
        report with `more` true and logs the error, as no other call can name the threads that
        are gone; an error that lasts is raised by the next call. When a connection is lost
        while a delete commits, that thread may be gone and not named. A thread whose delete
        runs into the server's `statement_timeout` or `lock_timeout`, or that a foreign key of
        a table of your own refers to, does not end the call: it is counted in `failed` and
        logged, and the call goes on. If it then deleted none, it raises the first of these
        errors at its end, since the next call can pick the same threads.

        Cancelling a call leaves every thread swept or untouched. A thread swept under a
        running run is gone; that run's next put raises
        [`ThreadConflictError`][open_postgres_checkpointer.ThreadConflictError], so
        `idle_for` should exceed the longest run. Threads only
        `langgraph-checkpoint-postgres` wrote get a head row at `setup()` (counted idle
        from then), or at this saver's first write to them.

        Raises:
            ValueError: `idle_for` is negative or `max_threads` is below 1.
        """
        if idle_for < timedelta(0):
            msg = f"idle_for must be non-negative; got {idle_for!r}"
            raise ValueError(msg)
        if max_threads < 1:
            msg = f"max_threads must be at least 1; got {max_threads!r}"
            raise ValueError(msg)
        return await self._sweep_expired(
            idle_for,
            max_threads=max_threads,
            dry_run=dry_run,
            filter=filter,
            left_alone=None,
        )

    async def _sweep_expired(
        self,
        idle_for: timedelta,
        *,
        max_threads: int,
        dry_run: bool,
        filter: dict[str, Any] | None,  # noqa: A002 -- alist's name
        left_alone: set[str] | None,
    ) -> SweepReport:
        """One ``asweep_expired`` pass over the idle threads not in ``left_alone``.

        The threads this pass skips or fails to delete are added to ``left_alone``, so a
        caller that passes the same set to its next pass tries each thread once; a dry run
        adds every thread it reports. With None the next pass can pick them again, so one that
        deleted none raises the first error it logged. With a set, `pg_cancel_backend` is
        raised also after a delete: the next pass would go on with what an operator stopped.
        So is a statement timeout where `lc_messages` translates it, as the two then look alike.
        """
        raise_first = left_alone is None
        if left_alone is None:
            left_alone = set()
        # 1. Pick the idle threads, oldest first. One extra tells whether more wait.
        candidates = await self._fetch(
            _sql.SWEEP_CANDIDATES_MATCHING_SQL if filter else _sql.SWEEP_CANDIDATES_SQL,
            {
                "idle_for": idle_for,
                "limit": _sql.one_more(max_threads),
                "dry_run": dry_run,
                "filter": Jsonb(filter),  # only the matching statement names it
                "left_alone": list(left_alone),
            },
        )
        more = len(candidates) > max_threads
        candidates = candidates[:max_threads]
        if dry_run:
            left_alone.update(c["thread_id"] for c in candidates)
            sweepable = [c["thread_id"] for c in candidates if not c["has_newer_root"]]
            return SweepReport(
                swept=len(sweepable),
                skipped=len(candidates) - len(sweepable),
                failed=0,
                more=more,
                thread_ids=tuple(sweepable),
            )
        # 2. Delete each in its own transaction, on one connection while no client waits for
        # one: a sweep must not make a live put or read queue behind its other threads.
        skipped = failed = 0
        swept: list[str] = []
        first_error: Error | None = None
        remaining = deque(candidates)
        try:
            while remaining:
                async with self._connection() as conn:
                    while remaining:
                        # a held connection outlives neither the saver nor its pool
                        self._check_open(check_pool=True)
                        candidate = remaining.popleft()
                        thread_id = candidate["thread_id"]
                        try:
                            deleted = await self._sweep_thread(
                                conn, candidate, idle_for
                            )
                        except Error as e:
                            if not isinstance(e, CONFLICTS):
                                # By a table of the application's, not by a new patch: a put
                                # needs the head row, which the sweep holds.
                                if not (isinstance(e, REFERENCED) or timed_out(e)):
                                    raise
                                first_error = first_error or e
                                _log.warning(  # it can fail on every sweep
                                    "thread %r was not swept: %s", thread_id, e
                                )
                            failed += 1
                            left_alone.add(thread_id)
                        else:
                            if deleted:
                                swept.append(thread_id)
                            else:
                                skipped += 1
                                left_alone.add(thread_id)
                        # returned now, the pool gives it to whoever has waited longest
                        if self.pool.get_stats()["requests_waiting"]:
                            break
        except PoolClosed:
            raise  # the application closed it, as when the saver is closed
        except Error as e:
            # the report is the only thing that ever names the threads already deleted
            if not swept:
                raise
            _log.warning(
                "asweep_expired stopped after it deleted %d threads",
                len(swept),
                exc_info=True,
            )
            # a cancel, or a timeout whose translated message `timed_out` does not know
            if not raise_first and isinstance(e, QueryCanceled):
                raise
            more = True
        finally:
            # 3. Drop the swept threads' cached bases, in one scan of the cache. A base of
            # a swept thread held meanwhile is safe, as aput retries a patch whose base is
            # gone (for its `text` see rule 2 in the module docstring).
            self._shared_cache.drop_threads(set(swept))
        if raise_first and first_error is not None and not swept:
            raise first_error
        return SweepReport(
            swept=len(swept),
            skipped=skipped,
            failed=failed,
            more=more,
            thread_ids=tuple(swept),
        )

    async def _sweep_thread(
        self, conn: AsyncConnection[Any], candidate: DictRow, idle_for: timedelta
    ) -> bool:
        """Delete one sweep candidate in its own transaction; whether it was deleted."""
        # the candidate's thread_id, seq and touched_at, which the lock re-checks; never
        # the pre-lock has_newer_root, as the delete decides in its own snapshot
        params = {
            "thread_id": candidate["thread_id"],
            "seq": candidate["seq"],
            "touched_at": candidate["touched_at"],
            "idle_for": idle_for,
        }
        async with (
            _connection.read_committed(conn),
            conn.cursor(row_factory=tuple_row) as cur,
        ):
            await cur.execute(_sql.SWEEP_LOCK_SQL, params)
            # no row: a put holds the head row, or the thread changed since it was picked
            if await cur.fetchone() is None:
                return False
            await cur.execute(_sql.SWEEP_DELETE_SQL, params)
            (deleted,) = cast("tuple[bool]", await cur.fetchone())
            return deleted

    # ── reads ───────────────────────────────────────────────────────────────

    @override
    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """The checkpoint ``config`` names, or the latest of its thread and namespace.

        A root-namespace tuple's ``config`` and ``parent_config`` carry the fence's token
        (see [`aput`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aput]).
        """
        configurable = config.get("configurable", {})
        thread_id: str = configurable["thread_id"]
        checkpoint_ns: str = configurable.get("checkpoint_ns", "")
        checkpoint_id = get_checkpoint_id(config)
        cache = self._cache_for_call()
        # Snapshot cached Base objects on the event loop so warm reads can skip
        # transferring held full copies over the wire, reuse their pre-built ZstdDicts,
        # and skip priming channels whose base is already held.
        prime_bound = (
            None
            if self._full_copies or cache().bound < self.patch_config.min_base_bytes
            else cache().bound
        )
        cached_bases = (
            cache().scope_bases(thread_id, checkpoint_ns)
            if prime_bound is not None
            else {}
        )
        base_params: dict[str, Any] = {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": checkpoint_id,
            "limit": 1,
        }
        if cached_bases:
            rows = await self._fetch_tuples(
                _sql.GET_BY_ID_SKIP_SQL if checkpoint_id else _sql.GET_LATEST_SKIP_SQL,
                {
                    **base_params,
                    "skip_channels": list(cached_bases),
                    "skip_versions": [b.version for b in cached_bases.values()],
                },
            )
        else:
            rows = await self._fetch_tuples(
                _sql.GET_BY_ID_SQL if checkpoint_id else _sql.GET_LATEST_SQL,
                base_params,
            )
        if not rows:
            return None
        if cached_bases:
            for row in rows:
                if row[0] is not None:
                    for channel, _ in row[8] or ():
                        if channel in cached_bases:
                            cache().get((thread_id, checkpoint_ns, channel))
                    break
        large = _has_large_checkpoint(rows, cached_bases)
        self._codec_state.note_size((thread_id, checkpoint_ns), large=large)
        scalars: dict[str, Any] = {}
        try:
            tuples, primed = await self._on_codec_thread(
                lambda: self._load_page(
                    rows,
                    prime_bound=prime_bound,
                    cached_bases=cached_bases,
                    scalars=scalars,
                ),
                large=large,
            )
        except _patch.StaleCachedBaseError:
            # A cached base is not the stored row (stale cache entry); drop this scope's
            # cached bases and re-fetch full blobs from Postgres.
            for ch in cached_bases:
                cache().drop((thread_id, checkpoint_ns, ch))
            rows = await self._fetch_tuples(
                _sql.GET_BY_ID_SQL if checkpoint_id else _sql.GET_LATEST_SQL,
                base_params,
            )
            if not rows:
                return None
            scalars.clear()

            def reload() -> tuple[
                list[CheckpointTuple], list[tuple[_patch.ChannelKey, _patch.Base]]
            ]:
                tuples, primed = self._load_page(
                    rows, prime_bound=prime_bound, scalars=scalars
                )
                for i, (key, base) in enumerate(primed):
                    held = cached_bases.get(key[2])
                    if held is not None and held.version == base.version:
                        kept = held.on_new_row(base.prefix.dict_content, base.xid)
                        if kept is not None:
                            primed[i] = (key, replace(kept, text=base.text))
                return tuples, primed

            tuples, primed = await self._on_codec_thread(reload, large=large)
        else:
            if cached_bases:
                self._codec_state.wire_skip_hits += sum(map(_came_without_bytes, rows))
        if not tuples:
            return None
        # checked again: another task may have turned patching off or closed the saver
        if self._can_cache:
            # The run's own read primes its next put: each
            # value's full copy, or a patch's base, is what that put patches against.
            for channel_key, base in primed:
                cached = cache().get(channel_key)
                if cached is None or cached.version != base.version:
                    cache().put(channel_key, base)
                else:
                    cache().note_text(channel_key, base.version, base.text)
        if self._encrypts:
            read = tuples[0].checkpoint
            cache().note_scalars(
                (thread_id, checkpoint_ns, read["id"]),
                {
                    channel: _patch.scalar_id(
                        str(read["channel_versions"][channel]), value
                    )
                    for channel, value in scalars.items()
                },
            )
        return tuples[0]

    @override
    async def alist(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,  # noqa: A002 -- the base class's name
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> AsyncIterator[CheckpointTuple]:
        """Checkpoints newest first, in pages; each page reads each stored value once.

        Root-namespace tuples carry the fence's token, as
        [`aget_tuple`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aget_tuple]'s do.

        Without a ``checkpoint_ns`` in ``config`` (or with no ``config``) the matching
        checkpoints' keys are read first, in one statement, and held while the caller
        iterates: pass ``limit`` when listing a whole database this way.
        """
        # 1. The filter: one SQL predicate per argument given, ANDed.
        wheres: list[LiteralString] = []
        params: dict[str, Any] = {}
        if config:
            configurable = config.get("configurable", {})
            wheres.append("thread_id = %(thread_id)s")
            params["thread_id"] = configurable["thread_id"]
            if (checkpoint_ns := configurable.get("checkpoint_ns")) is not None:
                wheres.append("checkpoint_ns = %(checkpoint_ns)s")
                params["checkpoint_ns"] = checkpoint_ns
            if checkpoint_id := get_checkpoint_id(config):
                wheres.append("checkpoint_id = %(checkpoint_id)s")
                params["checkpoint_id"] = checkpoint_id
        if filter:
            wheres.append("metadata @> %(filter)s")
            params["filter"] = Jsonb(filter)
        if before is not None:
            wheres.append("checkpoint_id < %(before)s")
            params["before"] = get_checkpoint_id(before)
        where: LiteralString = " AND ".join(wheres) or "TRUE"
        if limit == 0:
            return

        # 2. How a page of rows becomes tuples, and where the next page starts.
        async def load(rows: list[tuple[Any, ...]]) -> list[CheckpointTuple]:
            if not rows:
                return []
            self._check_open(check_pool=True)
            page = self._iter_page(rows)
            lane = self._codec_state.lane_for(large=_has_large_checkpoint(rows))
            return await asyncio.wrap_future(lane.listed_pages.decode(page))

        def cursor(last_tuple: CheckpointTuple) -> dict[str, Any]:
            """The params of `_sql.AFTER`: the key of the last tuple yielded."""
            last = last_tuple.config.get("configurable", {})
            return {
                "after_id": last["checkpoint_id"],
                "after_thread": last["thread_id"],
                "after_ns": last["checkpoint_ns"],
            }

        # 3a. Across namespaces: no index orders checkpoints across namespaces, so a
        #     keyset page would read every row below its cursor. Read the keys once, then
        #     load a page at a time.
        if "checkpoint_ns" not in params:
            keys = await self._fetch_tuples(
                _sql.list_keys_sql(where), {**params, "limit": limit}
            )
            for start in range(0, len(keys), _LIST_PAGE_SIZE):
                page_keys = keys[start : start + _LIST_PAGE_SIZE]
                page = await load(
                    await self._fetch_tuples(
                        _sql.SELECT_BY_KEYS_SQL,
                        {
                            "threads": [key[0] for key in page_keys],
                            "nss": [key[1] for key in page_keys],
                            "ids": [key[2] for key in page_keys],
                        },
                    )
                )
                page.reverse()
                while page:  # popped, as in `_paged`
                    yield page.pop()
            return

        # 3b. In one thread and namespace: keyset pages, each starting after the last tuple yielded.
        async for checkpoint_tuple in self._paged(
            _sql.select_sql(where),
            _sql.select_sql(" AND ".join([*wheres, _sql.AFTER])),
            params,
            limit,
            load,
            cursor,
            fetch=self._fetch_tuples,
        ):
            yield checkpoint_tuple

    async def _paged(
        self,
        first: LiteralString,
        rest: LiteralString,
        params: dict[str, Any],
        limit: int | None,
        load: Callable[[list[_Row]], Awaitable[list[_T]]],
        cursor: Callable[[_T], dict[str, Any]],
        *,
        fetch: Callable[[LiteralString, Mapping[str, Any]], Awaitable[list[_Row]]],
    ) -> AsyncIterator[_T]:
        """Yield the items ``load`` makes of each page of rows, one statement a page.

        The first page runs ``first``. Each later page runs ``rest`` with the params
        ``cursor`` gives for the last item yielded, so it starts after that item. A page
        asks for ``_LIST_PAGE_SIZE`` rows, or fewer when ``limit`` leaves fewer items to
        yield. Stops after a page with fewer items than it asked for, or after ``limit``
        items. The pager of `alist` and `listing.alist_threads`.
        """
        if "filter" in params:  # the caller may change its dict between two pages
            params = {**params, "filter": Jsonb(_json_copy(params["filter"].obj))}
        query = first
        remaining = limit
        while True:
            if remaining == 0:
                return
            # a negative limit reaches Postgres and raises there, as upstream's does
            page_size = (
                _LIST_PAGE_SIZE
                if remaining is None
                else min(remaining, _LIST_PAGE_SIZE)
            )
            items = await load(await fetch(query, {**params, "limit": page_size}))
            if remaining is not None:
                remaining -= len(items)
            last_page = len(items) < page_size or remaining == 0
            if not last_page:
                params = {**params, **cursor(items[-1])}
                query = rest
            # Popped, and the rows above not named: else a whole page of values would stay in
            # memory while the caller works and the next page loads.
            items.reverse()
            while items:
                yield items.pop()
            if last_page:
                return

    def _load_page(
        self,
        rows: Sequence[tuple[Any, ...]],
        *,
        prime_bound: int | None = None,
        cached_bases: Mapping[str, _patch.Base] | None = None,
        scalars: dict[str, Any] | None = None,
    ) -> tuple[list[CheckpointTuple], list[tuple[_patch.ChannelKey, _patch.Base]]]:
        """Checkpoint tuples from one `_sql.select_sql` result, in the statement's order, and
        (when ``prime_bound`` is set for ``aget_tuple``) the bases to prime the cache with.
        ``scalars`` gets the stored values that are texts, numbers or booleans.

        Each row is a 17-tuple matching ``_sql._read_sql``:
        ``(n, thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint,
        metadata, head_seq, versions, pending_writes, pending_sends, channel, version,
        type, blob, base_version, xid)``. A *checkpoint row* has ``n`` set; a *value row* has
        ``n`` NULL.

        Raises ``StaleCachedBaseError`` when one of ``cached_bases`` is not the stored row.
        """
        checkpoint_rows, stored, xids = self._index_page(
            rows, prime_bound=prime_bound, cached_bases=cached_bases
        )
        scalars = {} if scalars is None else scalars
        tuples = [
            self._load_tuple(row, stored, mint_claim=True, scalars=scalars)
            for row in checkpoint_rows
        ]
        primed: list[tuple[_patch.ChannelKey, _patch.Base]] = []
        if prime_bound is not None and checkpoint_rows:
            row = checkpoint_rows[0]
            t_id: str = row[1]
            ns: str = row[2]
            held = cached_bases or {}
            for channel, version in row[8] or ():
                if not _is_cacheable_channel(channel):
                    continue
                key = (t_id, ns, channel, version)
                if key not in stored.rows or stored.rows[key].typ == "empty":
                    continue
                base_key = stored.base_key(key)
                held_base = held.get(channel)
                value = scalars.get(channel)
                text = (version, hash(value)) if type(value) is str else None
                if held_base is not None and held_base.version == base_key[3]:
                    if held_base.text != text:
                        primed.append(
                            ((t_id, ns, channel), replace(held_base, text=text))
                        )
                    continue
                if (
                    base := stored.as_base(
                        base_key,
                        prime_bound,
                        min_base_bytes=self.patch_config.min_base_bytes,
                    )
                ) is not None:
                    base = replace(base, xid=xids[base_key], text=text)
                    primed.append(((t_id, ns, channel), base))
        return tuples, primed

    def _iter_page(self, rows: Sequence[tuple[Any, ...]]) -> Iterator[CheckpointTuple]:
        """`_load_page`'s tuples, each decoded when it is asked for."""
        checkpoint_rows, stored, _ = self._index_page(rows)
        for row in checkpoint_rows:
            yield self._load_tuple(row, stored)

    def _index_page(
        self,
        rows: Sequence[tuple[Any, ...]],
        *,
        prime_bound: int | None = None,
        cached_bases: Mapping[str, _patch.Base] | None = None,
    ) -> tuple[list[tuple[Any, ...]], _patch.Stored, dict[_patch.Key, str]]:
        """`_load_page`'s first part, which decodes nothing: the page's checkpoint rows in
        the statement's order, its stored values, and their rows' ``xmin``."""
        value_rows: dict[_patch.Key, _patch.Encoded] = {}
        xids: dict[_patch.Key, str] = {}
        skipped_bases: set[_patch.Key] = set()
        checkpoint_rows: list[tuple[Any, ...]] = []
        for r in rows:
            if r[0] is None:
                key = (r[1], r[2], r[11], r[12])
                row_typ: str = r[13]
                if _came_without_bytes(r):
                    skipped_bases.add(key)
                value_rows[key] = _patch.Encoded(row_typ, r[14] or b"", r[15])
                xids[key] = r[16]
            else:
                checkpoint_rows.append(r)
        # A value several checkpoints name is decoded once and kept for the page, which
        # holds one loaded object per name anyway. A single-row read has no duplicates.
        keep: set[_patch.Key] = set()
        if len(checkpoint_rows) > 1:
            checkpoint_rows.sort(key=lambda r: r[0])
            times_named = Counter(
                (r[1], r[2], channel, version)
                for r in checkpoint_rows
                for channel, version in r[8] or ()
            )
            keep.update(key for key, count in times_named.items() if count > 1)
        # Only retain decoded bytes for values read more than once or uncached full copies
        # that as_base() below will prime (patches prime from their base's ZstdDict).
        stored_cached_bases: dict[_patch.Key, _patch.Base] = {}
        if prime_bound is not None and checkpoint_rows:
            row0 = checkpoint_rows[0]
            t0: str = row0[1]
            ns0: str = row0[2]
            for channel, base in (cached_bases or {}).items():
                key = (t0, ns0, channel, base.version)
                if xids.get(key, base.xid) != base.xid:
                    raise _patch.StaleCachedBaseError(key)
                stored_cached_bases[key] = base
            for channel, version in row0[8] or ():
                key = (t0, ns0, channel, version)
                if not _is_cacheable_channel(channel) or key in stored_cached_bases:
                    continue
                vrow = value_rows.get(key)
                if (
                    vrow is not None
                    and vrow.typ != "empty"
                    and not vrow.typ.startswith(_patch.PATCH_PREFIX)
                ):
                    keep.add(key)
        stored = _patch.Stored(
            value_rows,
            keep=keep,
            cached_bases=stored_cached_bases,
            skipped_bases=skipped_bases,
        )
        return checkpoint_rows, stored, xids

    def _load_tuple(
        self,
        row: tuple[Any, ...],
        stored: _patch.Stored,
        *,
        mint_claim: bool = False,
        scalars: dict[str, Any] | None = None,
    ) -> CheckpointTuple:
        """The tuple of one checkpoint row, its values decoded from the page's ``stored``.
        ``scalars`` gets the stored values that are texts, numbers or booleans."""
        thread_id: str = row[1]
        checkpoint_ns: str = row[2]
        checkpoint_id: str = row[3]
        parent_id: str | None = row[4]
        checkpoint: dict[str, Any] = row[5]
        row_metadata: CheckpointMetadata = row[6]
        head_seq: int | None = row[7]
        row_versions = row[8]
        row_pending_writes = row[9]
        row_pending_sends = row[10]

        # 1. Channel values: each stored value the checkpoint names, decoded. Where the row
        #    has a value beside it, that can be what this checkpoint was given (`aput`
        #    step 1).
        inline_values: dict[str, Any] | None = checkpoint.get("channel_values")
        channel_values: dict[str, Any] = {}
        for channel, version in row_versions or ():
            key = (thread_id, checkpoint_ns, channel, version)
            value_row = stored.rows.get(key)
            # "empty" is upstream's type for a channel with no value
            if value_row is not None and value_row.typ != "empty":
                value = self.serde.loads_typed(stored.raw(key))
                if scalars is not None and _patch.is_scalar(value):
                    scalars[channel] = value
                if (
                    inline_values
                    and channel in inline_values
                    and self._inline_wins(value, inline_values[channel])
                ):
                    continue
                channel_values[channel] = value

        # 2. Pending sends: set only on a checkpoint older than format v4, which kept
        #    them as its parent's writes to TASKS. As upstream's _migrate_pending_sends
        #    (langgraph/checkpoint/postgres/base.py:558-576), but the sends are each
        #    row's own parent's, by thread and namespace: upstream's alist reads them by
        #    the page's first thread (langgraph/checkpoint/postgres/aio.py:164-170),
        #    wrong across threads.
        if row_pending_sends:
            pending_sends = [
                self.serde.loads_typed(
                    _patch.decode(typ.decode(), blob, None, "pending send")
                )
                for typ, blob in row_pending_sends
            ]
            # Upstream stores the list as a channel value and loads it back with the
            # others; the same round trip returns the objects its read would.
            channel_values[TASKS] = self.serde.loads_typed(
                self.serde.dumps_typed(pending_sends)
            )
            versions = checkpoint["channel_versions"]
            versions[TASKS] = (
                max(versions.values())
                if versions
                else self.get_next_version(None, None)
            )

        # 3. Pending writes, in the order live execution applied them. Each is the
        #    SQL's array of task_id, channel, type, blob, task_path, idx, all bytes.
        writes: list[tuple[str, list[bytes]]] = [
            (w[0].decode(), w) for w in row_pending_writes or ()
        ]
        if len(writes) > 1:
            writes.sort(
                key=lambda item: writes_sort_key(
                    task_path=item[1][4].decode(),
                    task_id=item[0],
                    idx=int(item[1][5]),
                )
            )
        pending_writes: list[PendingWrite] = [
            (
                task_id,
                w[1].decode(),
                self.serde.loads_typed(
                    _patch.decode(w[2].decode(), w[3], None, "pending write")
                ),
            )
            for task_id, w in writes
        ]

        # 4. Configs. A root-namespace one carries the fence's token (subgraph
        #    namespaces are not fenced); so does its parent's, because
        #    `update_state(as_node="__copy__")` puts against the parent.
        config: dict[str, Any] = {
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": checkpoint_id,
        }
        parent_config: dict[str, Any] | None = (
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": parent_id,
            }
            if parent_id
            else None
        )
        if checkpoint_ns == "":
            # generation 0: the thread has no head row yet
            seq = head_seq or 0
            read_id = uuid.uuid4().hex if mint_claim else None
            config[HEAD_TOKEN_KEY] = _mint_head_token(
                thread_id, seq, checkpoint_id, read_id
            )
            if parent_config is not None and parent_id:
                parent_config[HEAD_TOKEN_KEY] = _mint_head_token(
                    thread_id, seq, parent_id, read_id
                )

        # 5. The tuple. Its values are the checkpoint row's inline ones (most primitives,
        #    and a DeltaChannel snapshot's `true` marker; see `aput` step 1) overlaid
        #    with the decoded ones, which replace each marker with its snapshot.
        if inline_values is None:
            checkpoint["channel_values"] = channel_values
        elif channel_values:
            inline_values.update(channel_values)
        return CheckpointTuple(
            config={"configurable": config},
            checkpoint=cast("Checkpoint", checkpoint),
            metadata=row_metadata,
            parent_config={"configurable": parent_config}
            if parent_config is not None
            else None,
            pending_writes=pending_writes,
        )

    @override
    async def aget_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        """Return each `DeltaChannel`'s ordered pending writes and nearest snapshot seed.

        Walks ancestor checkpoints along the parent chain starting at `config`'s
        `configurable.checkpoint_id` (or the latest checkpoint in `configurable.thread_id`
        / `configurable.checkpoint_ns` when omitted) back to each channel's nearest
        snapshot seed, in a single query. Returns `{}` when `channels` is empty.
        """
        if not channels:
            return {}
        configurable = config.get("configurable", {})
        thread_id = configurable["thread_id"]
        checkpoint_ns = configurable.get("checkpoint_ns", "")
        checkpoint_id = get_checkpoint_id(config)
        rows = await self._fetch(
            _sql.DELTA_HISTORY_BY_ID_SQL
            if checkpoint_id
            else _sql.DELTA_HISTORY_LATEST_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint_id,
                "channels": list(channels),
            },
        )
        _inflate_small_writes(rows)
        size = _patch.rows_size(rows)
        if size >= _LARGE_BYTES:
            # `aget_tuple` saw none of this, and the run's next snapshot is as large
            self._codec_state.note_size((thread_id, checkpoint_ns), large=True)
        return await self._on_codec_thread(
            lambda: self._load_delta_history(thread_id, checkpoint_ns, channels, rows),
            size=size,
        )

    def _load_delta_history(
        self,
        thread_id: str,
        checkpoint_ns: str,
        channels: Sequence[str],
        rows: Sequence[DictRow],
    ) -> dict[str, DeltaChannelHistory]:
        """Each channel's history from `_sql.delta_history_sql`'s rows.

        A ``w`` row is one pending write to a channel, at the hop ``depth`` steps back
        from the target. An ``s`` row is a channel's seed: its value at the first ancestor
        that holds one (see `_sql.walk_sql`).
        """
        history: dict[str, DeltaChannelHistory] = {
            channel: {"writes": []} for channel in channels
        }

        write_rows: list[DictRow] = []
        seeds: list[DictRow] = []
        for row in rows:
            if row["kind"] == "w":
                write_rows.append(row)
            elif row["kind"] == "s":
                seeds.append(row)

        # 1. Writes. Oldest hop first; within a hop, the order live execution applied
        #    them in.
        if len(write_rows) > 1:
            write_rows.sort(
                key=lambda row: (
                    -row["depth"],
                    writes_sort_key(
                        task_path=row["task_path"],
                        task_id=row["task_id"],
                        idx=row["idx"],
                    ),
                )
            )
        for row in write_rows:
            write: PendingWrite = (
                row["task_id"],
                row["channel"],
                self.serde.loads_typed(
                    _patch.decode(row["type"], row["blob"], None, "pending write")
                ),
            )
            history[row["channel"]]["writes"].append(write)

        # 2. Seeds.
        for row in seeds:
            channel: str = row["channel"]
            # no stored value (or only an "empty" one): the seed is the inline value
            if row["type"] is None:
                history[channel]["seed"] = row["inline"]
                continue
            # A patched seed's row also carries its base's type and blob. When the base
            # row is gone, `raw` raises PatchError.
            seed_key = (thread_id, checkpoint_ns, channel, row["version"])
            seed_rows: dict[_patch.Key, _patch.Encoded] = {
                seed_key: _patch.Encoded(row["type"], row["blob"], row["base_version"])
            }
            if row["base_version"] is not None and row["base_type"] is not None:
                base_key = (thread_id, checkpoint_ns, channel, row["base_version"])
                seed_rows[base_key] = _patch.Encoded(
                    row["base_type"], row["base_blob"], None
                )
            seed = self.serde.loads_typed(_patch.Stored(seed_rows).raw(seed_key))
            # as in `_load_tuple`
            if row["inline"] is not None and self._inline_wins(seed, row["inline"]):
                seed = row["inline"]
            history[channel]["seed"] = seed
        return history

    @override
    def get_next_version(self, current: str | None, channel: None) -> str:  # noqa: ARG002 -- the base signature
        """Return the next monotonic channel version string (zero-padded integer prefix
        with a random tie-breaker, matching `langgraph-checkpoint-postgres` so adopted
        threads preserve ordering)."""
        # Matches langgraph/checkpoint/postgres/base.py:826-835 (3.2.0).
        if current is None:
            current_v = 0
        elif isinstance(current, int):
            current_v = current
        else:
            current_v = int(current.split(".")[0])
        next_v = current_v + 1
        next_h = random.random()  # noqa: S311 -- a tie-breaker, not a secret
        return f"{next_v:032}.{next_h:016}"


#: The savers of this process, for `_after_fork_in_child`; clones share their owner's state.
_savers: Final[WeakSet[AsyncOpenPostgresCheckpointer]] = WeakSet()


def _after_fork_in_child() -> None:
    """Refuse the savers whose pool is open in the parent, or whose codec threads ran there
    (ADR-0097).

    On one connection each process could read the other's rows, and what waits for a thread
    or a task that is not here waits forever. A null pool without a connection has neither.
    Asked at the fork: later, a pool the child has opened looks the same.
    """
    for saver in list(_savers):
        pool = saver.pool
        shares_nothing = pool.closed or (
            isinstance(pool, AsyncNullConnectionPool)
            and not pool.get_stats()["pool_size"]
        )
        state = saver._codec_state  # pyright: ignore[reportPrivateUsage]
        codec_threads = any(
            lane.executor._threads for lane in (state.lane, state.large_lane)
        )
        saver._saver_loop.forked(  # pyright: ignore[reportPrivateUsage]
            refuse=not shares_nothing or codec_threads
        )


if sys.platform != "win32":
    os.register_at_fork(after_in_child=_after_fork_in_child)
