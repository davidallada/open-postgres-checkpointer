"""The async saver, ``AsyncOpenPostgresCheckpointer``.

What it does
------------
LangGraph saves a checkpoint after every step of a run. Upstream's saver
(``langgraph-checkpoint-postgres``, ``langgraph/checkpoint/postgres/aio.py``) writes
each changed channel value again in full, so a list that grows by one item per step costs
O(N²) bytes. This saver uses the same four tables, reads every row upstream wrote, and
writes checkpoint rows and values under 256 bytes exactly as upstream does, so a database
upstream wrote is used as it is ("adopted in place"). A changed value of 1 KiB or more can
be stored instead as a small zstd *patch* against an earlier copy of the same channel; other
values and pending writes of 256 bytes or more are zstd-compressed when that is smaller.
In full-copies mode (below) every row is written as upstream writes it.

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
  head moves, and the time of the last write. It serves the fence and expiry
  (``asweep_expired``).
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
   (a deferred foreign key on ``opc_blob_patch``). So the base cache is only a speed-up: a
   stale or missing entry costs bytes or a query, never a wrong value. When another process
   deleted a base, the put fails whole and ``aput`` writes it again as full copies.
2. The base cache holds only bases the database has: rows a read returned (primed via
   ``_load_page``), rows ``_fetch_and_encode_missing`` fetched, and a put's new full copies
   once that put has committed.
3. One put is one statement (``_sql.PUT_SQL``): blobs, patch rows, the checkpoint row and the
   head move commit together or not at all. A refused or failed put wrote nothing, and a
   retried one stores the same rows again.
4. No lock in the saver: LangGraph sends one run's puts in order, and two runs on one thread
   meet the fence inside the database.
5. Serializing, compressing, patching and decoding run on the saver's one codec thread
   (``_on_codec_thread``), never on the event loop.

More: docs/architecture.md and docs/adr/.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import select
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, LiteralString, NamedTuple, TypeVar, cast

from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    CheckpointTuple,
    get_checkpoint_id,
    get_serializable_checkpoint_metadata,
    writes_sort_key,
)
from langgraph.checkpoint.serde.types import (
    TASKS,
    _DeltaSnapshot,  # pyright: ignore[reportPrivateUsage] -- upstream's aput keys on it too
)
from psycopg import AsyncConnection
from psycopg.conninfo import conninfo_to_dict
from psycopg.errors import (
    ForeignKeyViolation,
    ProgrammingError,
    SerializationFailure,
    UniqueViolation,
)
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
from psycopg.types.numeric import Int4, Int8
from psycopg_pool import AsyncConnectionPool, PoolClosed

from open_postgres_checkpointer import _patch, _sql
from open_postgres_checkpointer._errors import (
    CheckpointerError,
    PoolConfigError,
    ThreadConflictError,
)
from open_postgres_checkpointer._migrations import check_head, migrate

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Collection,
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
    from psycopg.rows import DictRow

_T = TypeVar("_T")
_Row = TypeVar("_Row")
_log = logging.getLogger(__name__)

# Rows read per `alist` round trip; also bounds the values one page holds in memory.
_LIST_PAGE_SIZE = 100


#: The default bound on base bytes held per saver, counted as the serde's bytes of each base.
DEFAULT_BASE_CACHE_BYTES = 64 * 1024 * 1024

#: The ``configurable`` key a read's fence token rides in. LangGraph merges the read's
#: ``configurable`` into every put of the run; the ``__`` prefix keeps it out of checkpoint
#: metadata.
HEAD_TOKEN_KEY: Final = "__opc_head"  # noqa: S105 -- a config key's name, not a secret


def _mint_head_token(thread_id: str, seq: int, checkpoint_id: str) -> str:
    """The token a read hands out: ``thread_id``, and ``seq``, the thread's head generation
    when the read returned ``checkpoint_id``. An opaque string, so it survives JSON and
    msgpack round trips."""
    return json.dumps([thread_id, seq, checkpoint_id])


class _HeadToken(NamedTuple):
    """What a put's fence checks, read back from the token the read handed out."""

    seq: int
    """The thread's head generation at the read."""
    checkpoint_id: str
    """The checkpoint the read returned."""


def _head_token(configurable: Mapping[str, Any], thread_id: str) -> _HeadToken | None:
    """``(seq, checkpoint_id)`` from the caller's token (see ``_mint_head_token``), or None
    when there is none for ``thread_id``: a token from another thread or in a shape this
    version does not know is treated as absent, never an error."""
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
    if len(parts) != 3:
        return None
    token_thread, seq, checkpoint_id = parts
    if (
        token_thread != thread_id
        # not isinstance: JSON's true loads as a bool, which is an int
        or type(seq) is not int
        # outside bigint, the put's ::bigint cast would raise
        or not -(2**63) <= seq < 2**63
        or not isinstance(checkpoint_id, str)
    ):
        return None
    return _HeadToken(seq, checkpoint_id)


@dataclass(frozen=True, slots=True)
class SweepReport:
    """What one [`asweep_expired`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.asweep_expired]
    call did."""

    swept: int
    """Threads deleted."""
    skipped: int
    """Candidates left alone: a put held the head row, or the thread was written,
    deleted or re-created since it was picked, or upstream wrote a newer checkpoint."""
    failed: int
    """Candidates whose delete failed with ``ForeignKeyViolation`` (a patching writer
    committed against a value it deleted) or ``SerializationFailure``; the next call
    tries them again."""
    more: bool
    """Whether more idle threads were found than the call's ``max_threads``."""


#: Pool parameters that ``from_conn_string`` manages itself and refuses in ``pool_kwargs``.
_RESERVED_POOL_KWARGS: Final = frozenset({"open", "kwargs", "min_size", "max_size"})
#: Default libpq TCP keepalive parameters applied by ``from_conn_string`` unless overridden.
_DEFAULT_KEEPALIVES: Final[dict[str, int]] = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}
_DEFAULT_CONNECT_TIMEOUT: Final = 10
_DEFAULT_APPLICATION_NAME: Final = "open-postgres-checkpointer"


def _merge_conn_kwargs(
    conn_string: str, extra_conn: Mapping[str, Any]
) -> dict[str, Any]:
    """Merge ``from_conn_string``'s default connection kwargs with caller overrides.

    Respects parameters already present in ``conn_string`` (URI or keyword/value),
    ``extra_conn``, and libpq env vars (``PGCONNECT_TIMEOUT``, ``PGAPPNAME``).
    """
    try:
        uri_params = conninfo_to_dict(conn_string)
    except ProgrammingError:
        uri_params = {}
    defaults: dict[str, Any] = {"prepare_threshold": 0}
    keepalives_setting = extra_conn.get("keepalives", uri_params.get("keepalives"))
    if str(keepalives_setting).lower() not in {"0", "false"}:
        for key, value in _DEFAULT_KEEPALIVES.items():
            if key not in uri_params and key not in extra_conn:
                defaults[key] = value
    if (
        "connect_timeout" not in uri_params
        and "connect_timeout" not in extra_conn
        and "PGCONNECT_TIMEOUT" not in os.environ
    ):
        defaults["connect_timeout"] = _DEFAULT_CONNECT_TIMEOUT
    if (
        "application_name" not in uri_params
        and "application_name" not in extra_conn
        and "PGAPPNAME" not in os.environ
    ):
        defaults["application_name"] = _DEFAULT_APPLICATION_NAME
    return {**defaults, **extra_conn, "autocommit": True}


def _socket_needs_check(fd: int) -> bool:
    """Return True if ``fd`` has unread bytes, EOF, hangup, or error ready."""
    try:
        if hasattr(select, "poll"):
            poller = select.poll()
            poller.register(fd, select.POLLIN)
            # POLLERR, POLLHUP and POLLNVAL are always reported by poll(2).
            return bool(poller.poll(0))
        readable, _, errored = select.select([fd], [], [fd], 0)
        return bool(readable or errored)
    except (OSError, ValueError):
        return True


async def _check_connection_fast(conn: AsyncConnection[Any]) -> None:
    """Zero-RTT pool checkout check on a healthy idle socket.

    An idle autocommit Postgres connection has no unread bytes. When Postgres restarts,
    terminates the backend, or resets TCP, the socket becomes immediately readable,
    hung up, or errored; only then do we delegate to
    ``AsyncConnectionPool.check_connection`` (which consumes any benign notice/TLS ticket
    or raises on a dead connection so the pool discards and replaces it).
    """
    if (
        conn.closed
        or conn.broken
        or (fd := conn.fileno()) < 0
        or _socket_needs_check(fd)
    ):
        await AsyncConnectionPool.check_connection(conn)


@dataclass(slots=True)
class _CodecState:
    """Mutable state shared across a saver and its ``with_allowlist()`` shallow clones.

    Sharing this box ensures closing the owning saver, turning patching off after
    ``rehydrate``, and confirming migration heads stay consistent across the owner and
    every clone, while closing a clone never stops the owning saver's thread.
    """

    executor: ThreadPoolExecutor
    closed: bool = False
    patching_off: bool = False
    migrations_checked: bool = False


def _is_cacheable_channel(channel: str) -> bool:
    """Whether a channel's full copy should be cached as a patch base.

    Internal LangGraph channels such as ``__start__`` (run inputs) and
    ``__pregel_tasks`` are never worth caching or patching.
    """
    return not channel.startswith("__")


def _encode_with_base(
    v: _Value, base: _patch.Base | None, bound: int
) -> tuple[_patch.Encoded, _patch.Base | None]:
    """Encode v against base; also the full-copy base to cache when it was stored whole."""
    enc = _patch.encode(v.typ, v.raw, base, v.version)
    if (
        enc.base_version is None
        and _is_cacheable_channel(v.channel)
        and _patch.MIN_COMPRESS_BYTES <= len(v.raw) <= bound
    ):
        return enc, _patch.Base.from_raw(v.version, v.raw, len(enc.blob))
    return enc, None


def _encode_values(
    values: Sequence[_Value],
    bases: Mapping[str, _patch.Base],
    bound: int,
) -> tuple[dict[str, _patch.Encoded], dict[str, _patch.Base]]:
    """Encode each value against its base in ``bases`` (if any) and collect new bases."""
    done: dict[str, _patch.Encoded] = {}
    built_bases: dict[str, _patch.Base] = {}
    for v in values:
        done[v.channel], built = _encode_with_base(v, bases.get(v.channel), bound)
        if built is not None:
            built_bases[v.channel] = built
    return done, built_bases


@dataclass(frozen=True, slots=True)
class _Value:
    """One blob value a put changed: its channel, new version and the serde's output."""

    channel: str
    version: str
    typ: str
    raw: bytes


class AsyncOpenPostgresCheckpointer(BaseCheckpointSaver[str]):
    """A LangGraph checkpointer on upstream ``langgraph-checkpoint-postgres``'s tables.

    Each operation takes its own connection from ``pool``; nothing serialises the saver.
    Every pooled connection must be in autocommit mode (``kwargs={"autocommit": True}``),
    or the first operation raises [`PoolConfigError`][open_postgres_checkpointer.PoolConfigError].
    The first operation also checks upstream's migration ledger and the saver's own
    (``opc_migrations``), and raises [`MigrationError`][open_postgres_checkpointer.MigrationError]
    unless both are at the heads this saver knows; ``setup()`` brings a database there.

    Async only: the synchronous methods are the base class's, which raise
    ``NotImplementedError``; [`OpenPostgresCheckpointer`][open_postgres_checkpointer.OpenPostgresCheckpointer]
    is the sync saver.

    Patches are on by default. ``full_copies_only=True`` writes only rows
    upstream's saver can read, and still reads patches: a fleet deploys with it everywhere,
    then turns patches on. ``base_cache_bytes`` bounds the full copies
    held in memory to patch against.

    Serializing stored values and writes, compressing, patching and decoding them run on
    one thread per saver, never on the event loop, so zstd's large, short-lived buffers
    come from one allocator arena instead of one per worker thread. The checkpoint's
    inline JSON (primitive channel values of any size stay there) and its metadata are
    encoded and decoded by psycopg on the event loop, as upstream's are. glibc may still keep freed buffers
    in the process; an operator who needs the resident size close to the cache bound can
    set `MALLOC_MMAP_THRESHOLD_=131072` in the environment (the saver never changes
    allocator settings itself).

    Lifecycle: use `async with` (or [`from_conn_string`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.from_conn_string])
    or call `await saver.aclose()` on shutdown so the codec worker thread is drained and
    closed. Closing the saver does not close a caller-owned `pool`.

    Args:
        pool: `psycopg_pool.AsyncConnectionPool` handing out autocommit connections.
        serde: Optional checkpoint serializer (defaults to LangGraph's `JsonPlusSerializer`).
        full_copies_only: When True, write only plain `langgraph-checkpoint-postgres` rows
            (useful during rolling deploys) while still reading patches.
        base_cache_bytes: Byte bound on the in-memory LRU cache of full-copy bases
            (default 64 MiB; 0 disables caching).
    """

    def __init__(
        self,
        pool: AsyncConnectionPool[AsyncConnection[Any]],
        *,
        serde: SerializerProtocol | None = None,
        full_copies_only: bool = False,
        base_cache_bytes: int = DEFAULT_BASE_CACHE_BYTES,
    ) -> None:
        super().__init__(serde=serde)
        self.pool = pool
        self.full_copies_only = full_copies_only

        # The latest full copy per channel, to patch new values against; LRU, byte-bounded.
        # A per-process speed-up only: every patch names its base row, which the database
        # must hold.
        self._base_cache = _patch.BaseCache(base_cache_bytes)

        # Shared mutable state across this saver and with_allowlist() clones: the single
        # codec thread (keeps zstd off the event loop and in one malloc arena), closed
        # flag, patching-off switch, and whether migration ledgers were confirmed current.
        self._codec_state = _CodecState(
            ThreadPoolExecutor(max_workers=1, thread_name_prefix="opc-codec")
        )
        self._owns_codec = True

    def with_allowlist(
        self, extra_allowlist: Collection[tuple[str, ...]]
    ) -> BaseCheckpointSaver[str]:
        """Clone with a stricter msgpack allowlist; the clone shares this saver's codec
        thread without owning its shutdown."""
        clone = super().with_allowlist(extra_allowlist)
        if clone is not self:
            cast("AsyncOpenPostgresCheckpointer", clone)._owns_codec = False
        return clone

    def _check_open(self, *, check_pool: bool = False) -> None:
        """Raise PoolClosed or CheckpointerError if this saver (or its pool) is closed."""
        if check_pool and self.pool.closed:
            msg = f"the pool {self.pool.name!r} is already closed"
            raise PoolClosed(msg)
        if self._codec_state.closed and (check_pool or not self.pool.closed):
            msg = "this AsyncOpenPostgresCheckpointer is closed"
            raise CheckpointerError(msg)

    async def __aenter__(self) -> Self:
        if self._codec_state.closed:
            msg = "this AsyncOpenPostgresCheckpointer is closed"
            raise CheckpointerError(msg)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Shut down this saver's codec thread and release its cached bases.

        Idempotent: calling it more than once is a no-op. Leaves ``self.pool`` open,
        since callers who passed a pool own its lifecycle. Calling it on a clone returned
        by ``with_allowlist`` is a no-op so the owning saver stays usable.
        """
        if not self._owns_codec or self._codec_state.closed:
            return
        self._codec_state.closed = True
        self._base_cache.clear()
        executor = self._codec_state.executor
        try:
            # Drain queued jobs instead of cancelling them: cancelling a future turns it
            # into a bare CancelledError on callers (e.g. a TaskGroup or LangGraph).
            await asyncio.get_running_loop().run_in_executor(
                None, lambda: executor.shutdown(wait=True)
            )
        except BaseException:
            executor.shutdown(wait=False)
            raise

    @classmethod
    @asynccontextmanager
    async def from_conn_string(
        cls,
        conn_string: str,
        *,
        serde: SerializerProtocol | None = None,
        full_copies_only: bool = False,
        base_cache_bytes: int = DEFAULT_BASE_CACHE_BYTES,
        min_size: int | None = None,
        max_size: int | None = None,
        pool_kwargs: Mapping[str, Any] | None = None,
        conn_kwargs: Mapping[str, Any] | None = None,
    ) -> AsyncGenerator[Self]:
        """A saver on its own pool of autocommit connections to ``conn_string``; the pool
        and the saver's codec thread close on exit.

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
        ``keepalives_count=3``), ``connect_timeout=10``, and
        ``application_name="open-postgres-checkpointer"`` by default (respecting values
        already set in ``conn_string``, ``conn_kwargs``, or ``PGCONNECT_TIMEOUT`` /
        ``PGAPPNAME``), and requiring ``autocommit=True``.

        Opens and closes one connection first, so a bad ``conn_string`` raises psycopg's
        ``OperationalError`` at once, not the pool's ``PoolTimeout`` on the first operation.
        """
        if base_cache_bytes < 0:
            msg = f"base_cache_bytes must be non-negative; got {base_cache_bytes!r}"
            raise ValueError(msg)
        extra_pool: dict[str, Any] = dict(pool_kwargs or {})
        reserved = _RESERVED_POOL_KWARGS.intersection(extra_pool)
        if reserved:
            names = ", ".join(sorted(reserved))
            msg = f"pool_kwargs cannot set reserved parameter(s): {names}"
            raise ValueError(msg)
        extra_conn: dict[str, Any] = dict(conn_kwargs or {})
        if "autocommit" in extra_conn and not extra_conn["autocommit"]:
            msg = (
                "conn_kwargs cannot set autocommit=False: every connection used by this "
                "saver must be in autocommit mode."
            )
            raise PoolConfigError(msg)
        # prepare_threshold=0, as upstream's: every statement text is constant, so
        # preparing on first use pays off; keepalives, connect_timeout and
        # application_name apply only when unset in conn_string, conn_kwargs and env.
        merged_conn_kwargs = _merge_conn_kwargs(conn_string, extra_conn)
        resolved_min = (
            (4 if max_size is None else min(4, max_size))
            if min_size is None
            else min_size
        )
        pool_ref: list[AsyncConnectionPool[AsyncConnection[Any]]] = []
        sweep_task: asyncio.Task[None] | None = None
        if "check" not in extra_pool:

            async def _sweep() -> None:
                with suppress(Exception):
                    await pool_ref[0].check()

            async def _default_check(conn: AsyncConnection[Any]) -> None:
                nonlocal sweep_task
                try:
                    await _check_connection_fast(conn)
                except Exception:
                    # A Postgres restart kills every idle connection in the pool at once.
                    # Without sweeping the remaining idle slots, psycopg_pool's backoff loop
                    # pops and sleeps on each dead connection sequentially (1+2+4+8s, or
                    # PoolTimeout on larger pools). One background pool.check() drains the
                    # remaining dead sockets during the first backoff sleep.
                    if (
                        pool_ref
                        and not pool_ref[0].closed
                        and (sweep_task is None or sweep_task.done())
                    ):
                        sweep_task = asyncio.create_task(_sweep())
                    raise

            extra_pool["check"] = _default_check

        # Construct with open=False before the probe so invalid sizes/kwargs fail at once
        # without touching the network.
        pool: AsyncConnectionPool[AsyncConnection[Any]] = AsyncConnectionPool(
            conn_string,
            min_size=resolved_min,
            max_size=max_size,
            kwargs=merged_conn_kwargs,
            open=False,
            **extra_pool,
        )
        pool_ref.append(pool)
        async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs):
            pass
        async with (
            pool,
            cls(
                pool,
                serde=serde,
                full_copies_only=full_copies_only,
                base_cache_bytes=base_cache_bytes,
            ) as saver,
        ):
            try:
                yield saver
            finally:
                if sweep_task is not None and not sweep_task.done():
                    sweep_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await sweep_task

    @property
    def _patching_off(self) -> bool:
        """Whether ``rehydrate`` turned patching off in the database."""
        return self._codec_state.patching_off

    @property
    def _full_copies(self) -> bool:
        """Whether puts write only upstream's rows: by choice, or since `rehydrate`."""
        return self.full_copies_only or self._codec_state.patching_off

    @property
    def _can_cache(self) -> bool:
        """Whether this saver may insert bases into ``_base_cache``."""
        return not self._full_copies and not self._codec_state.closed

    async def _on_codec_thread(self, fn: Callable[[], _T]) -> _T:
        """Run ``fn`` on the saver's codec thread and return its result."""
        # After from_conn_string exits, the pool and codec thread are shut down: raise
        # PoolClosed, as a database call would, before checking saver-closed.
        self._check_open(check_pool=True)
        return await asyncio.get_running_loop().run_in_executor(
            self._codec_state.executor, fn
        )

    async def setup(self) -> None:
        """Run upstream's migrations, then ours, past their recorded heads.

        When both are current it only reads the two ledgers, so a role without ``CREATE``
        on the schema can call it at boot.

        Raises:
            MigrationError: a ledger is ahead of the heads this saver knows, or setup()
                timed out waiting for the migration lock or colliding with upstream's
                setup().
        """
        self._check_open()
        # Not _connection: its ledger check refuses a database that is behind, which is
        # the database this method is for.
        async with self.pool.connection() as conn:
            _require_autocommit(conn)
            await migrate(conn)
        self._codec_state.migrations_checked = True

    @asynccontextmanager
    async def _connection(self) -> AsyncGenerator[AsyncConnection[Any]]:
        """A pooled autocommit connection; the saver's first one also checks the ledgers."""
        self._check_open()
        async with self.pool.connection() as conn:
            _require_autocommit(conn)
            if not self._codec_state.migrations_checked:
                await check_head(conn)
                self._codec_state.migrations_checked = True
            yield conn

    async def _fetch(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[DictRow]:
        """Run one statement; every row as a dict, bytea as raw bytes."""
        async with (
            self._connection() as conn,
            conn.cursor(binary=True, row_factory=dict_row) as cur,
        ):
            await cur.execute(query, params)
            return await cur.fetchall()

    async def _fetch_tuples(
        self, query: LiteralString, params: Mapping[str, Any]
    ) -> list[tuple[Any, ...]]:
        """Run one statement; every row as a positional tuple, bytea as raw bytes."""
        async with (
            self._connection() as conn,
            conn.cursor(binary=True, row_factory=tuple_row) as cur,
        ):
            await cur.execute(query, params)
            return await cur.fetchall()

    # ── writes ──────────────────────────────────────────────────────────────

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

        - it continues from the thread's head (its parent is the head);
        - no writer of ours has moved the head since the read, and the put starts from
          the checkpoint that read returned (time travel, or a deliberate fork);
        - it retries a put that already committed (the head is already this checkpoint);
        - the thread has no head row, the read found none either, and the put starts
          from the checkpoint that read returned.

        All but the retry also need the parent checkpoint to still exist. A put without a
        token, or in a subgraph's namespace, is admitted, as upstream's is.

        Raises:
            ThreadConflictError: the fence refused the put; nothing was written and the
                saver does not retry it.
        """
        configurable = config.get("configurable", {})
        thread_id = configurable["thread_id"]
        checkpoint_ns = configurable["checkpoint_ns"]

        # 1. Split the values. As upstream: primitives stay inline in the checkpoint
        # row, everything else goes to checkpoint_blobs, and a _DeltaSnapshot leaves a
        # `true` marker inline. Copies, so the caller's checkpoint is never changed.
        inline_values: dict[str, Any] = {}
        blob_values: dict[str, Any] = {}
        for k, v in checkpoint["channel_values"].items():
            if isinstance(v, _DeltaSnapshot):
                inline_values[k] = True
                if k in new_versions:
                    blob_values[k] = v
            elif v is None or isinstance(v, (str, int, float, bool)):
                inline_values[k] = v
            elif k in new_versions:
                blob_values[k] = v
        row_checkpoint = checkpoint.copy()
        row_checkpoint["channel_values"] = inline_values

        # 2 & 3. Serialize and encode the blob values this put changed in one codec-thread
        # hop whenever their bases are already held in memory (the common warm-cache path).
        # Unchanged channels are already stored under their current version.
        changed = [k for k in new_versions if k in blob_values]
        parent_id: str | None = configurable.get("checkpoint_id")
        values: list[_Value] = []
        pre_encoded: list[tuple[_Value, _patch.Encoded]] = []
        ready_bases: dict[str, _patch.Base] = {}

        if changed:
            # Snapshot held bases on the event loop before entering the codec thread
            # (BaseCache is event-loop-only).
            full_copies = self._full_copies
            bound = self._base_cache.bound
            cached_bases: dict[str, _patch.Base] = {}
            if not full_copies:
                for k in changed:
                    if (
                        base := self._base_cache.get((thread_id, checkpoint_ns, k))
                    ) is not None:
                        cached_bases[k] = base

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
                for k in changed:
                    typ, raw = self.serde.dumps_typed(blob_values[k])
                    v = _Value(k, str(new_versions[k]), typ, raw)
                    vals.append(v)
                    if full_copies:
                        done[k] = _patch.Encoded(typ, raw, None)
                        continue
                    base = cached_bases.get(k)
                    if (
                        base is None
                        and _is_cacheable_channel(k)
                        and parent_id is not None
                        and len(raw) >= _patch.MIN_PATCH_BYTES
                        and (limit := min(bound, _patch.max_base_len(len(raw))))
                        >= _patch.MIN_COMPRESS_BYTES
                    ):
                        missing_limits[k] = limit
                        continue
                    done[k], built = _encode_with_base(v, base, bound)
                    if built is not None:
                        built_bases[k] = built
                return vals, done, missing_limits, built_bases

            values, done, missing_limits, ready_bases = await self._on_codec_thread(
                dump_and_encode
            )

            # Cold-cache miss: fetch missing parent bases, then decode them and encode the
            # waiting channels together in one second codec hop (two hops total, not three).
            if missing_limits and not self._full_copies and parent_id is not None:
                missing_done, missing_bases = await self._fetch_and_encode_missing(
                    thread_id,
                    checkpoint_ns,
                    parent_id,
                    [v for v in values if v.channel in missing_limits],
                    missing_limits,
                    bound,
                )
                done |= missing_done
                ready_bases |= missing_bases
            elif missing_limits:
                # Patching turned off concurrently during hop #1: write plain rows.
                for v in values:
                    if v.channel not in done:
                        done[v.channel] = _patch.Encoded(v.typ, v.raw, None)

            pre_encoded = [(v, done[v.channel]) for v in values]

        # 4. Write the checkpoint and its values in one statement, behind the fence.
        token = _head_token(configurable, thread_id)
        params: dict[str, Any] = {
            # str(token.seq) keeps OID 0 (TEXT) for both None and ints so psycopg prepares
            # PUT_SQL once instead of splitting across int2/int4/int8/NULL variants.
            "token_seq": None if token is None else str(token.seq),
            "token_at": None if token is None else token.checkpoint_id,
            "thread_id": thread_id,
            "checkpoint_ns": checkpoint_ns,
            "channels": [v.channel for v in values],
            "versions": [v.version for v in values],
            "checkpoint_id": checkpoint["id"],
            "parent_checkpoint_id": parent_id,
            "checkpoint": Jsonb(row_checkpoint),
            "metadata": Jsonb(get_serializable_checkpoint_metadata(config, metadata)),
        }
        # No per-(thread, ns) gate: LangGraph chains a run's puts itself; concurrent runs meet
        # the fence in PUT_SQL.
        try:
            stored = await self._store(params, values, pre_encoded)
        except ForeignKeyViolation:
            # A base was deleted (a prune, another process) after this writer last saw
            # it; the deferred key refused the patch at commit and nothing was written,
            # the head move included, so the retry meets the fence afresh as full copies.
            for v in values:
                self._base_cache.drop((thread_id, checkpoint_ns, v.channel))
            if values and not self._full_copies:
                retry_bound = self._base_cache.bound
                retry_done, ready_bases = await self._on_codec_thread(
                    lambda: _encode_values(values, {}, retry_bound)
                )
                retry_encoded = [(v, retry_done[v.channel]) for v in values]
            else:
                retry_encoded = [
                    (v, _patch.Encoded(v.typ, v.raw, None)) for v in values
                ]
                ready_bases = {}
            stored = await self._store(params, values, retry_encoded)

        # 5. Only now, after the commit, do new full copies become bases (the base cache holds
        # only bases the database has): a base the database never stored would make every
        # later patch against it fail.
        # - Internal channels (`__start__`, `__pregel_tasks`) are never cached or patched.
        # - Checked again, not repeated from step 2: _store turns patching off when
        #   `rehydrate` refused the put, and then no later put patches at all.
        if self._can_cache:
            for v, e in stored:
                if e.typ.startswith(_patch.PATCH_PREFIX) or not _is_cacheable_channel(
                    v.channel
                ):
                    continue
                if (new_base := ready_bases.get(v.channel)) is not None:
                    self._base_cache.put(
                        (thread_id, checkpoint_ns, v.channel), new_base
                    )
                else:
                    # Value shrank below MIN_COMPRESS_BYTES or grew past cache bound.
                    self._base_cache.drop((thread_id, checkpoint_ns, v.channel))
        return {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

    async def _fetch_and_encode_missing(
        self,
        thread_id: str,
        checkpoint_ns: str,
        parent_id: str,
        missing_values: Sequence[_Value],
        missing_limits: Mapping[str, int],
        bound: int,
    ) -> tuple[dict[str, _patch.Encoded], dict[str, _patch.Base]]:
        """Fetch parent bases for ``missing_values``, decode them and encode the values in
        one codec-thread hop."""
        channels = [v.channel for v in missing_values]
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
            list[tuple[str, _patch.Base]],
            dict[str, _patch.Encoded],
            dict[str, _patch.Base],
        ]:
            fetched: dict[str, _patch.Base] = {}
            for r in rows:
                channel, typ, blob = r["channel"], r["type"], r["blob"]
                if typ.startswith(_patch.PATCH_PREFIX):
                    continue  # a base is always a full copy
                full_len = _patch.full_len(typ, blob)
                # The same 256-byte floor BaseCache.put keeps: zstd refuses a prefix under
                # 8 bytes, and a patch on a base this small is never kept.
                too_small = full_len < _patch.MIN_COMPRESS_BYTES
                if too_small or full_len > missing_limits[channel]:
                    continue
                raw = _patch.decode(typ, blob, None, "a base")[1]
                fetched[channel] = _patch.Base.from_raw(r["version"], raw, len(blob))

            done, built_bases = _encode_values(missing_values, fetched, bound)
            return list(fetched.items()), done, built_bases

        fetched_list, done, built_bases = await self._on_codec_thread(decode_and_encode)
        # Committed parent rows: holding them in the base cache before this put commits is
        # safe.
        if self._can_cache:
            for channel, base in fetched_list:
                self._base_cache.put((thread_id, checkpoint_ns, channel), base)
        return done, built_bases

    async def _store(
        self,
        params: dict[str, Any],
        values: Sequence[_Value],
        encoded: list[tuple[_Value, _patch.Encoded]],
    ) -> list[tuple[_Value, _patch.Encoded]]:
        """Write one put; returns each value the statement inserted.
        Raises ``ThreadConflictError`` when the fence refused the put."""
        # Loops at most twice: a put refused because `rehydrate` turned patching off is
        # written again as upstream's rows.
        while True:
            to_write = (
                [(v, _patch.Encoded(v.typ, v.raw, None)) for v in values]
                if not values or self._full_copies
                else encoded
            )
            patched = [(v, e) for v, e in to_write if e.base_version is not None]
            rows = await self._fetch(
                _sql.PUT_SQL,
                {
                    **params,
                    "types": [e.typ for _, e in to_write],
                    # Non-empty list[bytes] keeps OID 1001 (_bytea, BINARY) so psycopg
                    # prepares PUT_SQL once; PUT_SQL filters the placeholder via
                    # `b.channel IS NOT NULL` when `channels` is empty.
                    "blobs": [e.blob for _, e in to_write] or [b""],
                    "patch_channels": [v.channel for v, _ in patched],
                    "base_versions": [e.base_version for _, e in patched],
                    "ours": any(
                        e.typ.startswith(_patch.OUR_PREFIX) for _, e in to_write
                    ),
                },
            )
            refusal = next(
                (r["refusal"] for r in rows if r["refusal"] is not None), None
            )
            if refusal != "patching_off":
                break
            # nothing was written; the retry writes upstream's rows, which hold no tag
            # of ours, so the switch does not refuse it
            self._turn_patching_off()
        if refusal == "fenced":
            head = await self._fetch(_sql.HEAD_SQL, {"thread_id": params["thread_id"]})
            msg = (
                f"thread {params['thread_id']!r}: another writer moved the head since this "
                f"run read it; the put from {params['parent_checkpoint_id']!r} was refused "
                f"and wrote nothing (the head is now "
                f"{head[0]['head_id'] if head else None!r}). Under the default "
                'durability="async" the run\'s nodes have already run and their side '
                'effects are lost from the thread; durability="sync" stops a run at its '
                "refused put. Read the thread again to run on top of the winner."
            )
            raise ThreadConflictError(msg)
        inserted = {(r["channel"], r["version"]) for r in rows}
        return [(v, e) for v, e in to_write if (v.channel, v.version) in inserted]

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
        an existing head row is left as it is.
        """
        if not writes:
            return
        upsert = all(channel in WRITES_IDX_MAP for channel, _ in writes)
        # Upstream runs one statement per write, so a repeated index ends as the last
        # write when it overwrites and the first when it does not; one statement may
        # not touch a row twice, so the same choice is made here.
        by_idx: dict[int, tuple[str, Any]] = {}
        for position, (channel, value) in enumerate(writes):
            idx = WRITES_IDX_MAP.get(channel, position)
            if upsert or idx not in by_idx:
                by_idx[idx] = (channel, value)
        full_copies = self._full_copies

        def dump() -> tuple[list[tuple[str, bytes]], list[_patch.Encoded]]:
            """Each write in upstream's exact form, and in the form to write now."""
            dumped = [self.serde.dumps_typed(v) for _, v in by_idx.values()]
            if full_copies:
                return dumped, [_patch.Encoded(t, raw, None) for t, raw in dumped]
            # A write has no base, so it is never a patch: compressed as a full copy when
            # that is smaller. The version only matters against a base.
            return dumped, [
                _patch.encode(t, raw, None, version="") for t, raw in dumped
            ]

        dumped, encoded = await self._on_codec_thread(dump)
        configurable = config.get("configurable", {})
        params = {
            "thread_id": configurable["thread_id"],
            "checkpoint_ns": configurable["checkpoint_ns"],
            "checkpoint_id": configurable["checkpoint_id"],
            "task_id": task_id,
            "task_path": task_path,
            # Int4 pins idx to OID 1007 (int4[]) so writes statements stay one prepared plan.
            "idx": [Int4(i) for i in by_idx],
            "channels": [c for c, _ in by_idx.values()],
        }
        query = _sql.UPSERT_WRITES_SQL if upsert else _sql.INSERT_WRITES_SQL
        if self._full_copies and not full_copies:
            encoded = [_patch.Encoded(t, raw, None) for t, raw in dumped]
        # Loops at most twice: a call refused because `rehydrate` turned patching off
        # wrote nothing, and is written again as upstream's rows, which hold no tag of
        # ours, so the switch does not refuse them.
        while True:
            rows = await self._fetch(
                query,
                {
                    **params,
                    "types": [e.typ for e in encoded],
                    "blobs": [e.blob for e in encoded],
                    "ours": any(e.typ.startswith(_patch.OUR_PREFIX) for e in encoded),
                },
            )
            if not rows[0]["refused"]:
                break
            self._turn_patching_off()
            encoded = [_patch.Encoded(t, raw, None) for t, raw in dumped]

    def _turn_patching_off(self) -> None:
        """Called when the database refused a put or write because `rehydrate` turned
        patching off. For good: puts now write as in full-copies mode, which never reads
        or fills the base cache, so the cache is cleared to free its memory."""
        self._codec_state.patching_off = True
        self._base_cache.clear()

    async def adelete_thread(self, thread_id: str) -> None:
        """Delete every checkpoint, stored value and write of ``thread_id``, and its head
        row, so a run that read the thread before is refused at its next put.

        One transaction: it first waits for any put or write holding the thread's head row,
        so the delete includes what they commit.
        """
        await self.aprune([thread_id], strategy="delete")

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
        self._base_cache.drop_threads(set(threads))
        if strategy == "delete":
            params = {"thread_ids": threads}
            async with self._connection() as conn, conn.transaction():
                await conn.execute(_sql.DELETE_LOCK_SQL, params)
                await conn.execute(_sql.DELETE_THREADS_SQL, params)
            return
        keep_per_ns = keep_last or 1

        def policy(rows: Sequence[DictRow]) -> set[tuple[str, str]]:
            kept: set[tuple[str, str]] = set()
            rank_in_ns: dict[str, int] = {}
            runs_seen: set[tuple[str, str]] = set()  # (checkpoint_ns, run_id)
            for r in rows:  # newest first per namespace
                ns = r["checkpoint_ns"]
                key = (ns, r["checkpoint_id"])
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

        for thread_id in threads:
            await self._retain(thread_id, policy)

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
        - A copied thread (``acopy_thread``) carries its source's run ids, so its
          checkpoints match too.
        - The stored values each namespace's newest checkpoint names stay even when that
          checkpoint goes: a run still writing, or one that starts from that checkpoint, may
          commit a checkpoint after the thread's snapshot that names them without writing
          them again. They stay until a later prune or delete deletes a checkpoint of the
          thread, or the thread is deleted; a thread left with no checkpoint keeps them
          until ``adelete_thread``, and ``acopy_thread`` refuses it as a target until then.
        - A fork from an older deleted checkpoint during the delete is unsafe, as for
          ``aprune``.
        - Once the delete commits, a run holding its read's token that goes on from a
          checkpoint the delete removed is refused at its next put with
          ``ThreadConflictError``.

        The count matched and deleted is logged at INFO.

        Raises:
            TypeError: ``run_ids`` is a single string.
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
            return {
                (r["checkpoint_ns"], r["checkpoint_id"])
                for r in rows
                if r["run_id"] not in runs
            }

        self._base_cache.drop_threads({row["thread_id"] for row in thread_rows})
        deleted = 0
        for row in thread_rows:
            deleted += await self._retain(row["thread_id"], policy)
        _log.info(
            "delete_for_runs: %d checkpoints of %d runs matched in %d threads; %d checkpoints "
            "deleted (a matched checkpoint a kept one reads stays; a subgraph call goes with "
            "its root)",
            sum(matched_per_thread),
            len(runs),
            len(thread_rows),
            deleted,
        )

    async def _retain(
        self,
        thread_id: str,
        policy: Callable[[Sequence[DictRow]], set[tuple[str, str]]],
    ) -> int:
        """Delete the checkpoints of ``thread_id`` that neither ``policy`` keeps nor a kept
        one reads, in one snapshot; returns how many were deleted.

        ``policy`` picks ``(checkpoint_ns, checkpoint_id)`` keys from the thread's
        checkpoints (``_sql.RETAIN_CHECKPOINTS_SQL`` rows, newest first per namespace).
        """
        async with (
            self._connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=dict_row) as cur,
        ):
            await cur.execute(_sql.SNAPSHOT_SQL)

            # 1. Read the thread's checkpoints and let the policy pick what it keeps.
            params: dict[str, Any] = {"thread_id": thread_id}
            await cur.execute(_sql.RETAIN_CHECKPOINTS_SQL, params)
            rows = await cur.fetchall()
            kept = policy(rows)

            # 2. Keep the ancestors each kept checkpoint's DeltaChannel history walks.
            # Skip completely on plain-channel threads or when nothing is kept.
            delta_kept = [
                (r["checkpoint_ns"], r["checkpoint_id"])
                for r in rows
                if r["has_delta"] and (r["checkpoint_ns"], r["checkpoint_id"]) in kept
            ]
            if delta_kept:
                params["kept_ns"] = [ns for ns, _ in delta_kept]
                params["kept_ids"] = [i for _, i in delta_kept]
                # Unprepared, so Postgres plans each statement knowing its arrays' sizes.
                await cur.execute(_sql.RETAIN_CHAINS_SQL, params, prepare=False)
                kept |= {
                    (r["checkpoint_ns"], r["checkpoint_id"])
                    for r in await cur.fetchall()
                }

            # 3. Keep the parent that holds a kept pre-v4 checkpoint's pending sends.
            kept |= {
                (r["checkpoint_ns"], r["sends_parent"])
                for r in rows
                if r["sends_parent"] is not None
                and (r["checkpoint_ns"], r["checkpoint_id"]) in kept
            }

            # 4. Drop each subgraph call whose root checkpoint goes. A call's namespace
            # has its task id after a ":"; it goes with the root checkpoint it started
            # from once that one is saved (langgraph/checkpoint/postgres/base.py:325-335).
            # Rows are newest first per namespace, so reversed, each namespace's newest
            # row is written last and stays.
            newest_by_ns = {r["checkpoint_ns"]: r for r in reversed(rows)}
            saved_root_ids = {
                r["checkpoint_id"] for r in rows if r["checkpoint_ns"] == ""
            }
            dropped_calls = {
                ns
                for ns, newest in newest_by_ns.items()
                if ":" in ns
                and newest["root"] in saved_root_ids
                and ("", newest["root"]) not in kept
            }
            kept = {(ns, i) for ns, i in kept if ns not in dropped_calls}

            # 5. Delete the rest, unless every checkpoint is kept. A subset test, not a
            # count: kept can hold a sends parent that has writes but no checkpoint row.
            if {(r["checkpoint_ns"], r["checkpoint_id"]) for r in rows} <= kept:
                return 0
            params["kept_ns"] = [ns for ns, _ in kept]
            params["kept_ids"] = [i for _, i in kept]
            params["calls"] = list(dropped_calls)
            await cur.execute(_sql.RETAIN_DELETE_SQL, params, prepare=False)
            row = await cur.fetchone()
            assert row is not None  # noqa: S101 -- the statement always returns one row
            return row["deleted"]

    async def acopy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """Copy every checkpoint, write and stored value of a thread to another thread.

        The copy keeps checkpoint ids, parents, namespaces and pending writes, and copies
        patches as patches, so each copied checkpoint reads back as its source does,
        ``DeltaChannel`` history included (the whole parent chain comes along). It reads
        one snapshot of the source: a run writing to it meanwhile is copied entirely or
        not at all. A source with no rows copies nothing. The target gets a head row of
        its own, at the source's newest root checkpoint under a new generation, so no
        token read from an earlier thread of the target's id admits a put to it.

        Raises:
            ValueError: the target thread already has rows, including when a concurrent
                copy to the same target won (copies to one target run one at a time) or a
                put to it committed while the copy ran.
            CheckpointerError: ``rehydrate`` has turned patching off but the source still
                holds rows of this saver's; finish ``rehydrate``, then copy.
        """
        params = {"source": str(source_thread_id), "target": str(target_thread_id)}
        target_exists_msg = (
            f"thread {target_thread_id!r} already exists; copy_thread wrote nothing"
        )
        async with self._connection() as conn:
            try:
                # tuple rows whatever the pool's row factory (upstream's pools use dict_row)
                async with (
                    conn.transaction(),
                    conn.cursor(row_factory=tuple_row) as cur,
                ):
                    # 1. Wait for any other copy to the same target.
                    await cur.execute(_sql.COPY_LOCK_SQL, params)
                    # 2. Copy in one statement. It copies nothing when the target has
                    # rows (occupied), or when rehydrate has turned patching off and
                    # the source holds rows of ours (refused).
                    await cur.execute(_sql.COPY_THREAD_SQL, params)
                    occupied, refused, copied = cast(
                        "tuple[bool, bool, int]", await cur.fetchone()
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
                "rehydrate has turned patching off; copy_thread wrote nothing. Run "
                "rehydrate to the end first."
            )
            raise CheckpointerError(msg)

    async def asweep_expired(
        self, idle_for: timedelta, *, max_threads: int = 100
    ) -> SweepReport:
        """Delete whole threads that no root-namespace put of this saver touched for
        `idle_for`, on the database's clock; at most `max_threads` per call.

        The application calls it on a schedule of its choosing; the saver starts no task.
        Each thread goes in its own transaction, deleting what `adelete_thread` deletes,
        so a write that committed before the delete is deleted with it. It first locks the
        thread's head row and checks it again. It skips, without waiting, a thread that:

        - a put is writing;
        - was written, deleted or re-created since this call picked it;
        - holds a root checkpoint newer than its head (`langgraph-checkpoint-postgres`
          wrote it, or puts committed out of id order). The thread's head moves to that
          checkpoint, and the thread is counted idle from now.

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
        # 1. Pick the idle threads, oldest first. One extra tells whether more wait.
        candidates = await self._fetch(
            _sql.SWEEP_CANDIDATES_SQL,
            {"idle_for": idle_for, "limit": max_threads + 1},
        )
        # 2. Delete each in its own transaction.
        skipped = failed = 0
        swept: set[str] = set()
        for candidate in candidates[:max_threads]:
            # the candidate's thread_id and seq, which the lock re-checks
            params = {**candidate, "idle_for": idle_for}
            deleted = False
            try:
                async with (
                    self._connection() as conn,
                    conn.transaction(),
                    conn.cursor(row_factory=tuple_row) as cur,
                ):
                    await cur.execute(_sql.SWEEP_LOCK_SQL, params)
                    # no row: a put holds the head row, or the thread changed since
                    # it was picked
                    if await cur.fetchone() is not None:
                        await cur.execute(_sql.SWEEP_DELETE_SQL, params)
                        (deleted,) = cast("tuple[bool]", await cur.fetchone())
            except (ForeignKeyViolation, SerializationFailure):
                failed += 1
                continue
            if deleted:
                swept.add(candidate["thread_id"])
            else:
                skipped += 1
        # 3. Drop the swept threads' cached bases, in one scan of the cache. A base of
        # a swept thread held meanwhile is safe, as aput retries a patch whose base is
        # gone.
        self._base_cache.drop_threads(swept)
        return SweepReport(
            swept=len(swept),
            skipped=skipped,
            failed=failed,
            more=len(candidates) > max_threads,
        )

    # ── reads ───────────────────────────────────────────────────────────────

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """The checkpoint ``config`` names, or the latest of its thread and namespace.

        A root-namespace tuple's ``config`` and ``parent_config`` carry the fence's token
        (see [`aput`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aput]).
        """
        configurable = config.get("configurable", {})
        thread_id: str = configurable["thread_id"]
        checkpoint_ns: str = configurable.get("checkpoint_ns", "")
        checkpoint_id = get_checkpoint_id(config)
        # Snapshot cached Base objects on the event loop so warm patched reads can skip
        # transferring base blobs over the wire, reuse their pre-built ZstdDicts, and
        # skip priming channels whose base is already held.
        prime_bound = (
            None
            if self._full_copies or self._base_cache.bound < _patch.MIN_COMPRESS_BYTES
            else self._base_cache.bound
        )
        cached_bases = (
            self._base_cache.scope_bases(thread_id, checkpoint_ns)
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
                            self._base_cache.get((thread_id, checkpoint_ns, channel))
                    break
        try:
            tuples, primed = await self._on_codec_thread(
                lambda: self._load_page(
                    rows, prime_bound=prime_bound, cached_bases=cached_bases
                )
            )
        except _patch.StaleCachedBaseError:
            # A wire-skipped cached base failed zstd's checksum (stale cache entry);
            # drop this scope's cached bases and re-fetch full blobs from Postgres.
            for ch in cached_bases:
                self._base_cache.drop((thread_id, checkpoint_ns, ch))
            rows = await self._fetch_tuples(
                _sql.GET_BY_ID_SQL if checkpoint_id else _sql.GET_LATEST_SQL,
                base_params,
            )
            if not rows:
                return None
            tuples, primed = await self._on_codec_thread(
                lambda: self._load_page(rows, prime_bound=prime_bound)
            )
        if not tuples:
            return None
        # checked again: another task may have turned patching off or closed the saver
        if self._can_cache:
            # The run's own read primes its next put: each
            # value's full copy, or a patch's base, is what that put patches against.
            for channel_key, base in primed:
                cached = self._base_cache.get(channel_key)
                if cached is None or cached.version != base.version:
                    self._base_cache.put(channel_key, base)
        return tuples[0]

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
            tuples, _ = await self._on_codec_thread(lambda: self._load_page(rows))
            return tuples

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
                rows = await self._fetch_tuples(
                    _sql.SELECT_BY_KEYS_SQL,
                    {
                        "threads": [key[0] for key in page_keys],
                        "nss": [key[1] for key in page_keys],
                        "ids": [key[2] for key in page_keys],
                    },
                )
                for checkpoint_tuple in await load(rows):
                    yield checkpoint_tuple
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
            rows = await fetch(query, {**params, "limit": page_size})
            items = await load(rows)
            for item in items:
                yield item
            if remaining is not None:
                remaining -= len(items)
            if len(items) < page_size or remaining == 0:
                return
            params = {**params, **cursor(items[-1])}
            query = rest

    def _load_page(
        self,
        rows: Sequence[tuple[Any, ...]],
        *,
        prime_bound: int | None = None,
        cached_bases: Mapping[str, _patch.Base] | None = None,
    ) -> tuple[list[CheckpointTuple], list[tuple[_patch.ChannelKey, _patch.Base]]]:
        """Checkpoint tuples from one `_sql.select_sql` result, in the statement's order, and
        (when ``prime_bound`` is set for ``aget_tuple``) the bases to prime the cache with.

        Each row is a 16-tuple matching ``_sql._read_sql``:
        ``(n, thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint,
        metadata, head_seq, versions, pending_writes, pending_sends, channel, version,
        type, blob, base_version)``. A *checkpoint row* has ``n`` set; a *value row* has
        ``n`` NULL.
        """
        value_rows: dict[_patch.Key, _patch.Encoded] = {}
        skipped_bases: set[_patch.Key] = set()
        checkpoint_rows: list[tuple[Any, ...]] = []
        for r in rows:
            if r[0] is None:
                key = (r[1], r[2], r[11], r[12])
                row_typ: str = r[13]
                row_blob: bytes | None = r[14]
                if row_blob is None and row_typ != "empty":
                    skipped_bases.add(key)
                    row_blob = b""
                value_rows[key] = _patch.Encoded(row_typ, row_blob or b"", r[15])
            else:
                checkpoint_rows.append(r)
        if len(checkpoint_rows) > 1:
            checkpoint_rows.sort(key=lambda r: r[0])
        # A value several checkpoints name is decoded once and kept for the page, which
        # holds one loaded object per name anyway. A single-row read has no duplicates.
        if len(checkpoint_rows) > 1:
            times_named = Counter(
                (r[1], r[2], channel, version)
                for r in checkpoint_rows
                for channel, version in r[8] or ()
            )
            keep: set[_patch.Key] = {
                key for key, count in times_named.items() if count > 1
            }
        else:
            keep = set()
        # Only retain decoded bytes for values read more than once or uncached full copies
        # that as_base() below will prime (patches prime from their base's ZstdDict).
        stored_cached_bases: dict[_patch.Key, _patch.Base] = {}
        if checkpoint_rows and (prime_bound is not None or cached_bases):
            row0 = checkpoint_rows[0]
            t0: str = row0[1]
            ns0: str = row0[2]
            held0 = cached_bases or {}
            if held0:
                for channel, base in held0.items():
                    stored_cached_bases[(t0, ns0, channel, base.version)] = base
            if prime_bound is not None:
                for channel, version in row0[8] or ():
                    if not _is_cacheable_channel(channel):
                        continue
                    held_base = held0.get(channel)
                    if held_base is not None and held_base.version == version:
                        continue
                    key = (t0, ns0, channel, version)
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
            cached_bases=stored_cached_bases or None,
            skipped_bases=skipped_bases or None,
        )
        tuples: list[CheckpointTuple] = []
        for row in checkpoint_rows:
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

            # 1. Channel values: each stored value the checkpoint names, decoded.
            channel_values: dict[str, Any] = {}
            for channel, version in row_versions or ():
                key = (thread_id, checkpoint_ns, channel, version)
                value_row = stored.rows.get(key)
                # "empty" is upstream's type for a channel with no value
                if value_row is not None and value_row.typ != "empty":
                    channel_values[channel] = self.serde.loads_typed(stored.raw(key))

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
            writes: list[list[bytes]] = row_pending_writes or []
            if not writes:
                pending_writes: list[PendingWrite] = []
            elif len(writes) == 1:
                task_id, channel, typ, blob, _task_path, _idx = writes[0]
                pending_writes = [
                    (
                        task_id.decode(),
                        channel.decode(),
                        self.serde.loads_typed(
                            _patch.decode(typ.decode(), blob, None, "pending write")
                        ),
                    )
                ]
            else:
                decoded_writes = [
                    (
                        writes_sort_key(
                            task_path=w[4].decode(),
                            task_id=(tid := w[0].decode()),
                            idx=int(w[5]),
                        ),
                        tid,
                        w[1],
                        w[2],
                        w[3],
                    )
                    for w in writes
                ]
                decoded_writes.sort(key=lambda item: item[0])
                pending_writes = [
                    (
                        tid,
                        channel.decode(),
                        self.serde.loads_typed(
                            _patch.decode(typ.decode(), blob, None, "pending write")
                        ),
                    )
                    for _, tid, channel, typ, blob in decoded_writes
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
                config[HEAD_TOKEN_KEY] = _mint_head_token(thread_id, seq, checkpoint_id)
                if parent_config is not None and parent_id:
                    parent_config[HEAD_TOKEN_KEY] = _mint_head_token(
                        thread_id, seq, parent_id
                    )

            # 5. The tuple. Its values are the checkpoint row's inline ones (primitives,
            #    and a DeltaChannel snapshot's `true` marker; see `aput` step 1) overlaid
            #    with the decoded ones, which replace each marker with its snapshot.
            inline_values: dict[str, Any] | None = checkpoint.get("channel_values")
            if inline_values is None:
                checkpoint["channel_values"] = channel_values
            elif channel_values:
                inline_values.update(channel_values)
            tuples.append(
                CheckpointTuple(
                    config={"configurable": config},
                    checkpoint=cast("Checkpoint", checkpoint),
                    metadata=row_metadata,
                    parent_config={"configurable": parent_config}
                    if parent_config is not None
                    else None,
                    pending_writes=pending_writes,
                )
            )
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
                if held_base is not None and held_base.version == base_key[3]:
                    continue
                if (base := stored.as_base(base_key, prime_bound)) is not None:
                    primed.append(((t_id, ns, channel), base))
        return tuples, primed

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
        return await self._on_codec_thread(
            lambda: self._load_delta_history(thread_id, checkpoint_ns, channels, rows)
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
            history[channel]["seed"] = self.serde.loads_typed(
                _patch.Stored(seed_rows).raw(seed_key)
            )
        return history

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


def _require_autocommit(conn: AsyncConnection[Any]) -> None:
    """Raise ``PoolConfigError`` unless ``conn`` is in autocommit mode."""
    if not conn.autocommit:
        msg = (
            "the pool handed out a connection that is not in autocommit mode. Build the "
            'pool with kwargs={"autocommit": True}: setup() runs CREATE INDEX CONCURRENTLY '
            "(upstream's migrations and ours), which cannot run in a transaction block, and "
            "every other operation either commits one statement on its own or opens its own "
            "transaction, which must be a real one, not a savepoint in an implicit one."
        )
        raise PoolConfigError(msg)
