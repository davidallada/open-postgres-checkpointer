"""Connection pool setup, libpq defaults, and zero-RTT checkout health checks."""

from __future__ import annotations

import asyncio
import os
import select
import sys
import time
from contextlib import asynccontextmanager, nullcontext, suppress
from typing import TYPE_CHECKING, Any, Final, TypeVar

from psycopg import (
    AsyncConnection,
    AsyncPipeline,
    IsolationLevel,
    OperationalError,
    capabilities,
    pq,
)
from psycopg.conninfo import conninfo_to_dict
from psycopg.errors import ProgrammingError
from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from open_postgres_checkpointer._errors import CheckpointerError, PoolConfigError

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping
    from contextlib import AbstractAsyncContextManager

_T = TypeVar("_T")

#: Pool parameters that ``open_pool`` manages itself and refuses in ``pool_kwargs``.
RESERVED_POOL_KWARGS: Final = frozenset({"open", "kwargs", "min_size", "max_size"})
#: Default libpq TCP keepalive parameters applied unless overridden.
DEFAULT_KEEPALIVES: Final[dict[str, int]] = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}
#: Milliseconds sent data may stay unacknowledged before the connection is dropped. Linux
#: sends no keepalive probe meanwhile, so the keepalives alone do not bound a host that
#: vanishes just before a statement is sent. Applied and overridden as they are (ADR-0084).
DEFAULT_TCP_USER_TIMEOUT: Final = 60_000
DEFAULT_CONNECT_TIMEOUT: Final = 10
DEFAULT_APPLICATION_NAME: Final = "open-postgres-checkpointer"
#: How long leaving ``open_pool`` waits for its background sweep to stop (as long as
#: ``AsyncConnectionPool.close()`` waits for the pool's workers), and how often it repeats
#: the cancellation meanwhile: a frozen server costs two for each idle connection.
_SWEEP_STOP_S: Final = 5.0
_SWEEP_CANCEL_EVERY_S: Final = 0.005


def merge_conn_kwargs(
    conn_string: str, extra_conn: Mapping[str, Any]
) -> dict[str, Any]:
    """Merge default connection kwargs with caller overrides.

    Respects parameters already present in ``conn_string`` (URI or keyword/value),
    ``extra_conn``, and libpq env vars (``PGCONNECT_TIMEOUT``, ``PGAPPNAME``).
    """
    if "autocommit" in extra_conn and not extra_conn["autocommit"]:
        msg = (
            "conn_kwargs cannot set autocommit=False: every connection used by this "
            "saver must be in autocommit mode."
        )
        raise PoolConfigError(msg)
    try:
        uri_params = conninfo_to_dict(conn_string)
    except ProgrammingError:
        uri_params = {}
    defaults: dict[str, Any] = {"prepare_threshold": 0}
    keepalives = {**uri_params, **extra_conn}.get("keepalives")
    if str(keepalives).lower() not in {"0", "false"}:
        defaults |= DEFAULT_KEEPALIVES
        if pq.version() >= 120000:  # an older libpq refuses the option
            defaults["tcp_user_timeout"] = DEFAULT_TCP_USER_TIMEOUT
    if "PGCONNECT_TIMEOUT" not in os.environ:
        defaults["connect_timeout"] = DEFAULT_CONNECT_TIMEOUT
    if "PGAPPNAME" not in os.environ:
        defaults["application_name"] = DEFAULT_APPLICATION_NAME
    # psycopg lets keywords win over the conn_string, so leave out what that one names
    kept = {k: v for k, v in defaults.items() if k not in uri_params}
    return {**kept, **extra_conn, "autocommit": True}


def new_event_loop() -> asyncio.AbstractEventLoop:
    """A new event loop psycopg's async connections run on: a selector loop on Windows,
    where the default proactor loop refuses them."""
    if sys.platform == "win32":
        return asyncio.SelectorEventLoop()
    return asyncio.new_event_loop()


def run_sync(name: str, call: Callable[[], Coroutine[Any, Any, _T]]) -> _T:
    """Run ``call()`` on a new event loop, for ``<name>_sync``, the synchronous twin of
    ``name``. Refused where a loop already runs."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        msg = (
            f"{name}_sync() cannot be called from a running event loop; "
            f"await {name}() instead"
        )
        raise RuntimeError(msg)
    with asyncio.Runner(loop_factory=new_event_loop) as runner:
        return runner.run(call())


def socket_needs_check(fd: int) -> bool:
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


async def check_connection_fast(conn: AsyncConnection[Any]) -> None:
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
        or socket_needs_check(fd)
    ):
        await AsyncConnectionPool.check_connection(conn)


def require_autocommit(conn: AsyncConnection[Any]) -> None:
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


def _has_transaction(conn: AsyncConnection[Any]) -> bool:
    """Whether what ``conn`` is sent now commits with a transaction its owner ends. Outside
    autocommit mode the next statement starts one, and what a pipeline is sent commits at its
    next sync, though the connection shows no transaction until then."""
    return (
        not conn.autocommit
        or conn.info.transaction_status != TransactionStatus.IDLE
        or conn.pgconn.pipeline_status != PipelineStatus.OFF
    )


class HeldConnection:
    """The connection a caller lends a saver (``on_connection()``), in the place of a pool.

    The saver's calls take it one after the other, as from a pool of one connection. It can be
    in the caller's transaction, which only the calls that say so (``joins``) become part of
    (ADR-0102). ``timeout`` is the longest a call waits for it, in seconds.
    """

    def __init__(self, conn: AsyncConnection[Any], timeout: float) -> None:
        self.closed = False
        self.timeout = timeout
        self._conn = conn
        self._lock = asyncio.Lock()
        self._waiting = 0  # calls that wait for the connection
        self.joined = 0  # how many statements were part of the caller's transaction
        # What `in_transaction` was when the call that has the connection took it: that
        # call's own statement or transaction shows on the connection too.
        self._taken_in_transaction: bool | None = None

    @property
    def in_transaction(self) -> bool:
        """Whether what a call stores now commits with the caller's transaction, or not."""
        if self._taken_in_transaction is not None:
            return self._taken_in_transaction
        return _has_transaction(self._conn)

    @asynccontextmanager
    async def connection(
        self, *, joins: bool = False
    ) -> AsyncGenerator[AsyncConnection[Any]]:
        """The connection, once the calls before have given it back."""
        self._waiting += 1
        try:
            async with asyncio.timeout(self.timeout):
                await self._lock.acquire()
        except TimeoutError:
            msg = (
                f"another call of this saver has had the connection for {self.timeout} s: "
                "calls on a connection you lent take turns"
            )
            raise PoolTimeout(msg) from None
        finally:
            self._waiting -= 1
        try:
            if self.closed:
                raise CheckpointerError(GIVEN_BACK)
            if self._conn.closed:
                msg = "the connection this saver was given is closed, or was lost"
                raise OperationalError(msg)
            in_transaction = _has_transaction(self._conn)
            if in_transaction and not joins:
                msg = (
                    "this operation needs transactions of its own, and the connection the "
                    "saver was given has one open, or is in pipeline mode or not in autocommit "
                    "mode. Nothing was done. Call it outside the transaction, or on a saver "
                    "with a pool"
                )
                raise CheckpointerError(msg)
            self._taken_in_transaction = in_transaction
            try:
                yield self._conn
            finally:
                # Asked now: the caller can have begun one since the call took the connection.
                # A transaction of the call's own has ended, and one of theirs still shows,
                # since a single statement's call waits for nothing after it.
                if _has_transaction(self._conn):
                    self.joined += 1
                self._taken_in_transaction = None
        finally:
            self._lock.release()

    def get_stats(self) -> dict[str, int]:
        """What a sweep asks of a pool, to give a connection back that others wait for."""
        return {"requests_waiting": self._waiting}

    async def end(self) -> None:
        """Refuse every later call, and wait for the one that has the connection."""
        self.closed = True
        async with self._lock:
            pass


#: Why a call after ``HeldConnection.end()`` is refused.
GIVEN_BACK: Final = (
    "the connection this saver was given has gone back to its owner: the `on_connection()` "
    "block it came from has ended"
)


async def _stop_sweep(sweep: asyncio.Task[None]) -> None:
    """Cancel ``sweep`` until it ends or ``_SWEEP_STOP_S`` has passed.

    One cancellation is not enough: ``pool.check()`` catches it for the connection it is
    checking and goes on to the next, whose check waits as long as the server does not
    answer. ``asyncio.wait`` keeps the sweep's cancellation apart from the caller's own,
    which is raised once the sweep has ended: ``asyncio.run()`` cancels a task left behind
    only once, and would wait for the server.

    Before libpq 17 psycopg cancels in a thread that waits for the server as well, so the
    sweep is cancelled once and left behind: one blocked thread, not one per connection.
    """
    deadline = time.monotonic() + _SWEEP_STOP_S
    every = _SWEEP_CANCEL_EVERY_S if capabilities.has_cancel_safe() else _SWEEP_STOP_S
    cancelled: asyncio.CancelledError | None = None
    while not sweep.done() and (left := deadline - time.monotonic()) > 0:
        sweep.cancel()
        try:
            await asyncio.wait([sweep], timeout=min(every, left))
        except asyncio.CancelledError as e:
            cancelled = e
    if cancelled is not None:
        raise cancelled


async def require_read_committed(conn: AsyncConnection[Any]) -> None:
    """Raise ``CheckpointerError`` when the caller's transaction on ``conn`` is at another
    isolation level, whose snapshot does not show what was committed since it began."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute("SELECT current_setting('transaction_isolation')")
        found = await cur.fetchone()
    if found is None or found[0] not in ("read committed", "read uncommitted"):
        msg = (
            "a saver on your connection writes only in a READ COMMITTED transaction: at any "
            "other isolation level it does not see what was stored or deleted since the "
            "transaction began. Nothing was done"
        )
        raise CheckpointerError(msg)


@asynccontextmanager
async def read_committed(
    conn: AsyncConnection[Any], *, force_rollback: bool = False
) -> AsyncGenerator[None]:
    """A transaction each of whose statements sees what was committed before it, for one
    that locks a thread's head row and then deletes what the lock's last holder wrote, and
    for a statement that lost to another transaction (ADR-0085).

    A database or role can default to ``repeatable read``, where the delete would read the
    snapshot of the lock's statement. The level goes with ``BEGIN``, not in a statement of
    its own, and the connection, which can be from the application's pool, gets its own back.

    In the caller's transaction (`HeldConnection`) it is a savepoint, and refused at any other
    level: that is the caller's to choose. In a pipeline without one it is a transaction, whose
    commit takes along what the pipeline was sent before.
    """
    if _has_transaction(conn):
        await require_read_committed(conn)
    if conn.info.transaction_status != TransactionStatus.IDLE:
        async with conn.transaction(force_rollback=force_rollback):
            yield
        return
    level = conn.isolation_level
    await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)
    try:
        async with conn.transaction(force_rollback=force_rollback):
            yield
    finally:
        # psycopg refuses it on any other connection, such as a lost one
        if conn.info.transaction_status == TransactionStatus.IDLE:
            await conn.set_isolation_level(level)


def one_round_trip(
    conn: AsyncConnection[Any],
) -> AbstractAsyncContextManager[object]:
    """A block whose statements reach the server together; their results are there once it
    ends, and the first one to fail raises then.

    Only inside ``conn.transaction()`` or ``read_committed(conn)``. On its own the block
    would be one implicit transaction that commits even when Python raises in it, and where
    a deferred foreign key that fails at the commit raises a bare ``OperationalError`` on a
    connection left unusable. libpq before 14 has no pipeline mode: each statement is then
    its own round trip, as without the block.
    """
    return conn.pipeline() if AsyncPipeline.is_supported() else nullcontext()


@asynccontextmanager
async def open_pool(
    conn_string: str,
    *,
    min_size: int | None = None,
    max_size: int | None = None,
    pool_kwargs: Mapping[str, Any] | None = None,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> AsyncGenerator[AsyncConnectionPool[AsyncConnection[Any]]]:
    """Open a validated autocommit ``AsyncConnectionPool`` with a zero-RTT checkout check.

    Validates ``pool_kwargs`` and ``conn_kwargs``, opens and closes a startup probe
    connection so an unreachable ``conn_string`` raises ``OperationalError`` immediately
    rather than ``PoolTimeout``, and installs a default checkout check (unless
    ``pool_kwargs`` specifies ``check``) that sweeps remaining dead idle sockets in the
    background on failure.

    This is the pool ``from_conn_string`` builds. An application that owns its
    checkpointer pool's lifecycle — for example in a web framework lifespan or across
    multiple savers — opens it here and passes it to
    [`AsyncOpenPostgresCheckpointer`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer];
    the pool closes when this block exits, not when the saver does. Keep this pool
    dedicated to checkpointer traffic: its connections run with ``autocommit=True``,
    ``prepare_threshold=0``, and ``application_name="open-postgres-checkpointer"``.
    """
    extra_pool: dict[str, Any] = dict(pool_kwargs or {})
    reserved = RESERVED_POOL_KWARGS.intersection(extra_pool)
    if reserved:
        names = ", ".join(sorted(reserved))
        msg = f"pool_kwargs cannot set reserved parameter(s): {names}"
        raise ValueError(msg)
    merged_conn_kwargs = merge_conn_kwargs(conn_string, conn_kwargs or {})
    resolved_min = (
        (4 if max_size is None else min(4, max_size)) if min_size is None else min_size
    )
    sweep_task: asyncio.Task[None] | None = None
    if "check" not in extra_pool:

        async def _sweep() -> None:
            with suppress(Exception):
                await pool.check()

        async def _default_check(conn: AsyncConnection[Any]) -> None:
            nonlocal sweep_task
            try:
                await check_connection_fast(conn)
            except Exception:
                # A Postgres restart kills every idle connection in the pool at once.
                # Without sweeping the remaining idle slots, psycopg_pool's backoff loop
                # pops and sleeps on each dead connection sequentially (1+2+4+8s, or
                # PoolTimeout on larger pools). One background pool.check() drains the
                # remaining dead sockets during the first backoff sleep.
                if not pool.closed and (sweep_task is None or sweep_task.done()):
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
    conn_cls: type[AsyncConnection[Any]] = extra_pool.get(
        "connection_class", AsyncConnection
    )
    async with await conn_cls.connect(conn_string, **merged_conn_kwargs):
        pass
    async with pool:
        try:
            yield pool
        finally:
            if sweep_task is not None:
                await _stop_sweep(sweep_task)
