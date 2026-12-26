"""Connection pool setup, libpq defaults, and zero-RTT checkout health checks."""

from __future__ import annotations

import asyncio
import os
import select
import sys
import time
from contextlib import asynccontextmanager, nullcontext, suppress
from typing import TYPE_CHECKING, Any, Final, TypeVar

from psycopg import AsyncConnection, AsyncPipeline, IsolationLevel, capabilities, pq
from psycopg.conninfo import conninfo_to_dict
from psycopg.errors import ProgrammingError
from psycopg.pq import TransactionStatus
from psycopg_pool import AsyncConnectionPool

from open_postgres_checkpointer._errors import PoolConfigError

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
    keepalives_setting = extra_conn.get("keepalives", uri_params.get("keepalives"))
    if str(keepalives_setting).lower() not in {"0", "false"}:
        for key, value in DEFAULT_KEEPALIVES.items():
            if key not in uri_params and key not in extra_conn:
                defaults[key] = value
        if (
            "tcp_user_timeout" not in uri_params
            and "tcp_user_timeout" not in extra_conn
            and pq.version() >= 120000  # an older libpq refuses the option
        ):
            defaults["tcp_user_timeout"] = DEFAULT_TCP_USER_TIMEOUT
    if (
        "connect_timeout" not in uri_params
        and "connect_timeout" not in extra_conn
        and "PGCONNECT_TIMEOUT" not in os.environ
    ):
        defaults["connect_timeout"] = DEFAULT_CONNECT_TIMEOUT
    if (
        "application_name" not in uri_params
        and "application_name" not in extra_conn
        and "PGAPPNAME" not in os.environ
    ):
        defaults["application_name"] = DEFAULT_APPLICATION_NAME
    return {**defaults, **extra_conn, "autocommit": True}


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
    """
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
    extra_conn: dict[str, Any] = dict(conn_kwargs or {})
    merged_conn_kwargs = merge_conn_kwargs(conn_string, extra_conn)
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
