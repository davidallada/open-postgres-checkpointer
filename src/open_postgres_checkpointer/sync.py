"""The sync saver: the async saver, driven on its own event loop.

There is one implementation. ``OpenPostgresCheckpointer`` owns an event loop running in a
daemon thread, builds an ``AsyncOpenPostgresCheckpointer`` and its pool on that loop, and
hands every call to it. Each caller's thread blocks until its call is done. All of the
saver's work runs on that one loop and the async saver's codec thread, as under an async
application. So the base cache, the fence and the patching rules are the async saver's own,
and calls from several threads run concurrently up to the pool's size. Nothing in the saver
orders them: the fence in the database refuses a stale put, as it does for async callers.
"""

from __future__ import annotations

import asyncio
import gc
import os
import sys
import threading
from collections import OrderedDict
from collections.abc import AsyncGenerator
from concurrent.futures import CancelledError
from contextlib import AsyncExitStack, contextmanager, suppress
from functools import wraps
from inspect import isawaitable
from typing import TYPE_CHECKING, Any, Final, TypeVar, cast

from langgraph.checkpoint.base import BaseCheckpointSaver

from open_postgres_checkpointer import aio as _aio
from open_postgres_checkpointer._bridge import Exit as _Exit
from open_postgres_checkpointer._bridge import drain as _drain
from open_postgres_checkpointer._bridge import next_page as _next_page
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer.aio import (
    DEFAULT_BASE_CACHE_BYTES,
    AsyncOpenPostgresCheckpointer,
)

if TYPE_CHECKING:
    from collections.abc import (
        AsyncIterator,
        Callable,
        Collection,
        Coroutine,
        Generator,
        Iterator,
        Mapping,
        Sequence,
    )
    from concurrent.futures import Future
    from datetime import timedelta
    from typing import Self

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
        DeltaChannelHistory,
    )
    from langgraph.checkpoint.serde.base import SerializerProtocol

    from open_postgres_checkpointer._patch import PatchConfig
    from open_postgres_checkpointer.aio import SweepReport

_T = TypeVar("_T")
#: How long leaving the block waits for calls other threads still have running before it
#: cancels them, and then between two cancellations. psycopg gives its request to the
#: server to cancel a statement as long: cancelled again before that, it drops the request
#: and the statement may still commit.
_CLOSE_WAIT_S: Final = 5.0
#: The callbacks in ``pool_kwargs`` that the pool runs in tasks of its own, not in a call.
_POOL_TASK_CALLBACKS: Final = ("configure", "reset", "reconnect_failed")
#: The phases of Python's garbage collection, the latest one last.
_gc_phases: Final[OrderedDict[str, None]] = OrderedDict(start=None, stop=None)
# Any allocation can start a collection, so a finalizer runs with whatever locks its thread
# holds, and nothing else tells it that it is in one. The hook is for the whole process and
# must not run Python code: Python would handle a waiting signal in it, then print and drop
# what the handler raises, such as KeyboardInterrupt. So it is a method written in C, which
# Python calls as move_to_end("start" or "stop", info): info is never empty, a true ``last``.
gc.callbacks.append(cast("Any", _gc_phases.move_to_end))


def _collecting() -> bool:
    """Whether a garbage collection is running, on any thread."""
    # One call in C: a collection between two steps would change the dict under the second.
    return list(_gc_phases)[-1] == "start"


#: Whether asyncio sets the result of a job done in a thread without waking the event loop, if
#: that thread seems to run the loop itself (gh-105836: ``_call_set_state`` in
#: ``asyncio/futures.py``). Greenlets share one thread, so under gevent every job seems to, and
#: the loop sleeps on.
_JOBS_DO_NOT_WAKE_THE_LOOP: Final = sys.version_info >= (3, 14, 3) or (
    (3, 13, 12) <= sys.version_info < (3, 14)
)

_USE_THREADS: Final = (
    "a process that gevent does not patch, such as one of gunicorn's gthread workers"
)


def _from_gevent(module: str, name: str) -> bool:
    """Whether gevent has replaced ``module.name``, asked without importing gevent."""
    # not there yet while another thread imports it
    patched = getattr(sys.modules.get("gevent.monkey"), "is_object_patched", None)
    return patched is not None and patched(module, name)


def _threads_are_greenlets() -> bool:
    """Whether gevent has replaced threads. It calls the module ``threading`` patched also when
    it has replaced only ``_thread``, which changes nothing here."""
    return _from_gevent("threading", "get_ident")


class OpenPostgresCheckpointer(BaseCheckpointSaver[str]):
    """The synchronous saver:
    [`AsyncOpenPostgresCheckpointer`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer]'s
    behaviour, called from plain threads. Build it with
    [`from_conn_string`][open_postgres_checkpointer.OpenPostgresCheckpointer.from_conn_string].
    The constructor is internal: it needs a loop running in its own thread, which only
    ``from_conn_string`` provides.

    Use it from code that has no running event loop of its own, as upstream's
    ``PostgresSaver``. Its async methods are the base class's, which raise
    ``NotImplementedError``; an async application uses the async saver. Use it inside its
    ``from_conn_string`` block and in the process that created it: a call after the block
    exits, or in a child forked after it was created, raises
    [`CheckpointerError`][open_postgres_checkpointer.CheckpointerError].
    """

    def __init__(
        self,
        saver: AsyncOpenPostgresCheckpointer,
        loop: asyncio.AbstractEventLoop | None = None,
        gate: _LoopGate | None = None,
        **_: object,
    ) -> None:
        # upstream's form: a connection or a pool, and maybe serde=
        if loop is None or gate is None:
            msg = (
                "build the sync saver with OpenPostgresCheckpointer.from_conn_string("
                f"conn_string), not from {type(saver).__name__}: it opens its own pool, on "
                "an event loop of its own"
            )
            raise TypeError(msg)
        self._saver = saver
        super().__init__(serde=saver.serde)
        self._loop = loop
        self._gate = gate
        self._pid = os.getpid()

    # a property, so that one assigned later reaches the calls too
    @property
    def serde(self) -> SerializerProtocol:
        """The serializer of the async saver, on which every call runs."""
        return self._saver.serde

    @serde.setter
    def serde(  # pyright: ignore[reportIncompatibleVariableOverride]
        self, serde: SerializerProtocol
    ) -> None:
        self._saver.serde = serde

    def with_allowlist(
        self, extra_allowlist: Collection[tuple[str, ...]]
    ) -> BaseCheckpointSaver[str]:
        """[`AsyncOpenPostgresCheckpointer.with_allowlist`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.with_allowlist]."""
        # The base class's clone would share the async saver, whose serde every call uses,
        # so clone the async saver instead.
        async_clone = self._saver.with_allowlist(extra_allowlist)
        if async_clone is self._saver:
            return self
        # typed as the base class, but the base class's clone is a copy.copy of the async saver
        clone = type(self)(
            cast("AsyncOpenPostgresCheckpointer", async_clone),
            self._loop,
            self._gate,
        )
        clone._pid = self._pid  # a clone made in a forked child must still refuse
        return clone

    @classmethod
    @contextmanager
    def from_conn_string(
        cls,
        conn_string: str,
        *,
        serde: SerializerProtocol | None = None,
        full_copies_only: bool = False,
        base_cache_bytes: int = DEFAULT_BASE_CACHE_BYTES,
        patch_config: PatchConfig | None = None,
        min_size: int | None = None,
        max_size: int | None = None,
        pool_kwargs: Mapping[str, Any] | None = None,
        conn_kwargs: Mapping[str, Any] | None = None,
    ) -> Generator[Self]:
        """Open a sync saver backed by a pool of autocommit connections to `conn_string`;
        the pool and internal event-loop thread are closed on exit.

        A call another thread is still in at exit has five seconds to finish; then it is
        cancelled and raises
        [`CheckpointerError`][open_postgres_checkpointer.CheckpointerError]. Finish active
        runs before leaving the block.

        Arguments match
        [`AsyncOpenPostgresCheckpointer.from_conn_string`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.from_conn_string].
        Any callback in `pool_kwargs` (such as `check`, `configure`, or `reset`) runs on
        the internal `AsyncConnectionPool`'s event loop and must be an async callable.
        `SystemExit` raised in `configure`, `reset` or `reconnect_failed`, which run outside any
        call, does not end the program: the pool logs it, as any other error there.
        """
        creator_pid = os.getpid()
        gate = _LoopGate()
        # A thread waiting on gevent's queue, or a greenlet on Python's, is never woken.
        if gate.greenlets != _from_gevent("queue", "SimpleQueue") or (
            gate.greenlets and _JOBS_DO_NOT_WAKE_THE_LOOP
        ):
            msg = (
                "this saver would never answer under gevent here. asyncio does not wake its "
                "event loop there from Python 3.13.12 and 3.14.3 on, and on every version it "
                "hangs if gevent patched only one of threads and the queue module. Use "
                f"{_USE_THREADS}"
            )
            raise CheckpointerError(msg)
        loop = new_event_loop()
        # The stack holds the async block open between two calls on the loop: one enters it
        # below, the other exits it when this block exits.
        stack = AsyncExitStack()
        thread = threading.Thread(
            target=_run_loop,
            args=(loop, gate, stack),
            name="opc-sync-loop",
            daemon=True,
        )
        thread.start()
        collected = False
        try:
            async_block = AsyncOpenPostgresCheckpointer.from_conn_string(
                conn_string,
                serde=serde,
                full_copies_only=full_copies_only,
                base_cache_bytes=base_cache_bytes,
                patch_config=patch_config,
                min_size=min_size,
                max_size=max_size,
                pool_kwargs=_contain_exits(pool_kwargs),
                conn_kwargs=conn_kwargs,
            )
            saver = _run_on(loop, stack.enter_async_context(async_block), gate)
            yield cls(saver, loop, gate)
        except GeneratorExit:
            # The block was never left, or is inside a generator that was not. A signal
            # handler that leaves it during a collection does not come here.
            collected = _collecting()
            raise
        finally:
            # A forked child has neither the loop's thread nor the parent's pool to tear
            # down. In an exiting interpreter that thread no longer runs.
            if os.getpid() == creator_pid and not sys.is_finalizing():
                _leave(loop, gate, stack, thread, collected=collected)

    def _run(self, coro: Coroutine[Any, Any, _T]) -> _T:
        """Run ``coro`` on the saver's loop and wait for its result; refuse in a forked child."""
        if os.getpid() != self._pid:
            coro.close()  # else Python warns that it was never awaited
            # the loop's thread did not survive fork, and the pool's sockets are the parent's
            msg = "this OpenPostgresCheckpointer was created before a fork: create it after fork"
            raise CheckpointerError(msg)
        if _threads_are_greenlets() and not self._gate.greenlets:
            coro.close()
            msg = (
                "gevent patched Python's threads after this saver was opened, as gunicorn does "
                "after its post_fork hook, and a call would never return: open the saver after "
                f"that, or use {_USE_THREADS}"
            )
            raise CheckpointerError(msg)
        thread = threading.get_ident()
        self._gate.in_call.add(thread)
        try:
            return _run_on(self._loop, coro, self._gate)
        finally:
            self._gate.in_call.discard(thread)

    def _iterate(self, agen: AsyncIterator[_T]) -> Iterator[_T]:
        """Pull ``agen`` from the loop a page at a time (one cross-thread hop per page).
        An iterator the caller stops early closes ``agen`` before returning, so its
        connection is back in the pool. Where waiting could deadlock, the close is only
        scheduled."""
        exhausted = False

        def hop() -> tuple[list[_T], bool, Exception | None]:
            nonlocal exhausted
            # Read _LIST_PAGE_SIZE dynamically so tests monkeypatching it stay aligned.
            page = self._run(_next_page(agen, _aio._LIST_PAGE_SIZE))  # pyright: ignore[reportPrivateUsage]
            exhausted = page[1]
            return page

        try:
            yield from _drain(hop)
        finally:
            if (
                not exhausted
                and isinstance(agen, AsyncGenerator)
                and os.getpid() == self._pid
                and not sys.is_finalizing()  # else the loop's thread has stopped
                and self._loop.is_running()
            ):
                with suppress(CheckpointerError, RuntimeError):
                    if _must_not_wait(self._loop, self._gate):
                        _submit(self._loop, _closed(agen.aclose), self._gate)
                    else:
                        self._run(_closed(agen.aclose))

    def stats(self) -> _aio.SaverStats:
        """[`AsyncOpenPostgresCheckpointer.stats`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.stats]."""
        return self._saver.stats()

    def setup(self) -> None:
        """[`AsyncOpenPostgresCheckpointer.setup`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.setup]."""
        self._run(self._saver.setup())

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        """[`AsyncOpenPostgresCheckpointer.aget_tuple`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aget_tuple]."""
        return self._run(self._saver.aget_tuple(config))

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,  # noqa: A002 -- the base class's name
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        """[`AsyncOpenPostgresCheckpointer.alist`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.alist]."""
        return self._iterate(
            self._saver.alist(config, filter=filter, before=before, limit=limit)
        )

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        """[`AsyncOpenPostgresCheckpointer.aput`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aput]."""
        return self._run(self._saver.aput(config, checkpoint, metadata, new_versions))

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        """[`AsyncOpenPostgresCheckpointer.aput_writes`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aput_writes]."""
        self._run(self._saver.aput_writes(config, writes, task_id, task_path))

    def delete_thread(self, thread_id: str) -> None:
        """[`AsyncOpenPostgresCheckpointer.adelete_thread`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.adelete_thread]."""
        self._run(self._saver.adelete_thread(thread_id))

    def prune(
        self,
        thread_ids: Sequence[str],
        *,
        strategy: str = "keep_latest",
        keep_last: int | None = None,
    ) -> None:
        """[`AsyncOpenPostgresCheckpointer.aprune`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aprune]."""
        self._run(
            self._saver.aprune(thread_ids, strategy=strategy, keep_last=keep_last)
        )

    def delete_for_runs(self, run_ids: Sequence[str]) -> None:
        """[`AsyncOpenPostgresCheckpointer.adelete_for_runs`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.adelete_for_runs]."""
        self._run(self._saver.adelete_for_runs(run_ids))

    def copy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        """[`AsyncOpenPostgresCheckpointer.acopy_thread`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.acopy_thread]."""
        self._run(self._saver.acopy_thread(source_thread_id, target_thread_id))

    def get_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        """[`AsyncOpenPostgresCheckpointer.aget_delta_channel_history`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.aget_delta_channel_history]."""
        return self._run(
            self._saver.aget_delta_channel_history(config=config, channels=channels)
        )

    def sweep_expired(
        self,
        idle_for: timedelta,
        *,
        max_threads: int = 100,
        dry_run: bool = False,
        filter: dict[str, Any] | None = None,  # noqa: A002 -- list's name
    ) -> SweepReport:
        """[`AsyncOpenPostgresCheckpointer.asweep_expired`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.asweep_expired]."""
        return self._run(
            self._saver.asweep_expired(
                idle_for, max_threads=max_threads, dry_run=dry_run, filter=filter
            )
        )

    def get_next_version(self, current: str | None, channel: None) -> str:
        """[`AsyncOpenPostgresCheckpointer.get_next_version`][open_postgres_checkpointer.AsyncOpenPostgresCheckpointer.get_next_version]."""
        return self._saver.get_next_version(current, channel)


class _LoopGate:
    """Serialises submitting coroutines to the sync saver's loop against stopping it, and
    holds the task of each one still running there."""

    __slots__ = ("calls", "closing", "greenlets", "in_call", "lock")

    def __init__(self) -> None:
        # Reentrant: garbage collection under it can close an abandoned iterator, which
        # submits from the same thread.
        self.lock = threading.RLock()
        self.closing = False
        self.in_call: set[int] = set()  # threads making a call, by ident
        self.calls: set[asyncio.Task[Any]] = set()  # used on the loop's thread only
        self.greenlets = _threads_are_greenlets()  # and so is the loop's thread


def _contain_exits(pool_kwargs: Mapping[str, Any] | None) -> dict[str, Any]:
    """``pool_kwargs`` with the callbacks of ``_POOL_TASK_CALLBACKS`` raising ``_Exit``, which
    the pool handles as any ``Exception``, in place of ``SystemExit``, which it lets through."""

    def contained(name: str, callback: Callable[[Any], Any]) -> Callable[[Any], Any]:
        @wraps(callback)  # the pool names it in an error
        async def run(arg: Any) -> None:
            try:
                result = callback(arg)
                # the pool takes a sync reconnect_failed, and no other sync callback
                if name != "reconnect_failed" or isawaitable(result):
                    await result
            except (SystemExit, KeyboardInterrupt) as e:
                raise _Exit(e) from None

        return run

    return {
        name: contained(name, value)
        if name in _POOL_TASK_CALLBACKS and value is not None
        else value
        for name, value in (pool_kwargs or {}).items()
    }


def _must_not_wait(loop: asyncio.AbstractEventLoop, gate: _LoopGate) -> bool:
    """Whether waiting for ``loop`` on this thread could deadlock: it is the loop's own, or
    in the middle of a garbage collection or a call, and so may hold a lock the loop needs."""
    if _collecting() or threading.get_ident() in gate.in_call:
        return True
    try:
        return asyncio.get_running_loop() is loop
    except RuntimeError:  # no loop running on this thread
        return False


def _submit(
    loop: asyncio.AbstractEventLoop,
    coro: Coroutine[Any, Any, _T],
    gate: _LoopGate,
) -> Future[_T]:
    """Start ``coro`` on ``loop``, which runs in another thread."""
    msg = "this OpenPostgresCheckpointer is closed: use it inside its from_conn_string block"
    with gate.lock:
        if gate.closing or loop.is_closed():
            coro.close()  # else Python warns that it was never awaited
            raise CheckpointerError(msg)
        call = _tracked(coro, gate.calls)
        try:
            return asyncio.run_coroutine_threadsafe(call, loop)
        except RuntimeError as e:  # the loop closed after the check above
            call.close()
            coro.close()
            raise CheckpointerError(msg) from e


def _run_on(
    loop: asyncio.AbstractEventLoop,
    coro: Coroutine[Any, Any, _T],
    gate: _LoopGate,
) -> _T:
    """Run ``coro`` on ``loop``, which runs in another thread, and wait for its result."""
    future = _submit(loop, coro, gate)
    try:
        return future.result()
    except CancelledError as e:
        if not gate.closing:
            raise
        msg = (
            "this call was cancelled: its OpenPostgresCheckpointer's from_conn_string block "
            "was left while the call was still running"
        )
        raise CheckpointerError(msg) from e
    except _Exit as e:
        raise e.exit from None
    except BaseException:
        # an interrupted caller (Ctrl-C) must not leave its statement running to commit
        future.cancel()
        raise
    finally:
        # An error's traceback holds this frame: with ``future``, which has the error, that is
        # a cycle, and the call's whole state would stay in memory until gc runs.
        del future


async def _tracked(coro: Coroutine[Any, Any, _T], calls: set[asyncio.Task[Any]]) -> _T:
    """Run ``coro`` with its task in ``calls``."""
    task = cast("asyncio.Task[Any]", asyncio.current_task())
    calls.add(task)
    try:
        return await coro
    except (SystemExit, KeyboardInterrupt) as e:
        raise _Exit(e) from None
    finally:
        calls.discard(task)
        del task  # it has the error, see _run_on


def _run_loop(
    loop: asyncio.AbstractEventLoop, gate: _LoopGate, stack: AsyncExitStack
) -> None:
    """The loop's thread: run ``loop`` until ``_leave`` stops it, then close it. In between
    it does what ``_leave`` could not wait for, usually nothing. That it holds ``stack``
    keeps garbage collection from closing the pool's parts on their own, in any order."""

    async def leave() -> None:
        await asyncio.sleep(0)  # a call submitted before ``closing`` joins gate.calls
        await _end(gate.calls)
        await stack.aclose()
        await _shutdown_asyncgens()

    try:
        loop.run_forever()
        with gate.lock:
            gate.closing = True
        loop.run_until_complete(leave())
    finally:
        loop.close()


def _leave(
    loop: asyncio.AbstractEventLoop,
    gate: _LoopGate,
    stack: AsyncExitStack,
    thread: threading.Thread,
    *,
    collected: bool,
) -> None:
    """End the calls still running, exit the async block and end the loop's ``thread``.
    A block that garbage collection ``collected`` is closed without waiting, since this
    thread may hold a lock the loop needs: ``_run_loop`` does the rest. So it does if gevent
    patched threads after the block was opened: this one would wait forever."""
    if (
        collected
        or threading.current_thread() is thread
        or (_threads_are_greenlets() and not gate.greenlets)
    ):
        loop.call_soon_threadsafe(loop.stop)
        return
    closer = _LoopGate()  # the saver's own refuses calls from here on
    try:
        _end_calls(loop, gate)
    finally:
        # Close the exit stack before the generators so pool/codec teardown errors
        # propagate directly to the caller instead of being swallowed by
        # shutdown_asyncgens.
        try:
            _run_on(loop, stack.aclose(), closer)
        finally:
            try:
                _run_on(loop, _shutdown_asyncgens(), closer)
            finally:
                loop.call_soon_threadsafe(loop.stop)
                thread.join()


def _end_calls(loop: asyncio.AbstractEventLoop, gate: _LoopGate) -> None:
    """Refuse new calls and end those still running: the thread that made one waits for its
    result, and a stopped loop never delivers it. Ctrl-C cancels them without waiting."""

    def cancel() -> None:
        for call in gate.calls:
            if not call.cancelling():  # else _end times the next one
                call.cancel()

    with gate.lock:
        gate.closing = True
    ended = asyncio.run_coroutine_threadsafe(_end(gate.calls), loop)
    interrupt: BaseException | None = None
    while not ended.done():
        try:
            ended.result()
        except BaseException as e:  # raised below, once no thread is left waiting
            interrupt = e
            loop.call_soon_threadsafe(cancel)
    if interrupt is not None:
        raise interrupt


async def _end(tasks: set[asyncio.Task[Any]]) -> None:
    """Wait for ``tasks``, and cancel those that do not finish in time. One that Ctrl-C
    cancelled during the wait gets a whole one before it is cancelled again."""
    pending = set(tasks)
    while pending:
        cancels = {task: task.cancelling() for task in pending}
        _, pending = await asyncio.wait(pending, timeout=_CLOSE_WAIT_S)
        for task in pending:
            if task.cancelling() == cancels[task]:
                task.cancel()


async def _shutdown_asyncgens() -> None:
    """Close the generators left open, such as an export its caller did not finish."""
    loop = asyncio.get_running_loop()
    await _end({loop.create_task(loop.shutdown_asyncgens())})


async def _closed(aclose: Callable[[], Coroutine[Any, Any, None]]) -> None:
    """``aclose()``, called on the loop only. What it returns must not be made and then
    dropped by a refused call: from Python 3.13 on, that starts closing the generator."""
    await aclose()
