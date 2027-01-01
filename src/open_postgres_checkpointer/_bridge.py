"""The async saver's synchronous methods, for threads other than its event loop's.

LangGraph runs a plain ``def`` node or tool of an async graph in a worker thread, and a
graph called there uses the synchronous methods of the saver it inherits. Each of them hands
its async twin to the event loop the saver's async calls run on, and waits.

That loop is the application's: it can stop at any time, and nothing here may stop it or end
what runs on it. The sync saver owns its loop, so it has a way in of its own (``sync.py``).
"""

from __future__ import annotations

import asyncio
import enum
import os
from concurrent.futures import CancelledError, wait
from contextlib import suppress
from typing import TYPE_CHECKING, Any, Final, ParamSpec, TypeVar, cast

from langgraph.checkpoint.base import BaseCheckpointSaver

from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer._typing import override

if TYPE_CHECKING:
    from collections.abc import (
        AsyncIterator,
        Callable,
        Coroutine,
        Iterator,
        Mapping,
        Sequence,
    )

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
        DeltaChannelHistory,
    )
    from langgraph.checkpoint.serde.base import SerializerProtocol

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

_P = ParamSpec("_P")
_T = TypeVar("_T")
#: How often a waiting thread checks that the loop still runs. A loop that stops tells
#: nobody, and a call left on it never returns.
_LOOP_CHECK_S: Final = 1.0


class _End(enum.Enum):
    """What `anext` returns at the end. An enum, as the type checker tells it from an item."""

    DONE = enum.auto()


class Exit(Exception):
    """Brings the ``SystemExit`` or ``KeyboardInterrupt`` of the caller's own code, such as
    an iterator it passed in, to the caller. Raised in a task, either would end the loop's
    thread, and no call would ever return."""

    def __init__(self, exit_: BaseException) -> None:
        super().__init__(repr(exit_))  # what the pool logs
        self.exit = exit_


async def next_page(
    agen: AsyncIterator[_T],
) -> tuple[list[_T], bool, Exception | None]:
    """Pull up to a page of items from ``agen`` in one hop to the event loop without
    prefetching past it: the items, whether ``agen`` has ended, and the error that
    ended it, which the caller gets after the items read before it."""
    from open_postgres_checkpointer import aio  # it imports this module

    # `drain` asks no more after the end, so something else closed a finished generator:
    # asyncio.run() does when its main coroutine returns. It would look like the end.
    if getattr(agen, "ag_frame", True) is None:
        msg = (
            "this listing was cut short: its event loop closed it, as asyncio.run() does when "
            "it ends, and there may be more items than it returned"
        )
        raise CheckpointerError(msg)
    page: list[_T] = []
    for _ in range(aio._LIST_PAGE_SIZE):  # pyright: ignore[reportPrivateUsage]
        try:
            item = await anext(agen, _End.DONE)
        except Exception as e:
            return page, True, e
        if item is _End.DONE:
            return page, True, None
        page.append(item)
    return page, False, None


def drain(
    hop: Callable[[], tuple[list[_T], bool, Exception | None]],
) -> Iterator[_T]:
    """The items of the pages ``hop`` returns, each from one ``next_page`` on the loop, then
    the error that ended them."""
    ended = False
    while not ended:
        page, ended, error = hop()
        page.reverse()
        while page:  # popped, so that the next page loads with this one gone
            yield page.pop()
        if error is not None:
            try:
                raise error
            finally:
                del error  # its traceback holds this frame, which has the error


_FORKED: Final = (
    "this AsyncOpenPostgresCheckpointer was in use before a fork: create it, and its pool, "
    "after the fork"
)


class SaverLoop:
    """The event loop a saver's async calls run on, and the way onto it from other threads.
    A saver shares it with its ``with_allowlist()`` clones."""

    __slots__ = ("_loop", "_pid", "_refused")

    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid = 0
        self._refused = False
        with suppress(RuntimeError):  # no loop runs here: the first async call has it
            self.remember()

    def remember(self) -> None:
        """Take the running loop as the saver's, unless the one it has still runs."""
        if self._loop is None or not self._loop.is_running():
            self._loop = asyncio.get_running_loop()
            self._pid = os.getpid()

    def forked(self, *, refuse: bool) -> None:
        """Called in a forked child: the loop runs only in the parent, though it looks as if
        it ran here. With ``refuse``, every later call of the saver raises."""
        self._loop = None
        self._refused = self._refused or refuse

    def refuse_forked(self) -> None:
        """Raise where `forked` was told to ``refuse``."""
        if self._refused:
            raise CheckpointerError(_FORKED)

    def run(
        self,
        method: Callable[_P, Coroutine[Any, Any, _T]],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _T:
        """Run ``method``, an async method of the saver or ``next_page`` of its ``alist``, on
        the loop, and wait for its result."""
        self.refuse_forked()
        loop = self._loop
        # A fork that skips Python's hooks, as uWSGI's does, leaves the parent's loop here. It
        # still looks as if it ran, but its thread is not there.
        if loop is not None and self._pid != os.getpid():
            raise CheckpointerError(_FORKED)
        try:
            here = asyncio.get_running_loop()
        except RuntimeError:
            here = None
        # a loop that no longer runs gives way to this one at the next async call
        if here is not None and (loop is None or here is loop or not loop.is_running()):
            instead = (
                "loop over alist() with async for"
                if method is next_page
                else f"await {method.__name__}()"
            )
            msg = (
                "a synchronous call to the async saver on its event loop's own thread would "
                f"wait for itself forever: {instead} there, or use the graph's async "
                "methods, such as graph.ainvoke()"
            )
            raise CheckpointerError(msg)
        if loop is None:
            msg = (
                "a synchronous call to the async saver runs on the event loop of its async "
                "calls, and there was none yet: create the saver in a running event loop, or "
                "await setup() first. Code without an event loop uses "
                "OpenPostgresCheckpointer.from_conn_string()"
            )
            raise CheckpointerError(msg)
        if not loop.is_running():
            msg = (
                "a synchronous call to the async saver runs on the event loop of its async "
                "calls, and that loop is closed or not running: await setup() on the loop that "
                "runs now. Code without an event loop uses "
                "OpenPostgresCheckpointer.from_conn_string()"
            )
            raise CheckpointerError(msg)
        work = _contained(method, *args, **kwargs)
        try:
            # runs in a copy of this thread's contextvars
            future = asyncio.run_coroutine_threadsafe(work, loop)
        except RuntimeError as e:  # closed since the check above
            work.close()
            msg = "the async saver's event loop was closed: this call did nothing"
            raise CheckpointerError(msg) from e
        try:
            while not wait([future], timeout=_LOOP_CHECK_S).done:
                if not loop.is_running():
                    msg = (
                        "the async saver's event loop stopped during this call: whether what "
                        "it wrote was stored is not known"
                    )
                    raise CheckpointerError(msg)
            return future.result()
        except CancelledError as e:
            # Not left as it is: LangGraph drops it when a background put raises it, and
            # the run would end as if its checkpoint had been stored.
            msg = (
                "this call was cancelled on the async saver's event loop, as asyncio.run() "
                "does with what still runs when it ends"
            )
            raise CheckpointerError(msg) from e
        except Exit as e:
            raise e.exit from None
        except BaseException:
            # an interrupted caller (Ctrl-C) must not leave its statement running to commit
            if not loop.is_closed():
                future.cancel()
            raise
        finally:
            # An error's traceback holds this frame: with ``future``, which has the error, that
            # is a cycle, and the call's whole state would stay in memory until gc runs.
            del future


async def _contained(
    method: Callable[_P, Coroutine[Any, Any, _T]], *args: _P.args, **kwargs: _P.kwargs
) -> _T:
    """``await method(...)``, with an exit of the caller's own code as ``Exit``."""
    try:
        return await method(*args, **kwargs)
    except (SystemExit, KeyboardInterrupt) as e:
        raise Exit(e) from None


class SyncMethods(BaseCheckpointSaver[str]):
    """The synchronous methods of ``AsyncOpenPostgresCheckpointer``, whose docstring says
    where they can be called. Each does what its async twin does."""

    def __init__(self, *, serde: SerializerProtocol | None = None) -> None:
        super().__init__(serde=serde)
        self._saver_loop = SaverLoop()

    @override
    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return self._saver_loop.run(self.aget_tuple, config)

    @override
    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,  # noqa: A002 -- the base class's name
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        """As lazy as `alist`: each hop to the loop takes one of its pages."""
        # Nothing here closes `items` when the caller stops early: its event loop does, from
        # whichever thread the last reference goes on. `alist` holds no connection between
        # two items, and waiting for the close could hang, since garbage collection can drop
        # this generator on the loop's own thread.
        items = self.alist(config, filter=filter, before=before, limit=limit)
        yield from drain(lambda: self._saver_loop.run(next_page, items))

    @override
    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return self._saver_loop.run(
            self.aput, config, checkpoint, metadata, new_versions
        )

    @override
    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        self._saver_loop.run(self.aput_writes, config, writes, task_id, task_path)

    @override
    def delete_thread(self, thread_id: str) -> None:
        self._saver_loop.run(self.adelete_thread, thread_id)

    @override
    def delete_for_runs(self, run_ids: Sequence[str]) -> None:
        self._saver_loop.run(self.adelete_for_runs, run_ids)

    @override
    def copy_thread(self, source_thread_id: str, target_thread_id: str) -> None:
        self._saver_loop.run(self.acopy_thread, source_thread_id, target_thread_id)

    @override
    def prune(
        self,
        thread_ids: Sequence[str],
        *,
        strategy: str = "keep_latest",
        keep_last: int | None = None,
    ) -> None:
        saver = cast("AsyncOpenPostgresCheckpointer", self)  # keep_last is its own
        self._saver_loop.run(
            saver.aprune, thread_ids, strategy=strategy, keep_last=keep_last
        )

    @override
    def get_delta_channel_history(
        self, *, config: RunnableConfig, channels: Sequence[str]
    ) -> Mapping[str, DeltaChannelHistory]:
        return self._saver_loop.run(
            self.aget_delta_channel_history, config=config, channels=channels
        )
