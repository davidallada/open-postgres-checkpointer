"""The async saver's synchronous methods without a database: which thread and which event
loop a call is refused on, and what a call gets when it or its loop ends early. What the
methods read and write is in ``tests/integration/test_sync_calls.py``."""

from __future__ import annotations

import asyncio
import gc
import signal
import subprocess
import sys
import threading
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import product
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, CheckpointerError
from open_postgres_checkpointer._connection import new_event_loop

from .conftest import ITEM_ALLOWLIST, stub_saver

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Generator

_CONFIG: Any = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}

#: Each synchronous method, by the name of the async method its error tells to await.
_CALLS: dict[str, Callable[[AsyncOpenPostgresCheckpointer], object]] = {
    "aget_tuple": lambda s: s.get_tuple(_CONFIG),
    "alist": lambda s: next(s.list(_CONFIG)),
    "aput": lambda s: s.put(_CONFIG, empty_checkpoint(), {}, {}),
    "aput_writes": lambda s: s.put_writes(_CONFIG, [("c", 1)], "task"),
    "adelete_thread": lambda s: s.delete_thread("t"),
    "adelete_for_runs": lambda s: s.delete_for_runs(["r"]),
    "acopy_thread": lambda s: s.copy_thread("t", "u"),
    "aprune": lambda s: s.prune(["t"], keep_last=1),
    "aget_delta_channel_history": lambda s: s.get_delta_channel_history(
        config=_CONFIG, channels=["c"]
    ),
}
each_method = pytest.mark.parametrize("name", _CALLS)


def _instead(name: str) -> str:
    """What the error of a call on the loop's own thread says to write, as a pattern."""
    if name == "alist":  # an async iterator, which cannot be awaited
        return r"forever: loop over alist\(\) with async for there"
    return rf"forever: await {name}\(\) there"


async def _build_saver() -> AsyncOpenPostgresCheckpointer:
    """A stub saver built on the running loop."""
    return stub_saver()


async def _running_loop() -> object:
    return asyncio.get_running_loop()


@contextmanager
def _saver_on_a_loop() -> Generator[
    tuple[AsyncOpenPostgresCheckpointer, asyncio.AbstractEventLoop]
]:
    """A saver built on an event loop that another thread runs, and that loop. A test may
    stop or close the loop."""
    loop = new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()

    saver = asyncio.run_coroutine_threadsafe(_build_saver(), loop).result(timeout=10)
    try:
        yield saver, loop
    finally:
        if not loop.is_closed():
            loop.call_soon_threadsafe(loop.stop)
            runner.join(timeout=10)
            loop.close()
        asyncio.run(saver.aclose())


def _answers(
    monkeypatch: pytest.MonkeyPatch, answer: Callable[[], Awaitable[object]]
) -> None:
    """Make ``aget_tuple`` do ``answer`` instead of reading."""

    async def aget_tuple(_self: object, _config: object) -> object:
        return await answer()

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "aget_tuple", aget_tuple)


# ── where a call is refused ─────────────────────────────────────────────────


@each_method
async def test_a_call_on_the_loops_own_thread_names_the_method_to_await(
    name: str,
) -> None:
    async with stub_saver() as saver:
        with pytest.raises(CheckpointerError, match=_instead(name)):
            _CALLS[name](saver)


async def test_a_saver_first_called_on_a_loops_thread_names_the_method_to_await() -> (
    None
):
    """Built outside any loop, it does not know this one yet; waiting here would hang all
    the same."""
    saver = await asyncio.to_thread(stub_saver)
    with pytest.raises(CheckpointerError, match=r"await aget_tuple\(\)"):
        saver.get_tuple(_CONFIG)
    await saver.aclose()


@each_method
def test_a_saver_that_has_seen_no_loop_says_so(name: str) -> None:
    saver = stub_saver()
    with pytest.raises(CheckpointerError, match="there was none yet"):
        _CALLS[name](saver)
    asyncio.run(saver.aclose())


@pytest.mark.parametrize("closed", [True, False], ids=["closed", "stopped"])
@each_method
def test_a_saver_whose_loop_ended_says_so(name: str, *, closed: bool) -> None:
    loop = new_event_loop()

    saver = loop.run_until_complete(_build_saver())
    if closed:
        loop.close()
    with pytest.raises(CheckpointerError, match="closed or not running"):
        _CALLS[name](saver)
    loop.close()
    asyncio.run(saver.aclose())


async def test_a_saver_built_outside_a_loop_takes_the_one_it_is_used_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _answers(monkeypatch, _running_loop)
    saver = await asyncio.to_thread(stub_saver)
    async with saver:
        used_on = await asyncio.to_thread(saver.get_tuple, _CONFIG)
    assert used_on is asyncio.get_running_loop()


def test_a_saver_whose_first_loop_closed_takes_the_next_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def use(saver: AsyncOpenPostgresCheckpointer) -> None:
        async with saver:
            used_on = await asyncio.to_thread(saver.get_tuple, _CONFIG)
        assert used_on is asyncio.get_running_loop()

    _answers(monkeypatch, _running_loop)
    asyncio.run(use(asyncio.run(_build_saver())))


def test_an_async_call_on_another_loop_leaves_the_running_one_in_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such as ``asyncio.run(graph.ainvoke())`` in a worker thread: that loop is gone when
    the next synchronous call needs one."""

    async def enter(saver: AsyncOpenPostgresCheckpointer) -> None:
        await saver.__aenter__()

    _answers(monkeypatch, _running_loop)
    with _saver_on_a_loop() as (saver, loop):
        asyncio.run(enter(saver))
        assert cast("object", saver.get_tuple(_CONFIG)) is loop


async def test_an_allowlist_clone_made_before_the_first_async_call_has_the_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LangGraph clones the saver when it compiles a graph, which can come before any loop."""
    served_by: list[object] = []

    async def aget_tuple(self: object, _config: object) -> None:
        served_by.append(self)

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "aget_tuple", aget_tuple)

    def build() -> tuple[AsyncOpenPostgresCheckpointer, AsyncOpenPostgresCheckpointer]:
        saver = stub_saver(serde=JsonPlusSerializer(allowed_msgpack_modules=None))
        clone = saver.with_allowlist(ITEM_ALLOWLIST)
        return saver, cast("AsyncOpenPostgresCheckpointer", clone)

    saver, clone = await asyncio.to_thread(build)
    assert clone is not saver
    async with saver:
        await asyncio.to_thread(clone.get_tuple, _CONFIG)
    assert served_by == [clone]


#: A child forked from an async application has the loop object, which still says it runs,
#: and the pool, whose connections are the parent's.
_FORKED = """
import asyncio, ctypes, os, signal, sys
from langgraph.checkpoint.base import empty_checkpoint
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, CheckpointerError

CONFIG = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}

class Pool:
    closed = False
    name = "stub"
    def connection(self):
        print("asked the parent's pool for a connection", flush=True)
        os._exit(5)

async def enter(saver):
    async with saver:
        pass

CALLS = {
    "get_tuple": lambda s: s.get_tuple(CONFIG),
    "aget_tuple": lambda s: asyncio.run(s.aget_tuple(CONFIG)),
    "alist": lambda s: asyncio.run(anext(s.alist(CONFIG))),
    "aput": lambda s: asyncio.run(
        s.aput(CONFIG, empty_checkpoint() | {"channel_values": {"c": [1]}}, {}, {"c": "1"})
    ),
    "aput_writes": lambda s: asyncio.run(
        s.aput_writes(
            {"configurable": CONFIG["configurable"] | {"checkpoint_id": "1"}}, [("c", 1)], "task"
        )
    ),
    "setup": lambda s: asyncio.run(s.setup()),
    "async with": lambda s: asyncio.run(enter(s)),
}

def in_child(saver, fork=os.fork):
    pid = fork()
    if pid == 0:
        signal.alarm(10)  # ends a child that hangs
        try:
            CALLS[sys.argv[1]](saver)
        except CheckpointerError as e:
            os._exit(0 if "before a fork" in str(e) else 3)
        os._exit(4)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])

async def on_a_loop(*fork):
    saver = AsyncOpenPostgresCheckpointer(Pool())
    return await asyncio.to_thread(in_child, saver, *fork) if fork else saver

if sys.argv[2] == "loop runs":
    code = asyncio.run(on_a_loop(os.fork))
elif sys.argv[2] == "loop runs, fork without hooks":
    code = asyncio.run(on_a_loop(ctypes.PyDLL(None).fork))
elif sys.argv[2] == "loop ended":
    code = in_child(asyncio.run(on_a_loop()))
else:
    code = in_child(AsyncOpenPostgresCheckpointer(Pool()))
print(code, flush=True)
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX fork required")
@pytest.mark.parametrize(
    ("call", "parent"),
    [
        *product(
            (
                "get_tuple",
                "aget_tuple",
                "alist",
                "aput",
                "aput_writes",
                "setup",
                "async with",
            ),
            ("loop runs", "loop ended", "saver not used yet"),
        ),
        # as uWSGI forks
        ("get_tuple", "loop runs, fork without hooks"),
    ],
)
def test_a_forked_child_gets_an_error_and_leaves_the_parents_pool_alone(
    call: str, parent: str
) -> None:
    """On a connection of the parent's, each process could read the other's rows. A put would
    first wait forever for the codec thread, which the fork left behind."""
    child = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-W", "ignore", "-c", _FORKED, call, parent],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert child.stdout == "0\n", child.stderr


# ── a call or a loop that ends early ────────────────────────────────────────


def test_a_loop_that_stops_during_a_call_ends_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """And cancels the call, so that it does not write if the loop runs again."""
    monkeypatch.setattr("open_postgres_checkpointer._bridge._LOOP_CHECK_S", 0.05)
    cancelled: list[bool] = []

    with _saver_on_a_loop() as (saver, loop):

        async def stop_the_loop() -> None:
            loop.stop()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

        _answers(monkeypatch, stop_the_loop)
        with pytest.raises(CheckpointerError, match="stopped during this call"):
            saver.get_tuple(_CONFIG)
        loop.run_until_complete(asyncio.sleep(0.01))
        assert cancelled == [True]


def test_a_loop_closed_as_the_call_is_made_refuses_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def closed(*_args: object) -> None:
        msg = "Event loop is closed"
        raise RuntimeError(msg)

    with _saver_on_a_loop() as (saver, _), monkeypatch.context() as m:
        m.setattr(asyncio, "run_coroutine_threadsafe", closed)
        with pytest.raises(CheckpointerError, match="did nothing"):
            saver.get_tuple(_CONFIG)


def test_a_call_cancelled_on_the_loop_raises_an_error_langgraph_does_not_drop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As when ``asyncio.run()`` ends under it. LangGraph ignores the bare
    ``CancelledError`` of a checkpoint it stores in the background."""

    async def cancelled() -> None:
        cast("asyncio.Task[Any]", asyncio.current_task()).cancel()
        await asyncio.sleep(60)

    _answers(monkeypatch, cancelled)
    with (
        _saver_on_a_loop() as (saver, _),
        pytest.raises(CheckpointerError, match="cancelled"),
    ):
        saver.get_tuple(_CONFIG)


@pytest.mark.usefixtures("no_collector")
def test_a_failed_call_is_freed_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """As in the sync saver, see ``tests/test_sync_hazards.py``."""

    class State:
        pass

    states: list[weakref.ref[State]] = []

    async def save() -> None:
        state = State()
        states.append(weakref.ref(state))
        raise ValueError

    _answers(monkeypatch, save)
    with _saver_on_a_loop() as (saver, loop):
        with pytest.raises(ValueError):  # noqa: PT011 -- the one raised above
            saver.get_tuple(_CONFIG)
        # after it, the loop is done with the call
        asyncio.run_coroutine_threadsafe(asyncio.sleep(0), loop).result(timeout=10)
        assert [state() for state in states] == [None]


def test_an_exit_in_the_callers_code_reaches_the_caller_and_not_the_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def leave() -> None:
        sys.exit(3)

    _answers(monkeypatch, leave)
    with _saver_on_a_loop() as (saver, loop):
        with pytest.raises(SystemExit) as raised:
            saver.get_tuple(_CONFIG)
        assert raised.value.code == 3
        assert loop.is_running()


def test_a_timeout_error_of_the_call_is_not_taken_for_one_of_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def time_out() -> None:
        raise TimeoutError("the server's")

    _answers(monkeypatch, time_out)
    with (
        _saver_on_a_loop() as (saver, _),
        pytest.raises(TimeoutError, match="the server's"),
    ):
        saver.get_tuple(_CONFIG)


@pytest.mark.skipif(
    not hasattr(signal, "pthread_kill"), reason="POSIX pthread_kill required"
)
def test_ctrl_c_in_the_waiting_thread_cancels_the_call(
    monkeypatch: pytest.MonkeyPatch, press_ctrl_c: Callable[[], None]
) -> None:
    cancelled = threading.Event()

    async def blocked() -> None:
        press_ctrl_c()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    _answers(monkeypatch, blocked)
    with _saver_on_a_loop() as (saver, _):
        with pytest.raises(KeyboardInterrupt):
            saver.get_tuple(_CONFIG)
        assert cancelled.wait(timeout=10)


async def test_closing_does_not_wait_for_a_thread_that_a_call_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker threads of the application can hold all of asyncio's own, waiting for calls
    that only end once the block has been left."""
    started, over = asyncio.Event(), asyncio.Event()

    async def blocked() -> None:
        started.set()
        await over.wait()

    _answers(monkeypatch, blocked)
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(1))
    saver = stub_saver()
    call = asyncio.create_task(asyncio.to_thread(saver.get_tuple, _CONFIG))
    try:
        async with asyncio.timeout(10):  # a hang guard, not a latency claim
            await started.wait()
            await saver.aclose()
    finally:
        over.set()
        await call


async def test_the_callers_contextvars_reach_the_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such as a tenant's encryption key that the serde reads."""
    key: ContextVar[str] = ContextVar("key", default="none")

    async def answer() -> str:
        return key.get()

    async def alist(_self: object, *_: object, **__: object) -> AsyncIterator[str]:
        yield key.get()

    _answers(monkeypatch, answer)
    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "alist", alist)

    def as_tenant(tenant: str) -> tuple[object, object]:
        key.set(tenant)
        return saver.get_tuple(_CONFIG), next(saver.list(_CONFIG))

    async with stub_saver() as saver:
        seen = await asyncio.gather(
            *(asyncio.to_thread(as_tenant, tenant) for tenant in "abc")
        )
    assert seen == [("a", "a"), ("b", "b"), ("c", "c")]
    assert key.get() == "none"


async def test_a_codec_thread_that_cannot_start_fails_only_that_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Out of threads for a moment, unlike at exit, when Python takes no job again."""

    def start(_self: threading.Thread) -> None:
        raise RuntimeError("can't start new thread")

    async with stub_saver() as saver:
        with monkeypatch.context() as m:
            m.setattr(threading.Thread, "start", start)
            with pytest.raises(RuntimeError, match="can't start"):
                await saver._on_codec_thread(lambda: 1)
        assert (
            await saver._on_codec_thread(threading.get_ident) != threading.get_ident()
        )


# ── list ────────────────────────────────────────────────────────────────────


def _listing(
    monkeypatch: pytest.MonkeyPatch, *, page: int
) -> tuple[list[int], threading.Event]:
    """Make ``alist`` yield 0, 1, 2 and so on, and ``list`` hop ``page`` items at a time.
    Returns the items made so far, and an event set once the async generator is closed."""
    made: list[int] = []
    closed = threading.Event()

    async def alist(_self: object, *_: object, **__: object) -> AsyncIterator[int]:
        try:
            while True:
                made.append(len(made))
                yield made[-1]
        finally:
            closed.set()

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "alist", alist)
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", page)
    return made, closed


def test_a_list_reads_a_page_at_a_time_and_is_closed_when_the_caller_stops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made, closed = _listing(monkeypatch, page=2)
    with _saver_on_a_loop() as (saver, _):
        items = saver.list(_CONFIG)
        assert made == []  # nothing is read before the first item is asked for
        assert cast("object", next(items)) == 0
        assert made == [0, 1]
        del items
        assert closed.wait(timeout=10)
        assert made == [0, 1]


def test_a_list_that_its_loop_closed_does_not_end_as_if_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``asyncio.run()`` closes every async generator once its main coroutine returned, and
    then waits for the worker threads, which can be between two pages of a listing."""
    _listing(monkeypatch, page=2)
    with _saver_on_a_loop() as (saver, loop):
        items = saver.list(_CONFIG)
        assert [cast("object", next(items)), next(items)] == [0, 1]
        asyncio.run_coroutine_threadsafe(loop.shutdown_asyncgens(), loop).result(10)
        with pytest.raises(CheckpointerError, match="cut short"):
            next(items)


@each_method
def test_a_call_on_the_thread_of_a_newer_loop_names_the_method_to_await(
    name: str,
) -> None:
    """The saver knows only its first loop, which has ended."""

    saver = asyncio.run(_build_saver())

    async def call() -> None:
        with pytest.raises(CheckpointerError, match=_instead(name)):
            _CALLS[name](saver)
        await saver.aclose()

    asyncio.run(call())


@pytest.mark.usefixtures("no_collector")
async def test_a_list_collected_on_the_loops_thread_is_closed_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garbage collection runs on whichever thread allocates, so mostly on the loop's.
    Waiting there for the loop to close the generator would hang the application."""
    _, closed = _listing(monkeypatch, page=1)
    async with stub_saver() as saver:

        def abandon() -> weakref.ref[object]:
            items = saver.list(_CONFIG)
            next(items)
            cycle: list[object] = [items]
            cycle.append(cycle)  # only a collection can free it now
            return weakref.ref(items)

        abandoned = await asyncio.to_thread(abandon)
        assert abandoned() is not None
        gc.collect()
        assert abandoned() is None
        async with asyncio.timeout(10):
            while not closed.is_set():
                await asyncio.sleep(0)


def test_a_list_hands_out_what_it_read_before_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def alist(_self: object, *_: object, **__: object) -> AsyncIterator[int]:
        yield 1
        yield 2
        msg = "the third cannot be read"
        raise ValueError(msg)

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "alist", alist)
    with _saver_on_a_loop() as (saver, _):
        items = cast("Generator[object]", saver.list(_CONFIG))
        assert [next(items), next(items)] == [1, 2]
        with pytest.raises(ValueError, match="third"):
            next(items)
