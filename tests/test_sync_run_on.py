"""`_run_on` turns a loop that closes under it into a CheckpointerError, and how the exit
ends what still runs on the loop."""

from __future__ import annotations

import asyncio
import gc
import inspect
import signal
import sys
import threading
import time
from concurrent.futures import Future
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer.sync import (
    _JOBS_DO_NOT_WAKE_THE_LOOP,
    _end_calls,
    _leave,
    _LoopGate,
    _run_loop,
    _run_on,
    _shutdown_asyncgens,
    _submit,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator, Iterator


def test_a_call_racing_loop_close_raises_checkpointer_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def closed(*_args: object, **_kwargs: object) -> None:
        msg = "Event loop is closed"
        raise RuntimeError(msg)

    async def work() -> None:  # pragma: no cover - never awaited
        pass

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", closed)
    loop = asyncio.new_event_loop()
    coro = work()
    try:
        with pytest.raises(CheckpointerError, match="is closed"):
            _run_on(loop, coro, _LoopGate())
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    finally:
        loop.close()


def test_a_call_after_gate_closing_raises_without_submitting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def work() -> None:  # pragma: no cover - never awaited
        pass

    def submitted(*_args: object) -> None:
        # the loop never runs, so a real submission would leave the call waiting on it
        pytest.fail("the call was submitted to the loop")

    monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submitted)
    loop = asyncio.new_event_loop()
    gate = _LoopGate()
    gate.closing = True
    coro = work()
    try:
        with pytest.raises(CheckpointerError, match="is closed"):
            _run_on(loop, coro, gate)
        assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    finally:
        loop.close()


@contextmanager
def _saver_on_a_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> Generator[OpenPostgresCheckpointer]:
    """A sync saver without a database, on a loop running in its own thread, that reads
    iterators one item at a time."""
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    loop = asyncio.new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()
    no_database = cast("AsyncOpenPostgresCheckpointer", SimpleNamespace(serde=None))
    try:
        yield OpenPostgresCheckpointer(no_database, loop, _LoopGate())
    finally:
        loop.call_soon_threadsafe(loop.stop)
        runner.join()
        loop.close()


async def _rows_slow_to_close(closed: threading.Event) -> AsyncGenerator[int]:
    """Rows without end that take a moment to close, and then set ``closed``."""
    try:
        while True:
            yield 1
    finally:
        await asyncio.sleep(0.1)
        closed.set()


def test_an_iterator_stopped_early_is_closed_before_the_caller_goes_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed = threading.Event()
    with _saver_on_a_loop(monkeypatch) as saver:
        for _ in saver._iterate(_rows_slow_to_close(closed)):
            break
        assert closed.is_set()


def test_the_exit_waits_for_an_iterator_closed_during_a_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed = threading.Event()
    with _saver_on_a_loop(monkeypatch) as saver:
        iterator = saver._iterate(_rows_slow_to_close(closed))
        next(iterator)
        saver._gate.in_call.add(threading.get_ident())  # as in the middle of a call
        cast("Generator[int]", iterator).close()
        _end_calls(saver._loop, saver._gate)
        assert closed.is_set()


def test_the_exit_waits_for_an_iterator_collected_on_the_loops_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Else the loop is stopped under it: the generator never ends, and an export's
    connection is not given back."""
    closed = threading.Event()

    async def close(iterator: Iterator[int]) -> None:
        cast("Generator[int]", iterator).close()  # where the collector can run it

    with _saver_on_a_loop(monkeypatch) as saver:
        iterator = saver._iterate(_rows_slow_to_close(closed))
        next(iterator)
        saver._run(close(iterator))
        _end_calls(saver._loop, saver._gate)
        assert closed.is_set()


def test_an_iterator_hands_out_what_it_read_before_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """As the async iterator does, whatever the size of a page."""

    async def rows() -> AsyncGenerator[int]:
        yield 1
        yield 2
        msg = "the third row cannot be read"
        raise ValueError(msg)

    with _saver_on_a_loop(monkeypatch) as saver:
        monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 10)
        iterator = saver._iterate(rows())
        assert [next(iterator), next(iterator)] == [1, 2]
        with pytest.raises(ValueError, match="third row"):
            next(iterator)


def test_an_iterator_collected_during_a_call_does_not_wait_for_the_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garbage collection can run at any allocation, so also while this thread submits a
    call or waits for its result, with a lock held that the loop needs. An abandoned
    iterator it frees there must not wait to be closed. Here that would last until the
    call has run."""
    called = asyncio.Event()
    closed = threading.Event()

    async def rows() -> AsyncGenerator[int]:
        try:
            while True:
                yield 1
        finally:
            await called.wait()
            closed.set()

    async def call() -> None:
        called.set()

    listing = rows()  # held here, else the collection may close it before its iterator
    submit = asyncio.run_coroutine_threadsafe

    def collect_and_submit(*args: Any) -> Any:
        monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)
        gc.collect()
        return submit(*args)

    def abandon_an_iterator_and_call(saver: OpenPostgresCheckpointer) -> None:
        iterator = saver._iterate(listing)
        next(iterator)
        cycle: list[object] = [iterator]
        cycle.append(cycle)  # only the collection above can free it now
        del iterator, cycle
        monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", collect_and_submit)
        saver._run(call())

    gc.disable()
    try:
        with _saver_on_a_loop(monkeypatch) as saver:
            caller = threading.Thread(
                target=abandon_an_iterator_and_call, args=(saver,), daemon=True
            )
            caller.start()
            caller.join(timeout=10)  # a deadlock must fail the test, not hang it
            assert not caller.is_alive()
            assert closed.wait(timeout=10)
    finally:
        gc.enable()


@pytest.mark.skipif(
    not hasattr(signal, "pthread_kill"), reason="POSIX pthread_kill required"
)
def test_two_cancellations_of_a_call_are_never_closer_than_the_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closer together, psycopg drops its request to cancel the statement in the server,
    which can then commit after the caller got its error. Here Ctrl-C comes twice, just
    before the exit cancels the call itself."""
    wait_s = 0.4
    monkeypatch.setattr("open_postgres_checkpointer.sync._CLOSE_WAIT_S", wait_s)
    cancelled_at: list[float] = []

    async def call() -> None:
        while len(cancelled_at) < 2:
            try:
                await asyncio.sleep(10)
                break  # never cancelled again: fail the test instead of hanging it
            except asyncio.CancelledError:
                cancelled_at.append(time.monotonic())

    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    gate = _LoopGate()
    threading.Thread(
        target=lambda: _run_on(loop, call(), gate), name="caller", daemon=True
    ).start()
    while not gate.calls:
        time.sleep(0.01)
    main = threading.get_ident()

    def interrupt_twice() -> None:
        while not gate.closing:
            time.sleep(0.01)
        for pause in (wait_s * 0.7, wait_s * 0.1):
            time.sleep(pause)
            if gate.calls:  # else it would interrupt the test run
                signal.pthread_kill(main, signal.SIGINT)

    interrupts = threading.Thread(target=interrupt_twice)
    interrupts.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            _end_calls(loop, gate)
    finally:
        interrupts.join()
        loop.call_soon_threadsafe(loop.stop)
        thread.join()
        loop.close()

    first, second = cancelled_at
    assert second - first >= wait_s


def test_a_call_submitted_as_the_loop_stops_is_answered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A block that was collected stops the loop without refusing calls first."""
    loop = new_event_loop()
    gate = _LoopGate()
    run_forever = loop.run_forever
    answers: list[Future[str]] = []

    async def call() -> str:
        await asyncio.sleep(0.05)
        return "answered"

    def run_then_submit() -> None:
        run_forever()
        if not answers:  # run_until_complete() comes here too
            answers.append(_submit(loop, call(), gate))

    monkeypatch.setattr(loop, "run_forever", run_then_submit)
    loop.call_soon(loop.stop)
    _run_loop(loop, gate, AsyncExitStack())
    assert answers[0].result(timeout=0) == "answered"


def test_a_call_made_while_the_loops_thread_closes_the_pool_is_refused() -> None:
    """Accepted, it would never return: the loop is closed next."""
    loop = new_event_loop()
    gate = _LoopGate()
    stack = AsyncExitStack()
    refused: list[bool] = []

    async def call() -> None:  # pragma: no cover - never awaited
        pass

    async def close_the_pool() -> None:
        with pytest.raises(CheckpointerError, match="is closed"):
            _submit(loop, call(), gate)
        refused.append(True)

    stack.push_async_callback(close_the_pool)
    loop.call_soon(loop.stop)
    _run_loop(loop, gate, stack)
    assert refused == [True]


#: What gevent says it has replaced after each of its patches, read from gevent 26.9.0.
_GEVENT_PATCHES = {
    "patch_all()": {"threading.get_ident", "queue.SimpleQueue", "select.select"},
    "patch_all(thread=False)": {"queue.SimpleQueue", "select.select"},
    "patch_thread()": {"threading.get_ident"},
    "patch_thread(threading=False)": {"_thread.get_ident"},
    "patch_select()": {"select.select"},
    "patch_queue()": {"queue.SimpleQueue"},
}


def _patched_by_gevent(monkeypatch: pytest.MonkeyPatch, patch: str) -> None:
    """Stand in for ``gevent.monkey``, which the project does not install, after ``patch``."""
    replaced = _GEVENT_PATCHES[patch]
    modules = {name.partition(".")[0] for name in replaced}
    if "_thread" in modules:
        modules.add("threading")  # gevent says so though it left that module alone
    monkey = SimpleNamespace(
        is_module_patched=modules.__contains__,
        is_object_patched=lambda module, name: f"{module}.{name}" in replaced,  # pyright: ignore[reportUnknownLambdaType]
    )
    monkeypatch.setitem(sys.modules, "gevent.monkey", cast("Any", monkey))


async def _answer() -> str:
    return "answered"


def test_the_releases_whose_asyncio_does_not_wake_the_loop() -> None:
    """asyncio does what the constant says in the Python that runs this test."""

    async def set_on_the_loops_thread() -> bool:
        job: Future[None] = Future()
        waiting = asyncio.wrap_future(job)
        job.set_result(None)
        return waiting.done()  # else its result comes with a call that wakes the loop

    assert asyncio.run(set_on_the_loops_thread()) is _JOBS_DO_NOT_WAKE_THE_LOOP


@pytest.mark.parametrize(
    ("patch", "jobs_do_not_wake"),
    [
        ("patch_all()", True),
        ("patch_all(thread=False)", False),
        ("patch_all(thread=False)", True),
        ("patch_thread()", False),
        ("patch_thread()", True),
        ("patch_queue()", False),
        ("patch_queue()", True),
    ],
)
def test_a_saver_is_not_opened_where_it_would_hang_under_gevent(
    monkeypatch: pytest.MonkeyPatch, patch: str, jobs_do_not_wake: bool
) -> None:
    monkeypatch.setattr(
        "open_postgres_checkpointer.sync._JOBS_DO_NOT_WAKE_THE_LOOP", jobs_do_not_wake
    )
    _patched_by_gevent(monkeypatch, patch)
    with (
        pytest.raises(CheckpointerError, match="gthread"),
        OpenPostgresCheckpointer.from_conn_string("host=/nowhere"),
    ):
        pass


@pytest.mark.parametrize(
    ("patch", "jobs_do_not_wake"),
    [
        ("patch_all()", False),
        ("patch_thread(threading=False)", False),
        ("patch_thread(threading=False)", True),
        ("patch_select()", False),
        ("patch_select()", True),
    ],
)
def test_a_saver_opened_where_it_works_under_gevent_answers(
    monkeypatch: pytest.MonkeyPatch, patch: str, jobs_do_not_wake: bool
) -> None:
    @asynccontextmanager
    async def no_database(*_: object, **__: object) -> AsyncGenerator[object]:
        yield SimpleNamespace(serde=None)

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "from_conn_string", no_database)
    monkeypatch.setattr(
        "open_postgres_checkpointer.sync._JOBS_DO_NOT_WAKE_THE_LOOP", jobs_do_not_wake
    )
    _patched_by_gevent(monkeypatch, patch)
    with OpenPostgresCheckpointer.from_conn_string("host=/nowhere") as saver:
        assert saver._run(_answer()) == "answered"
    assert saver._loop.is_closed()  # leaving waited for it, as without gevent


@pytest.mark.parametrize("patch", ["patch_all()", "patch_thread()"])
def test_a_call_after_gevent_patched_threads_is_refused(
    monkeypatch: pytest.MonkeyPatch, patch: str
) -> None:
    """gunicorn patches after its ``post_fork`` hook, where the saver was opened."""
    with _saver_on_a_loop(monkeypatch) as saver:
        _patched_by_gevent(monkeypatch, patch)
        with pytest.raises(CheckpointerError, match="gthread"):
            saver._run(_answer())


@pytest.mark.parametrize(
    "patch",
    [
        "patch_all(thread=False)",
        "patch_thread(threading=False)",
        "patch_select()",
        "patch_queue()",
    ],
)
def test_a_call_after_gevent_patched_no_threads_is_answered(
    monkeypatch: pytest.MonkeyPatch, patch: str
) -> None:
    with _saver_on_a_loop(monkeypatch) as saver:
        _patched_by_gevent(monkeypatch, patch)
        assert saver._run(_answer()) == "answered"


def test_leaving_the_block_after_gevent_patched_threads_does_not_wait(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Else the error of the refused call never reaches the application."""
    loop, gate, stack = new_event_loop(), _LoopGate(), AsyncExitStack()
    thread = threading.Thread(target=_run_loop, args=(loop, gate, stack), daemon=True)
    thread.start()
    go_on = threading.Event()
    loop.call_soon_threadsafe(go_on.wait, 10)  # the loop does not answer meanwhile
    _patched_by_gevent(monkeypatch, "patch_all()")

    _leave(loop, gate, stack, thread, collected=False)

    assert not loop.is_closed()
    go_on.set()
    thread.join(timeout=10)
    assert loop.is_closed()


def test_closing_a_generator_that_does_not_end_has_a_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such as an export left open whose server stopped answering."""
    monkeypatch.setattr("open_postgres_checkpointer.sync._CLOSE_WAIT_S", 0.05)

    async def stuck() -> AsyncGenerator[int]:
        try:
            yield 1
        finally:
            await asyncio.Event().wait()

    async def main() -> None:
        left_open = stuck()
        await anext(left_open)
        await asyncio.wait_for(_shutdown_asyncgens(), timeout=10)

    asyncio.run(main())


def test_new_event_loop_uses_selector_loop_on_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sentinel = object()
    monkeypatch.setattr(sys, "platform", "win32")
    monkeypatch.setattr(asyncio, "SelectorEventLoop", lambda: sentinel)

    assert new_event_loop() is sentinel


def test_new_event_loop_uses_default_loop_off_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sentinel = object()
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(asyncio, "new_event_loop", lambda: sentinel)

    assert new_event_loop() is sentinel
