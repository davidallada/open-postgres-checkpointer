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
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer import CheckpointerError
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer.sync import (
    _end_calls,
    _LoopGate,
    _run_on,
    _shutdown_asyncgens,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Generator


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


def test_a_call_after_gate_closing_raises_without_submitting() -> None:
    async def work() -> None:  # pragma: no cover - never awaited
        pass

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


def test_an_iterator_collected_while_a_call_is_submitted_does_not_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garbage collection can run at any allocation, so also while the thread holds the
    gate's lock. An abandoned iterator it frees there closes itself with a call of its own."""

    async def work(result: str) -> str:
        return result

    loop = asyncio.new_event_loop()
    gate = _LoopGate()
    results: list[str] = []

    def iterator() -> Generator[object]:
        cycle: list[object] = []
        try:
            cycle.append((yield cycle))
        finally:
            results.append(_run_on(loop, work("closed"), gate))

    submit = asyncio.run_coroutine_threadsafe

    def submit_and_collect(*args: Any) -> Any:
        monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit)
        gc.collect()
        return submit(*args)

    def call() -> None:
        abandoned = iterator()
        cycle: Any = next(abandoned)
        cycle.append(abandoned)  # only the garbage collector can free it now
        del abandoned, cycle
        monkeypatch.setattr(asyncio, "run_coroutine_threadsafe", submit_and_collect)
        results.append(_run_on(loop, work("returned"), gate))

    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()
    caller = threading.Thread(target=call, daemon=True)
    caller.start()
    caller.join(timeout=10)  # a deadlock must fail the test, not hang it
    loop.call_soon_threadsafe(loop.stop)
    runner.join()
    loop.close()

    assert results == ["closed", "returned"]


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
