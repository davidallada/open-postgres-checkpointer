"""`_run_on` turns a loop that closes under it into a CheckpointerError."""

from __future__ import annotations

import asyncio
import gc
import inspect
import sys
import threading
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer import CheckpointerError
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer.sync import _LoopGate, _run_on

if TYPE_CHECKING:
    from collections.abc import Generator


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
