"""`_run_on` turns a loop that closes under it into a CheckpointerError."""

from __future__ import annotations

import asyncio
import inspect
import sys

import pytest

from open_postgres_checkpointer import CheckpointerError
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer.sync import _LoopGate, _run_on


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
