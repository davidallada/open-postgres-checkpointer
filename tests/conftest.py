"""Shared pytest hooks for the test suite."""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import os
import signal
import sys
import threading
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    _connection,
)
from open_postgres_checkpointer._connection import new_event_loop
from open_postgres_checkpointer.sync import _LoopGate

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        Callable,
        Coroutine,
        Generator,
        Iterable,
        Mapping,
    )

if sys.platform == "win32":

    def pytest_asyncio_loop_factories(
        config: pytest.Config,
        item: pytest.Item,
    ) -> Mapping[str, Callable[[], asyncio.AbstractEventLoop]]:
        """Run async tests on a selector event loop on Windows, as psycopg requires."""
        return {"selector": new_event_loop}


@pytest.fixture(scope="session", autouse=True)
def leaks_fail_the_last_test() -> Generator[None]:
    """Collect garbage while a test can still fail for it. pytest's own last collection comes
    after a pytest-xdist worker has reported, so a connection left open or a coroutine never
    awaited would pass unseen (https://github.com/pytest-dev/pytest-xdist/issues/1278)."""
    yield
    gc.collect()


@pytest.fixture
def isolated_git_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's own git config (commit signing, hooks, templates) out of the
    throwaway repositories a test creates."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture
def no_collector() -> Generator[None]:
    """Keep the garbage collector from freeing what a reference cycle holds."""
    gc.disable()
    yield
    gc.enable()


_FROM_CONN_STRING = (
    "open_postgres_checkpointer.aio.AsyncOpenPostgresCheckpointer.from_conn_string"
)


def opens(
    monkeypatch: pytest.MonkeyPatch,
    saver: object = None,
    *,
    error: BaseException | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    """Make ``from_conn_string`` yield ``saver``, or raise ``error``, without connecting.
    Returns the connection string and keywords of each call."""
    calls: list[tuple[str, dict[str, Any]]] = []

    @asynccontextmanager
    async def from_conn_string(
        conn_string: str, **kwargs: Any
    ) -> AsyncGenerator[object]:
        calls.append((conn_string, kwargs))
        if error is not None:
            raise error
        yield saver

    monkeypatch.setattr(_FROM_CONN_STRING, from_conn_string)
    return calls


@pytest.fixture
def no_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test when the CLI goes as far as opening the database."""

    def refuse(*_a: Any, **_kw: Any) -> None:
        pytest.fail("the CLI opened a connection")

    monkeypatch.setattr(_FROM_CONN_STRING, refuse)


def exit_code(
    main: Callable[[list[str]], object], argv: Iterable[str]
) -> int | str | None:
    """The exit code of a command line that must end with ``SystemExit``."""
    with pytest.raises(SystemExit) as exited:
        main(list(argv))
    return exited.value.code


def fails_with(error: BaseException) -> Callable[..., Coroutine[Any, Any, None]]:
    """A coroutine function, in place of a command's own, that raises ``error``."""

    async def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    return fail


@pytest.fixture
def loops_made(monkeypatch: pytest.MonkeyPatch) -> list[asyncio.AbstractEventLoop]:
    """Put a factory in place of the one the command lines take their event loop from,
    and return the loops it has made."""
    made: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    monkeypatch.setattr(_connection, "new_event_loop", factory)
    return made


@contextmanager
def sync_saver_on_a_loop() -> Generator[OpenPostgresCheckpointer]:
    """A sync saver without a database, on a loop running in its own daemon thread. Leaving
    the block never waits for good: a test may have blocked that thread. A test that passed
    all the same fails when the thread does not end."""
    loop = asyncio.new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()
    no_database = cast("AsyncOpenPostgresCheckpointer", SimpleNamespace(serde=None))
    try:
        yield OpenPostgresCheckpointer(no_database, loop, _LoopGate())
    finally:
        loop.call_soon_threadsafe(loop.stop)
        runner.join(timeout=10)  # a hang guard, not a latency claim
        if not runner.is_alive():
            loop.close()
    assert not runner.is_alive(), "the saver's loop did not end"


def _waits_for_a_call(thread_id: int) -> bool:
    """Whether thread ``thread_id`` waits for the result of a call on another thread's loop."""
    frame = sys._current_frames().get(thread_id)
    while frame is not None:
        code = frame.f_code
        if code.co_name in {"result", "wait"} and Path(code.co_filename).parts[-3:] == (
            "concurrent",
            "futures",
            "_base.py",
        ):
            return True
        frame = frame.f_back
    return False


@pytest.fixture
def press_ctrl_c() -> Generator[Callable[[], None]]:
    """Ctrl-C for the main thread while it waits for a call, to be used from another thread.
    It sends SIGINT until the signal is noticed: Python does not see one that comes in the
    moment before the thread blocks until the wait is over. However many it sends, one
    KeyboardInterrupt is raised."""
    main = threading.main_thread().ident or 0
    noticed = threading.Event()

    def interrupt_once(*_: object) -> None:
        if not noticed.is_set():
            noticed.set()
            raise KeyboardInterrupt

    def press() -> None:
        for _ in range(3000):  # 30 s: a hang guard, not a latency claim
            if _waits_for_a_call(main):
                signal.pthread_kill(main, signal.SIGINT)
            if noticed.wait(0.01):
                return

    previous = signal.signal(signal.SIGINT, interrupt_once)
    yield press
    signal.signal(signal.SIGINT, previous)


@dataclasses.dataclass
class Item:
    """A type of the tests' own, for a serializer's msgpack allowlist."""

    value: int


ITEM_ALLOWLIST = {(Item.__module__, Item.__qualname__)}


class OpenPool:
    """A stand-in for an open pool that holds no connections: a saver built on it answers
    only what it can without the database."""

    closed = False
    name = "stub-pool"

    def connection(self) -> Any:
        msg = "no statement may be sent"
        raise AssertionError(msg)


def stub_saver(**kwargs: Any) -> AsyncOpenPostgresCheckpointer:
    """A saver on an ``OpenPool``: a call that would send a statement fails."""
    return AsyncOpenPostgresCheckpointer(cast("Any", OpenPool()), **kwargs)
