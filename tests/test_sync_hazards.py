"""What can go wrong on the sync saver's loop that the caller's thread must be told of."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import threading
import weakref
from concurrent.futures import CancelledError, Future, wait
from contextlib import contextmanager
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import pytest

from open_postgres_checkpointer import OpenPostgresCheckpointer
from open_postgres_checkpointer.ext import import_thread_stream
from open_postgres_checkpointer.sync import _LoopGate

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer


@contextmanager
def _saver_on_a_loop() -> Generator[OpenPostgresCheckpointer]:
    """A sync saver without a database, on a loop running in its own daemon thread. Leaving
    the block never waits for that thread: a test here may have blocked it for good."""
    loop = asyncio.new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()
    no_database = cast("AsyncOpenPostgresCheckpointer", SimpleNamespace(serde=None))
    try:
        yield OpenPostgresCheckpointer(no_database, loop, _LoopGate())
    finally:
        loop.call_soon_threadsafe(loop.stop)
        runner.join(timeout=5)
        if not runner.is_alive():
            loop.close()


def _in_thread(call: Callable[[], object]) -> Future[object]:
    """``call``'s outcome, made in a daemon thread: a stranded one must not hang the run."""
    outcome: Future[object] = Future()

    def work() -> None:
        try:
            outcome.set_result(call())
        except BaseException as e:  # handed to the test
            outcome.set_exception(e)

    threading.Thread(target=work, daemon=True).start()
    return outcome


def _ended(outcome: Future[object]) -> bool:
    return not wait([outcome], timeout=10).not_done  # a hang guard, not a latency claim


def test_system_exit_in_the_callers_iterator_reaches_the_caller() -> None:
    """It must not end the loop's thread instead, which leaves every call waiting."""

    def chunks() -> Iterator[bytes]:
        yield b""
        sys.exit(3)

    with _saver_on_a_loop() as saver:
        importing = _in_thread(lambda: import_thread_stream(saver, chunks()))
        assert _ended(importing), "the call never returned"
        with pytest.raises(SystemExit):
            importing.result()


def test_stop_iteration_from_the_callers_iterable_ends_the_call() -> None:
    """On Python 3.11 no future carries it back from the thread that reads the iterable."""

    class Chunks:
        def __iter__(self) -> Iterator[bytes]:
            return next(iter(()))

    with _saver_on_a_loop() as saver:
        importing = _in_thread(lambda: import_thread_stream(saver, Chunks()))
        assert _ended(importing), "the call never returned"
        with pytest.raises(RuntimeError, match="raised StopIteration"):
            importing.result()


class _State:
    """Stands for the state a save holds: a weak reference can watch it."""


@pytest.mark.usefixtures("no_collector")
@pytest.mark.parametrize("cancelled", [False, True])
def test_a_failed_call_is_freed_at_once(*, cancelled: bool) -> None:
    """In a cycle, the state of every failed save would add up until the garbage collector
    runs, which few allocations of many bytes do not bring about."""
    states: list[weakref.ref[_State]] = []

    async def save() -> None:
        state = _State()
        states.append(weakref.ref(state))
        if cancelled:
            cast("asyncio.Task[None]", asyncio.current_task()).cancel()
            await asyncio.sleep(60)
        raise ValueError

    with _saver_on_a_loop() as saver:
        with pytest.raises((ValueError, CancelledError)):
            saver._run(save())
        saver._run(asyncio.sleep(0))  # after it, the loop is done with the call
        assert [state() for state in states] == [None]


#: One thread hands a task to an executor, as LangGraph does for each node, and a garbage
#: collection inside ``submit()``, which holds a lock of the whole module, frees an
#: abandoned iterator. Meanwhile another thread's call, on the loop, decodes on a worker
#: thread, as a read does. In a process of its own: a deadlock leaves that lock held.
_COLLECT_IN_SUBMIT = """
import asyncio, concurrent.futures.thread as pool_module, gc, threading
from types import SimpleNamespace
from open_postgres_checkpointer import OpenPostgresCheckpointer, aio
from open_postgres_checkpointer.sync import _LoopGate

aio._LIST_PAGE_SIZE = 1
loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()
saver = OpenPostgresCheckpointer(SimpleNamespace(serde=None), loop, _LoopGate())
in_submit = threading.Event()
work_item = pool_module._WorkItem

async def rows():
    while True:
        yield 1

async def read():
    while not in_submit.is_set():
        await asyncio.sleep(0.001)
    await asyncio.to_thread(int)

def collect(*args, **kwargs):
    pool_module._WorkItem = work_item
    in_submit.set()
    gc.collect()  # as any allocation here can
    return work_item(*args, **kwargs)

gc.disable()
nodes = pool_module.ThreadPoolExecutor(1)
iterator = saver._iterate(rows())
next(iterator)
cycle = [iterator]
cycle.append(cycle)  # only a collection can free it now
del iterator, cycle
reading = threading.Thread(target=lambda: saver._run(read()), daemon=True)
reading.start()
pool_module._WorkItem = collect
nodes.submit(int).result()
reading.join()
print("done", flush=True)
"""


def test_an_iterator_collected_while_a_task_is_handed_to_an_executor_does_not_wait() -> (
    None
):
    child = subprocess.Popen(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", _COLLECT_IN_SUBMIT],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = child.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        child.kill()
        out, err = child.communicate()
        pytest.fail(f"both threads wait for good; stdout={out!r} stderr={err!r}")
    assert (child.returncode, out) == (0, "done\n"), err


#: Ctrl-C while a collection runs. Python handles it in the first Python code after that,
#: and drops what the handler raises when that code is a callback of the collector's.
_INTERRUPT_A_COLLECTION = """
import gc, signal, time
from open_postgres_checkpointer import OpenPostgresCheckpointer

assert gc.callbacks
signal.signal(signal.SIGALRM, signal.default_int_handler)
heap = [[i] for i in range(1_000_000)]  # some ten milliseconds to collect
try:
    signal.setitimer(signal.ITIMER_REAL, 0.001)
    gc.collect()
    time.sleep(1)
    print("lost", flush=True)
except KeyboardInterrupt:
    print("delivered", flush=True)
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX timers required")
def test_an_interrupt_during_a_garbage_collection_is_not_lost() -> None:
    child = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", _INTERRUPT_A_COLLECTION],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert (child.returncode, child.stdout, child.stderr) == (0, "delivered\n", "")
