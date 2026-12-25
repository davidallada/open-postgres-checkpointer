"""What the sync saver must survive that only a real process and server show: an exit with
its block still open, an interrupt while it opens, and iterators that fail part way."""

from __future__ import annotations

import asyncio
import gc
import logging
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from psycopg_pool import PoolTimeout

from open_postgres_checkpointer import OpenPostgresCheckpointer
from open_postgres_checkpointer.ext import get_channel_history

from ._lifecycle import META, config

if TYPE_CHECKING:
    from collections.abc import Generator

pytestmark = pytest.mark.integration


_LEFT_OPEN = {
    # docs/adoption.md's recipe for Flask, Django and Celery, without the shutdown hook
    # having run: a worker that exits through sys.exit(), a management command, a REPL
    "exit-stack": """
from contextlib import ExitStack
_stack = ExitStack()
saver = _stack.enter_context(OpenPostgresCheckpointer.from_conn_string(URI))
""",
    "entered-by-hand": """
block = OpenPostgresCheckpointer.from_conn_string(URI)
saver = block.__enter__()
""",
    "with-an-iterator-half-read": """
block = OpenPostgresCheckpointer.from_conn_string(URI)
saver = block.__enter__()
async def rows():
    while True:
        yield 1
iterator = saver._iterate(rows())  # as list() does, without rows to write first
next(iterator)
""",
}


@pytest.mark.parametrize("held", _LEFT_OPEN.values(), ids=_LEFT_OPEN.keys())
def test_a_process_exits_with_the_block_still_open(db: str, held: str) -> None:
    script = (
        "import os\n"
        "from open_postgres_checkpointer import OpenPostgresCheckpointer\n"
        "URI = os.environ['OPC_TEST_URI']\n"
        f"{held}"
        "assert saver.get_tuple({'configurable': {'thread_id': 't'}}) is None\n"
        "print('done', flush=True)\n"
    )
    child = subprocess.Popen(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", script],
        env={**os.environ, "OPC_TEST_URI": db},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = child.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        child.kill()
        out, err = child.communicate()
        pytest.fail(f"the process never exited; stdout={out!r} stderr={err!r}")
    assert (child.returncode, out) == (0, "done\n"), err


def test_the_block_can_be_left_from_an_atexit_hook(db: str) -> None:
    """The hook of a framework that has none of its own (Flask, a script)."""
    script = """
import atexit, os
from contextlib import ExitStack
from open_postgres_checkpointer import OpenPostgresCheckpointer
stack = ExitStack()
atexit.register(stack.close)
saver = stack.enter_context(OpenPostgresCheckpointer.from_conn_string(os.environ["OPC_TEST_URI"]))
assert saver.get_tuple({"configurable": {"thread_id": "t"}}) is None
"""
    child = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", script],
        env={**os.environ, "OPC_TEST_URI": db},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert (child.returncode, child.stderr) == (0, "")


_USE_AFTER_THE_MAIN_THREAD = """
import atexit, os, sys, threading
from langgraph.graph import START, StateGraph
from open_postgres_checkpointer import CheckpointerError, OpenPostgresCheckpointer

block = OpenPostgresCheckpointer.from_conn_string(os.environ["OPC_TEST_URI"])
saver = block.__enter__()
graph = StateGraph(dict)
graph.add_node("n", lambda state: {"items": ["n"]})
graph.add_edge(START, "n")
app = graph.compile(checkpointer=saver)
config = {"configurable": {"thread_id": "t"}}
app.invoke({"items": ["in"]}, config)

def work():
    app.update_state(config, {"items": ["late"]})
    print(app.get_state(config).values, len(list(app.get_state_history(config))), flush=True)
    block.__exit__(None, None, None)
    try:
        saver.get_tuple(config)
    except CheckpointerError as e:
        print(e, flush=True)

if sys.argv[1] == "atexit":
    atexit.register(work)
else:
    main = threading.main_thread()
    threading.Thread(target=lambda: (main.join(), work())).start()
"""


@pytest.mark.parametrize("where", ["atexit", "thread"])
def test_the_saver_works_after_the_main_thread_has_ended(db: str, where: str) -> None:
    """Python has ended the codec thread by then, before ``atexit`` hooks run."""
    child = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", _USE_AFTER_THE_MAIN_THREAD, where],
        env={**os.environ, "OPC_TEST_URI": db},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert child.stdout.splitlines() == [
        "{'items': ['late']} 4",
        "this OpenPostgresCheckpointer is closed: use it inside its from_conn_string block",
    ], child.stderr
    assert child.returncode == 0


#: An application object in a reference cycle that never left its block. The collector finds
#: it while the saver's loop runs Python code, here on purpose, with another thread still in
#: a call and an iterator half read. In a process of its own: a collection that never ends
#: leaves Python's garbage collector off for good.
_COLLECT_AN_OPEN_BLOCK = """
import asyncio, gc, os, threading
from open_postgres_checkpointer import OpenPostgresCheckpointer

class App:
    def __init__(self):
        self.itself = self
        self.block = OpenPostgresCheckpointer.from_conn_string(os.environ["OPC_TEST_URI"])
        self.saver = self.block.__enter__()

collected = threading.Event()

async def collect():
    gc.collect()
    collected.set()

async def call():
    asyncio.ensure_future(collect())
    while not collected.is_set():
        await asyncio.sleep(0.001)
    await asyncio.sleep(0.1)
    return "answered"

async def rows():
    try:
        while True:
            yield 1
    finally:
        print("closed", flush=True)

gc.disable()
saver = App().saver
(thread,) = (t for t in threading.enumerate() if t.name == "opc-sync-loop")
iterator = saver._iterate(rows())
next(iterator)
answer = saver._run(call())
thread.join()
assert saver._loop.is_closed()
gc.collect()  # logs what was left half closed
print(answer, flush=True)
"""


def test_an_open_block_collected_on_the_loops_thread_is_closed_there(db: str) -> None:
    child = subprocess.Popen(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-W", "always", "-c", _COLLECT_AN_OPEN_BLOCK],
        env={**os.environ, "OPC_TEST_URI": db},
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        out, err = child.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        child.kill()
        out, err = child.communicate()
        pytest.fail(f"the block was never closed; stdout={out!r} stderr={err!r}")
    assert (child.returncode, out, err) == (0, "closed\nanswered\n", "")


#: The same, collected on a thread that holds a lock the loop needs. Any allocation there can
#: start a collection. ``COLLECT`` picks the place: handing a task to an executor, as
#: LangGraph does for each node, or making a call on the saver.
_COLLECT_WITH_A_LOCK_HELD = """
import asyncio, concurrent.futures.thread as pool_module, gc, os, threading
from concurrent.futures import Future
from open_postgres_checkpointer import OpenPostgresCheckpointer

class App:
    def __init__(self):
        self.itself = self
        self.block = OpenPostgresCheckpointer.from_conn_string(os.environ["OPC_TEST_URI"])
        self.saver = self.block.__enter__()

async def call():
    await asyncio.sleep(0.1)
    return "answered"

def collect_first(owner, name, collect):
    original = getattr(owner, name)
    def patched(*args, **kwargs):
        setattr(owner, name, original)
        collect(*args)
        return original(*args, **kwargs)
    setattr(owner, name, patched)

def collect_under_the_condition(future, *_):
    with future._condition:
        gc.collect()

gc.disable()
saver = App().saver
(thread,) = (t for t in threading.enumerate() if t.name == "opc-sync-loop")
if os.environ["COLLECT"] == "submit":
    collect_first(pool_module, "_WorkItem", lambda *_: gc.collect())
    pool_module.ThreadPoolExecutor(1).submit(int).result()
    answer = "answered"
elif os.environ["COLLECT"] == "call-submitted":
    collect_first(asyncio, "run_coroutine_threadsafe", lambda *_: gc.collect())
    answer = saver._run(call())
else:
    collect_first(Future, "result", collect_under_the_condition)
    answer = saver._run(call())
thread.join()
assert saver._loop.is_closed()
gc.collect()  # logs what was left half closed
print(answer, flush=True)
"""


@pytest.mark.parametrize("collect", ["submit", "call-submitted", "call-waiting"])
def test_an_open_block_collected_with_a_lock_held_does_not_wait_for_the_loop(
    db: str, collect: str
) -> None:
    child = subprocess.Popen(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-W", "always", "-c", _COLLECT_WITH_A_LOCK_HELD],
        env={**os.environ, "OPC_TEST_URI": db, "COLLECT": collect},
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
    assert (child.returncode, out, err) == (0, "answered\n", "")


#: A signal handler leaves the block while another thread is in a call. ``INTERRUPTED`` is
#: what the handler interrupts: a call of its own thread's, or the end of a garbage
#: collection, where Python runs a handler whose signal came during the collection.
_LEAVE_IN_A_SIGNAL_HANDLER = """
import asyncio, gc, os, signal, sys, threading, time
from contextlib import ExitStack
from open_postgres_checkpointer import OpenPostgresCheckpointer

stack = ExitStack()
saver = stack.enter_context(OpenPostgresCheckpointer.from_conn_string(os.environ["OPC_TEST_URI"]))
(thread,) = (t for t in threading.enumerate() if t.name == "opc-sync-loop")
answers = []

async def call(seconds):
    await asyncio.sleep(seconds)
    return "answered"

def leave(*_):
    stack.close()
    ended = not thread.is_alive()
    caller.join(5)  # it has its answer, and only has to note it
    print(answers, ended, flush=True)
    sys.exit(0)

signals = [signal.SIGTERM]

def signal_at_the_end(phase, _info):
    if phase == "stop" and signals:
        signal.raise_signal(signals.pop())

signal.signal(signal.SIGTERM, leave)
caller = threading.Thread(target=lambda: answers.append(saver._run(call(1.5))), daemon=True)
caller.start()
while not saver._gate.calls:
    time.sleep(0.01)
if os.environ["INTERRUPTED"] == "call":
    threading.Timer(0.3, os.kill, (os.getpid(), signal.SIGTERM)).start()
    saver._run(call(1))
else:
    gc.callbacks.insert(0, signal_at_the_end)
    gc.collect()
"""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals required")
@pytest.mark.parametrize("interrupted", ["call", "collection"])
def test_leaving_the_block_in_a_signal_handler_waits_for_running_calls(
    db: str, interrupted: str
) -> None:
    child = subprocess.run(  # noqa: S603 -- fixed sys.executable + literal script
        [sys.executable, "-c", _LEAVE_IN_A_SIGNAL_HANDLER],
        env={**os.environ, "OPC_TEST_URI": db, "INTERRUPTED": interrupted},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert (child.returncode, child.stdout) == (0, "['answered'] True\n"), child.stderr


def test_closing_a_generator_that_holds_the_block_waits_for_running_calls(
    db: str,
) -> None:
    """As a web framework's dependency or a fixture does. Its ``GeneratorExit`` alone does
    not mean that garbage collection closes the block."""

    def dependency() -> Generator[OpenPostgresCheckpointer]:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            yield saver

    async def call() -> None:
        await asyncio.sleep(0.5)

    held = dependency()
    saver = next(held)
    caller = threading.Thread(target=lambda: saver._run(call()), daemon=True)
    caller.start()
    while not saver._gate.calls:
        time.sleep(0.01)
    held.close()
    assert saver._loop.is_closed()


def test_a_sync_history_hands_out_the_entries_before_a_value_it_cannot_read(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As ``aget_channel_history`` does, whose first two entries here are ``[4]`` and the
    error."""
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        conf = config("t")
        for step in range(1, 5):
            cp = empty_checkpoint()
            cp["id"] = f"0{step}"
            cp["channel_values"] = {"v": [step]}  # a list: a number is stored inline
            cp["channel_versions"] = {"v": f"{step:032}.0"}
            conf = saver.put(conf, cp, META, dict(cp["channel_versions"]))
        loads_typed = saver.serde.loads_typed

        def loads(data: tuple[str, bytes]) -> Any:
            if (value := loads_typed(data)) == [3]:
                msg = "this value cannot be read"
                raise ValueError(msg)
            return value

        monkeypatch.setattr(saver.serde, "loads_typed", loads)
        history = get_channel_history(saver, config("t"), "v")
        assert next(history).value == [4]
        with pytest.raises(ValueError, match="cannot be read"):
            next(history)


async def _exits(_: object) -> None:
    sys.exit(3)


async def _fails(_: object) -> None:
    msg = "not configured"
    raise RuntimeError(msg)


@pytest.mark.parametrize(
    ("callbacks", "outcome"),
    [
        ({"configure": _exits, "timeout": 0.5}, "PoolTimeout"),
        ({"reset": _exits}, "answered"),
        (
            {
                "configure": _fails,
                "reconnect_failed": sys.exit,
                "reconnect_timeout": 0,
                "timeout": 0.5,
            },
            "PoolTimeout",
        ),
    ],
    ids=["configure", "reset", "reconnect_failed"],
)
def test_an_exit_in_a_callback_of_the_pools_own_tasks_strands_no_call(
    db: str, callbacks: dict[str, Any], outcome: str
) -> None:
    """The pool treats it as any other error of the callback. It must not end the loop's
    thread, or one of the pool's three workers each time."""
    outcomes: list[str] = []

    def use() -> None:
        with OpenPostgresCheckpointer.from_conn_string(
            db, min_size=1, max_size=1, pool_kwargs=callbacks
        ) as saver:
            for _ in range(5):
                try:
                    saver.get_tuple(config("t"))
                    outcomes.append("answered")
                except PoolTimeout:
                    outcomes.append("PoolTimeout")
        outcomes.append("left")

    # a daemon thread, joined with a limit: a hang must fail the test, not the run
    user = threading.Thread(target=use, daemon=True)
    user.start()
    user.join(timeout=20)
    assert outcomes == [outcome] * 5 + ["left"]


@pytest.mark.skipif(
    not hasattr(signal, "pthread_kill"), reason="POSIX pthread_kill required"
)
def test_an_interrupt_while_the_block_opens_ends_its_work_on_the_loop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Ctrl-C, or a time limit's signal, while the server does not answer. The loop must not
    be stopped with the opening half way: its connection or pool then stays until garbage
    collection finds it, which logs "Task was destroyed but it is pending!"."""
    main = threading.get_ident()
    gc.collect()  # what earlier tests left must not be found below
    with socket.create_server(("127.0.0.1", 0)) as server:
        accepted: list[socket.socket] = []

        def interrupt_once_connected() -> None:
            accepted.append(server.accept()[0])
            time.sleep(0.5)  # the caller waits for the server's answer now
            signal.pthread_kill(main, signal.SIGINT)

        threading.Thread(target=interrupt_once_connected, daemon=True).start()
        port: int = server.getsockname()[1]
        with (
            pytest.raises(KeyboardInterrupt),
            OpenPostgresCheckpointer.from_conn_string(
                f"host=127.0.0.1 port={port} sslmode=disable gssencmode=disable"
            ),
        ):
            pass
        with accepted[0], caplog.at_level(logging.ERROR, logger="asyncio"):
            gc.collect()

    assert [r.getMessage().splitlines()[0] for r in caplog.records] == []
