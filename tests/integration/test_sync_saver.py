"""The sync saver (docs/architecture.md §9) passes the async saver's scenarios through its own methods.

Upstream's conformance suite (``test_conformance.py``) and the lifecycle property (``test_lifecycle_property.py``,
parametrized ``sync``) run through :class:`~._sync.AsAsync`. The tests here cover what only
the sync path has: a sync graph, calls from many threads at once, the sync listing, and the
loop's thread ending with the saver.
"""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import os
import re
import signal
import sys
import threading
import time
import warnings
import weakref
from concurrent.futures import Future, ThreadPoolExecutor, wait
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, LiteralString, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import Connection

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    PatchConfig,
    SweepReport,
    ThreadConflictError,
    alist_threads,
    list_threads,
)

from ._lifecycle import (
    META,
    big_graph,
    config,
    counts,
    execute,
    fetch,
    read_back,
    wait_for_lock,
)
from ._sync import AsAsync

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Generator, Iterator
    from types import AsyncGeneratorType

    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration


@pytest.fixture
def sync_saver(db: str) -> Iterator[OpenPostgresCheckpointer]:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        yield saver


def _put(
    saver: OpenPostgresCheckpointer, conf: RunnableConfig, checkpoint_id: str
) -> None:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    saver.put(conf, cp, META, {})


def _sync_turns(saver: OpenPostgresCheckpointer, *, delta: bool) -> None:
    """Six turns of a sync graph on thread ``t``, as ``_lifecycle.run_turns`` runs them.
    Each turn's head reads back as the state the graph returned, not only as the async
    saver reads the same rows."""
    app = big_graph(delta=delta).compile(checkpointer=saver)
    for turn in range(6):
        out = app.invoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}-" + "u" * 300}]},
            config("t"),
        )
        assert app.get_state(config("t")).values == out


async def test_a_sync_graph_on_plain_channels_stores_patches(
    sync_saver: OpenPostgresCheckpointer, db: str
) -> None:
    # on the DeltaChannel graph only `notes` is a stored value, too small to patch
    _sync_turns(sync_saver, delta=False)

    assert (await counts(db, "t"))["opc_blob_patch"] > 0


async def test_a_sync_graph_on_delta_channels_reads_back_as_through_the_async_saver(
    sync_saver: OpenPostgresCheckpointer, db: str
) -> None:
    _sync_turns(sync_saver, delta=True)

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        expected = await read_back(async_saver, "t")

    assert await read_back(AsAsync(sync_saver), "t") == expected


async def test_put_writes_stores_the_task_path_a_later_read_orders_writes_by(
    sync_saver: OpenPostgresCheckpointer, db: str
) -> None:
    _put(sync_saver, config("t"), "01")
    sync_saver.put_writes(config("t", "01"), [("m", "v")], "task", "~pull~1")

    assert await fetch(db, "SELECT task_path FROM checkpoint_writes") == [("~pull~1",)]


async def _ours(uri: str) -> tuple[int, int]:
    """Patches, and stored values this saver compressed (patches included)."""
    ((patches, compressed),) = await fetch(
        uri,
        """SELECT (SELECT count(*) FROM opc_blob_patch),
                  (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')""",
    )
    return patches, compressed


async def test_sync_from_conn_string_forwards_patch_config(db: str) -> None:
    """A patch floor no value reaches: values are compressed, never patched."""
    huge = PatchConfig(min_patch_bytes=1 << 40)
    with OpenPostgresCheckpointer.from_conn_string(db, patch_config=huge) as saver:
        _sync_turns(saver, delta=False)

    patches, compressed = await _ours(db)
    assert (patches, compressed > 0) == (0, True)


async def test_sync_from_conn_string_forwards_full_copies_only(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db, full_copies_only=True) as saver:
        _sync_turns(saver, delta=False)

    assert await _ours(db) == (0, 0)


def test_sync_from_conn_string_forwards_base_cache_bytes(db: str) -> None:
    """The cache's bound also bounds the base a patch may rest on (``aput``'s
    ``min(bound, max_base_len(...))``), so with no room for a base nothing is patched:
    values are still compressed, and no base is held."""
    with OpenPostgresCheckpointer.from_conn_string(db, base_cache_bytes=0) as saver:
        _sync_turns(saver, delta=False)
        held = saver._saver._base_cache.held

    patches, compressed = asyncio.run(_ours(db))
    assert (held, patches, compressed > 0) == (0, 0, True)


def test_puts_from_many_threads_on_one_read_admit_exactly_one(
    sync_saver: OpenPostgresCheckpointer,
) -> None:
    _put(sync_saver, config("t"), "01")
    read = sync_saver.get_tuple(config("t"))
    assert read is not None

    def put(i: int) -> str:
        try:
            _put(sync_saver, read.config, f"a{i}")
        except ThreadConflictError:
            return "refused"
        return "admitted"

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(put, range(8)))

    assert sorted(outcomes) == ["admitted"] + ["refused"] * 7


async def test_list_threads_lists_as_alist_threads_does(
    sync_saver: OpenPostgresCheckpointer, db: str
) -> None:
    for thread, tag in (("a", "keep"), ("b", "drop"), ("c", "keep"), ("d", "keep")):
        cp = empty_checkpoint()
        cp["id"] = f"0{thread}"
        sync_saver.put(config(thread), cp, cast("Any", {**META, "tag": tag}), {})

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        expected = [t async for t in alist_threads(async_saver, limit=2)]
        expected_filtered = [
            t async for t in alist_threads(async_saver, filter={"tag": "keep"}, limit=1)
        ]
        expected_page2 = [
            t
            async for t in alist_threads(
                async_saver, filter={"tag": "keep"}, before=expected_filtered[-1].config
            )
        ]

    assert list(list_threads(sync_saver, limit=2)) == expected
    page1 = list(list_threads(sync_saver, filter={"tag": "keep"}, limit=1))
    assert page1 == expected_filtered
    assert (
        list(list_threads(sync_saver, filter={"tag": "keep"}, before=page1[-1].config))
        == expected_page2
    )


def test_sweep_expired_deletes_an_idle_thread(
    sync_saver: OpenPostgresCheckpointer,
) -> None:
    _put(sync_saver, config("t"), "01")

    other_tenant = sync_saver.sweep_expired(timedelta(0), filter={"tenant": "x"})
    assert other_tenant == SweepReport(swept=0, skipped=0, failed=0, more=False)
    preview = sync_saver.sweep_expired(timedelta(0), dry_run=True)
    assert preview == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert sync_saver.get_tuple(config("t")) is not None

    report = sync_saver.sweep_expired(timedelta(0))

    assert report == SweepReport(swept=1, skipped=0, failed=0, more=False)
    assert sync_saver.get_tuple(config("t")) is None


#: Calls the async saver refuses, by id: the sync method's name (the async one's is ``a``
#: and the name), its arguments and keyword arguments, and the error and message both raise.
#: Thread ``t`` holds two checkpoints, so a mis-forwarded prune or copy changes its rows.
_REFUSED_CALLS: dict[
    str, tuple[str, tuple[Any, ...], dict[str, Any], type[Exception], str]
] = {
    "prune-a-str": (
        "prune",
        ("t",),
        {},
        TypeError,
        "thread_ids must be a sequence of thread IDs, not a str",
    ),
    "prune-unknown-strategy": (
        "prune",
        (["t"],),
        {"strategy": "keep_last"},
        ValueError,
        "Unknown prune strategy: 'keep_last'",
    ),
    "prune-keep-last-below-one": (
        "prune",
        (["t"],),
        {"keep_last": 0},
        ValueError,
        "keep_last must be at least 1; got 0",
    ),
    "prune-keep-last-with-delete": (
        "prune",
        (["t"],),
        {"strategy": "delete", "keep_last": 2},
        ValueError,
        "keep_last applies only to strategy='keep_latest', not 'delete'",
    ),
    "delete-for-runs-a-str": (
        "delete_for_runs",
        ("r",),
        {},
        TypeError,
        "run_ids must be a sequence of run IDs, not a str",
    ),
    "sweep-max-threads-below-one": (
        "sweep_expired",
        (timedelta(0),),
        {"max_threads": 0},
        ValueError,
        "max_threads must be at least 1; got 0",
    ),
    "sweep-negative-idle-for": (
        "sweep_expired",
        (timedelta(seconds=-1),),
        {},
        ValueError,
        f"idle_for must be non-negative; got {timedelta(seconds=-1)!r}",
    ),
    "copy-onto-itself": (
        "copy_thread",
        ("t", "t"),
        {},
        ValueError,
        "thread 't' already exists; copy_thread wrote nothing",
    ),
    "copy-a-missing-source-onto-an-occupied-target": (
        "copy_thread",
        ("no-such-thread", "t"),
        {},
        ValueError,
        "thread 't' already exists; copy_thread wrote nothing",
    ),
}


@pytest.mark.parametrize(
    ("method", "args", "kwargs", "error", "message"),
    _REFUSED_CALLS.values(),
    ids=_REFUSED_CALLS.keys(),
)
async def test_a_refused_call_raises_what_the_async_saver_raises_and_changes_nothing(
    db: str,
    method: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    error: type[Exception],
    message: str,
) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        _put(saver, config("t"), "01")
        _put(saver, config("t", "01"), "02")
        before = await counts(db, "t")

        with pytest.raises(error, match=f"^{re.escape(message)}$"):
            getattr(saver, method)(*args, **kwargs)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as async_saver:
        with pytest.raises(error, match=f"^{re.escape(message)}$"):
            await getattr(async_saver, f"a{method}")(*args, **kwargs)

    assert await counts(db, "t") == before


async def test_a_sync_copy_refuses_a_patched_source_while_rehydrate_has_patching_off(
    db: str,
) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        _sync_turns(saver, delta=False)
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    message = (
        "thread 't' still holds rows in this saver's format (patches, compressed values "
        "or compressed pending writes), but rehydrate has turned patching off; "
        "copy_thread wrote nothing. Run rehydrate to the end first."
    )

    with (
        OpenPostgresCheckpointer.from_conn_string(db) as saver,
        pytest.raises(CheckpointerError, match=f"^{re.escape(message)}$"),
    ):
        saver.copy_thread("t", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


async def test_a_sync_copy_of_a_missing_source_leaves_the_destination_empty(
    sync_saver: OpenPostgresCheckpointer, db: str
) -> None:
    """As the async saver: an absent source is no error, it copies nothing."""
    sync_saver.copy_thread("no-such-thread", "dst")

    assert set((await counts(db, "dst")).values()) == {0}


def test_leaving_from_conn_string_ends_the_loop_thread(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        saver.get_tuple(config("t"))

    assert "opc-sync-loop" not in {t.name for t in threading.enumerate()}


@dataclasses.dataclass
class _Payload:
    text: str


def test_with_allowlist_reaches_the_async_saver(fresh_db: str) -> None:
    """LangGraph's compile() calls with_allowlist; under strict msgpack the sync saver must
    decode an allowlisted type with the clone's serde, as upstream's PostgresSaver does."""
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    allow = {(_Payload.__module__, _Payload.__qualname__)}
    with OpenPostgresCheckpointer.from_conn_string(fresh_db, serde=strict) as base:
        base.setup()
        saver = base.with_allowlist(allow)
        cp = empty_checkpoint()
        cp["channel_values"] = {"v": _Payload("hello")}
        cp["channel_versions"] = {"v": "00000000000000000000000000000001.0"}
        saver.put(config("t"), cp, {}, dict(cp["channel_versions"]))
        got = saver.get_tuple(config("t"))

    assert got is not None
    assert got.checkpoint["channel_values"]["v"] == _Payload("hello")


class _Reversed:
    """Not a cipher, but its bytes do not hold the text either."""

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        return "reversed", plaintext[::-1]

    def decrypt(self, ciphername: str, ciphertext: bytes) -> bytes:
        assert ciphername == "reversed"
        return ciphertext[::-1]


@pytest.mark.parametrize("cloned", [False, True])
def test_a_serializer_assigned_to_an_open_saver_stores_and_reads_every_value(
    fresh_db: str, cloned: bool
) -> None:
    """Upstream's ``from_conn_string`` takes no ``serde``, so code that moves from there
    assigns one to encrypt. Ignored, it leaves the values in the clear."""
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    with OpenPostgresCheckpointer.from_conn_string(fresh_db, serde=strict) as saver:
        saver.setup()
        if cloned:
            saver = saver.with_allowlist({(_Payload.__module__, _Payload.__qualname__)})
        saver.serde = EncryptedSerializer(_Reversed())
        cp = empty_checkpoint()
        cp["channel_values"] = {"v": ["the secret"]}
        cp["channel_versions"] = {"v": "00000000000000000000000000000001.0"}
        put = saver.put(config("t"), cp, {}, dict(cp["channel_versions"]))
        saver.put_writes(put, [("v", ["the secret"])], "task")
        got = saver.get_tuple(put)

    assert got is not None
    assert got.checkpoint["channel_values"] == {"v": ["the secret"]}
    assert got.pending_writes == [("task", "v", ["the secret"])]
    with Connection.connect(fresh_db) as conn:
        stored = conn.execute(
            """SELECT type, position('secret'::bytea IN blob) FROM checkpoint_blobs
               UNION ALL
               SELECT type, position('secret'::bytea IN blob) FROM checkpoint_writes"""
        ).fetchall()
    assert stored == [("msgpack+reversed", 0)] * 2


def test_closing_the_sync_saver_closes_its_allowlist_clone(db: str) -> None:
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    with OpenPostgresCheckpointer.from_conn_string(db, serde=strict) as base:
        saver = base.with_allowlist({(_Payload.__module__, _Payload.__qualname__)})

    with pytest.raises(CheckpointerError, match="closed"):
        saver.get_tuple(config("t"))


def test_sync_with_allowlist_returns_self_when_serde_unchanged(
    sync_saver: OpenPostgresCheckpointer,
) -> None:
    # Default JsonPlusSerializer already allows everything, so with_allowlist is a no-op.
    assert (
        sync_saver.with_allowlist({(_Payload.__module__, _Payload.__qualname__)})
        is sync_saver
    )


def test_a_saver_used_after_its_block_says_it_is_closed(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        pass

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(CheckpointerError, match="closed"):
            saver.get_tuple(config("t"))
        with pytest.raises(CheckpointerError, match="closed"):
            next(saver.list(None))
        with pytest.raises(CheckpointerError, match="closed"):
            next(list_threads(saver))
        gc.collect()

    assert [str(w.message) for w in caught] == []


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


def _ended(*outcomes: Future[object]) -> None:
    """Every one of ``outcomes`` is in, or the test fails."""
    _, waiting = wait(outcomes, timeout=20)  # a hang guard, not a latency claim
    assert not waiting


def _until(condition: Callable[[], object]) -> None:
    while not condition():
        time.sleep(0.01)


@contextmanager
def _locked(db: str, query: LiteralString) -> Generator[Connection]:
    """A transaction holding the locks ``query`` takes. The server ends it after 15 seconds:
    a saver that waits for them for good must fail the test, not hang it."""
    guard = "-c idle_in_transaction_session_timeout=15000"
    blocker = Connection.connect(db, options=guard)
    try:
        blocker.execute(query)
        yield blocker
    finally:
        blocker.close()


_LOCK_HEAD: LiteralString = (
    "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
)


def test_leaving_the_block_lets_calls_in_other_threads_finish(db: str) -> None:
    """Including a call's later steps, and a call that has no connection yet."""
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        _put(saver, config("t"), "01")

    with (
        _locked(db, "LOCK TABLE checkpoints IN ACCESS EXCLUSIVE MODE") as blocker,
        OpenPostgresCheckpointer.from_conn_string(db, max_size=1) as saver,
    ):
        reading = _in_thread(lambda: saver.get_tuple(config("t")))
        asyncio.run(wait_for_lock(db, table="checkpoints"))
        queued = _in_thread(lambda: _put(saver, config("u"), "01"))
        _until(lambda: saver._saver.pool.get_stats().get("requests_waiting"))
        gate = saver._gate
        _in_thread(lambda: (_until(lambda: gate.closing), blocker.rollback()))

    _ended(reading, queued)
    assert reading.result() is not None
    assert queued.result() is None
    assert asyncio.run(counts(db, "u"))["checkpoints"] == 1


@pytest.mark.parametrize(
    "interrupted",
    [
        False,
        pytest.param(
            True,
            marks=pytest.mark.skipif(
                not hasattr(signal, "pthread_kill"),
                reason="POSIX pthread_kill required",
            ),
        ),
    ],
)
def test_leaving_the_block_cancels_a_call_that_does_not_finish(
    db: str, monkeypatch: pytest.MonkeyPatch, *, interrupted: bool
) -> None:
    """The caller gets CheckpointerError, never a bare CancelledError, and the delete it
    was waiting on is cancelled in the server rather than left to run later. Ctrl-C while
    the block is waiting for the call cancels it at once."""
    grace = 60.0 if interrupted else 0.2
    monkeypatch.setattr("open_postgres_checkpointer.sync._CLOSE_WAIT_S", grace)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        _put(saver, config("t"), "01")
    before = asyncio.run(counts(db, "t"))
    main = threading.get_ident()

    with (
        _locked(db, _LOCK_HEAD),
        pytest.raises(KeyboardInterrupt) if interrupted else nullcontext(),
        OpenPostgresCheckpointer.from_conn_string(db) as saver,
    ):
        deleting = _in_thread(lambda: saver.delete_thread("t"))
        asyncio.run(wait_for_lock(db, marker="opc_thread_head"))
        gate = saver._gate

        def interrupt() -> None:
            _until(lambda: gate.closing and _waits_on_a_future(main))
            signal.pthread_kill(main, signal.SIGINT)

        if interrupted:
            _in_thread(interrupt)

    _ended(deleting)
    with pytest.raises(CheckpointerError, match="cancelled"):
        deleting.result()
    assert asyncio.run(counts(db, "t")) == before


def test_an_iterator_refused_while_the_block_is_left_is_closed_on_the_loop(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The refused thread must not start closing its generator: a cleanup that suspends
    there never finishes, and an export's can keep the exit waiting for its connection."""
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        _put(saver, config("t"), "01")
    closed = threading.Event()

    async def rows() -> AsyncGenerator[int]:
        try:
            while True:
                yield 1
        finally:
            await asyncio.sleep(0)  # suspends, as giving a connection back does
            closed.set()

    with _locked(db, _LOCK_HEAD) as blocker:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            pages = saver._iterate(rows())
            next(pages)
            # keeps the block from being left before the next page is asked for
            deleting = _in_thread(lambda: saver.delete_thread("t"))
            asyncio.run(wait_for_lock(db, marker="opc_thread_head"))
            gate = saver._gate

            def next_page() -> None:
                _until(lambda: gate.closing)
                try:
                    next(pages)
                finally:
                    blocker.rollback()

            paging = _in_thread(next_page)

        # before the blocker is closed: its thread can still be in rollback()
        _ended(deleting, paging)
    assert deleting.result() is None
    with pytest.raises(CheckpointerError, match="is closed"):
        paging.result()
    assert closed.is_set()


def test_sync_from_conn_string_configures_pool_size(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(
        db, min_size=1, max_size=8, conn_kwargs={"application_name": "opc-sync-test"}
    ) as saver:
        assert saver._saver.pool.min_size == 1
        assert saver._saver.pool.max_size == 8
        _put(saver, config("t"), "01")
        assert saver.get_tuple(config("t")) is not None
        named = (
            "SELECT 1 FROM pg_stat_activity WHERE application_name = 'opc-sync-test'"
        )
        assert asyncio.run(fetch(db, named))


def test_early_break_from_sync_iterators_leaves_no_warnings(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # one item per page, so the first next() leaves both listings unfinished
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    listings: list[AsyncGeneratorType[Any, Any]] = []

    def recorded(real: Callable[..., object]) -> Callable[..., object]:
        def spy(*args: Any, **kwargs: Any) -> object:
            listing = cast("AsyncGeneratorType[Any, Any]", real(*args, **kwargs))
            listings.append(listing)
            return listing

        return spy

    monkeypatch.setattr(
        "open_postgres_checkpointer.listing.alist_threads", recorded(alist_threads)
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            for i in range(5):
                _put(saver, config(f"t{i}"), f"0{i}")
            monkeypatch.setattr(saver._saver, "alist", recorded(saver._saver.alist))
            # Break out of both iterators after the first item inside the block.
            assert next(saver.list(None)) is not None
            assert next(list_threads(saver)) is not None
            # Also leave an un-exhausted iterator referenced across block exit.
            held_list = saver.list(None)
            assert next(held_list) is not None
            held_threads = list_threads(saver)
            assert next(held_threads) is not None
        # closed by the time the block is left: the list keeps them alive
        assert [listing.ag_frame for listing in listings] == [None] * 4
        del held_list, held_threads
        gc.collect()

    assert [str(w.message) for w in caught] == []


def test_sync_list_batches_cross_thread_hops_by_page(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        for i in range(25):
            _put(saver, config("t"), f"{i:04}")
        monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 10)
        hops = 0
        real_run = saver._run

        def count_run(coro: object) -> object:
            nonlocal hops
            hops += 1
            return real_run(coro)  # pyright: ignore[reportArgumentType, reportUnknownVariableType]

        monkeypatch.setattr(saver, "_run", count_run)
        got = list(saver.list(config("t")))

    assert len(got) == 25
    # 25 items at page size 10 = 3 page hops (10, 10, 5), not 26 per-item hops.
    assert hops == 3


def test_early_break_from_a_multi_page_sync_list_returns_cleanly(
    sync_saver: OpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With one item per page, the first next() leaves the async listing unfinished.
    Dropping the iterator on the caller's thread closes the listing there and then,
    rather than leaving it suspended for the loop's finalizer to close later."""
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    for i in range(5):
        _put(sync_saver, config("t"), f"{i:04}")
    listings: list[AsyncGeneratorType[Any, Any]] = []
    real_alist = sync_saver._saver.alist

    def spy(*args: Any, **kwargs: Any) -> AsyncGeneratorType[Any, Any]:
        listing = cast("AsyncGeneratorType[Any, Any]", real_alist(*args, **kwargs))
        listings.append(listing)
        return listing

    monkeypatch.setattr(sync_saver._saver, "alist", spy)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        it = sync_saver.list(config("t"))
        assert next(it) is not None
        del it
        gc.collect()

    (listing,) = listings
    assert listing.ag_frame is None  # closed: the spy's reference keeps it alive
    assert [str(w.message) for w in caught] == []
    assert sync_saver.get_tuple(config("t")) is not None


def test_cyclic_gc_of_abandoned_sync_iterator_on_loop_thread_never_deadlocks(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If cyclic GC finalizes an abandoned list() iterator on opc-sync-loop, the finalizer
    must not block waiting on the loop itself."""
    # one item per page, so the first next() leaves the async generator unfinished
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", 1)
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        for i in range(5):
            _put(saver, config("t"), f"{i:04}")
        it = saver.list(config("t"))
        assert next(it) is not None
        alive = weakref.ref(it)
        # Put the generator in a reference cycle so only a collection frees it, and keep
        # automatic GC off so that collection is the loop thread's, not this thread's.
        cycle: list[Any] = [it]
        cycle.append(cycle)
        gc.disable()
        try:
            del it, cycle
            assert alive() is not None

            async def collect_on_loop() -> None:
                gc.collect()

            future = asyncio.run_coroutine_threadsafe(collect_on_loop(), saver._loop)
            future.result(timeout=5)
        finally:
            gc.enable()
        assert alive() is None
        # Subsequent saver calls still succeed cleanly.
        assert saver.get_tuple(config("t")) is not None


def _waits_on_a_future(thread_id: int) -> bool:
    """Whether thread ``thread_id`` is inside ``concurrent.futures.Future.result``."""
    frame = sys._current_frames().get(thread_id)
    while frame is not None:
        code = frame.f_code
        if code.co_name == "result" and Path(code.co_filename).parts[-3:] == (
            "concurrent",
            "futures",
            "_base.py",
        ):
            return True
        frame = frame.f_back
    return False


@pytest.mark.skipif(
    not hasattr(signal, "pthread_kill"), reason="POSIX pthread_kill required"
)
def test_an_interrupted_call_cancels_its_work_on_the_loop(
    sync_saver: OpenPostgresCheckpointer,
) -> None:
    interrupted = threading.Event()
    cancelled = threading.Event()
    main = threading.main_thread().ident or 0

    def interrupt_once(*_: object) -> None:
        if not interrupted.is_set():
            interrupted.set()
            raise KeyboardInterrupt

    async def blocked() -> None:
        # Stands in for a statement in flight when the caller's thread is interrupted.
        # SIGINT is sent once that thread waits on the call's result, so the interrupt
        # lands in the wait that must cancel the work, not before the future exists. And it
        # is sent until it is noticed: Python does not see a signal that comes in the moment
        # before the thread blocks until the wait is over.
        try:
            async with asyncio.timeout(30):  # a hang guard, not a latency claim
                while not _waits_on_a_future(main):
                    await asyncio.sleep(0.01)
                while not interrupted.is_set():
                    signal.pthread_kill(main, signal.SIGINT)
                    await asyncio.sleep(0.01)
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    previous = signal.signal(signal.SIGINT, interrupt_once)
    try:
        with pytest.raises(KeyboardInterrupt):
            sync_saver._run(blocked())
        assert cancelled.wait(timeout=10)
    finally:
        signal.signal(signal.SIGINT, previous)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_a_forked_child_gets_an_error_instead_of_hanging(fresh_db: str) -> None:
    """The loop's thread does not survive fork (gunicorn --preload, celery prefork). The
    child's calls, through the saver and through a clone compile() makes in the child,
    must fail loudly; the alarm turns a regression into a failure instead of a hang."""
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    allow = {(_Payload.__module__, _Payload.__qualname__)}
    with OpenPostgresCheckpointer.from_conn_string(fresh_db, serde=strict) as saver:
        saver.setup()
        saver.get_tuple(config("t"))
        with warnings.catch_warnings():
            # Python 3.12+ warns that forking a process with threads may deadlock the child
            warnings.simplefilter("ignore", DeprecationWarning)
            pid = os.fork()
        if pid == 0:  # the child: never return into pytest
            code = 3
            try:
                signal.alarm(
                    10
                )  # its default action kills the child: a hang shows as SIGALRM
                clone = saver.with_allowlist(allow)
                assert clone is not saver
                for target in (saver, clone):
                    with pytest.raises(CheckpointerError, match="fork"):
                        target.get_tuple(config("t"))
                code = 0
            finally:
                os._exit(code)
        _, status = os.waitpid(pid, 0)

    assert os.waitstatus_to_exitcode(status) == 0


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork required")
def test_a_forked_child_leaving_the_block_does_not_hang(fresh_db: str) -> None:
    """A child that leaves the from_conn_string block it inherited must not wait on a loop
    thread that did not survive fork; the parent's saver keeps working."""
    cm = OpenPostgresCheckpointer.from_conn_string(fresh_db)
    saver = cm.__enter__()
    saver.setup()
    with warnings.catch_warnings():
        # Python 3.12+ warns that forking a process with threads may deadlock the child
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = os.fork()
    if pid == 0:  # the child: never return into pytest
        code = 3
        try:
            signal.alarm(
                10
            )  # its default action kills the child: a hang shows as SIGALRM
            cm.__exit__(None, None, None)
            code = 0
        finally:
            os._exit(code)
    _, status = os.waitpid(pid, 0)
    try:
        assert os.waitstatus_to_exitcode(status) == 0
        assert saver.get_tuple(config("t")) is None
    finally:
        cm.__exit__(None, None, None)
