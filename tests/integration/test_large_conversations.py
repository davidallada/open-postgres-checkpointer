# pyright: reportPrivateUsage=false
"""A large conversation does not hold up the others of its saver (ADR-0101)."""

from __future__ import annotations

import asyncio
import random
import threading
from typing import TYPE_CHECKING, Annotated, Any, TypedDict, cast

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from langgraph.checkpoint.serde.types import TASKS
from langgraph.graph import END, START, StateGraph

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, _sql, aio
from open_postgres_checkpointer.ext import aget_channel_values

from ._lifecycle import (
    META,
    collect,
    config,
    execute,
    flatten_writes,
    new_checkpoint,
    put_checkpoint,
    put_values,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping
    from typing import LiteralString

    from langchain_core.runnables import RunnableConfig
    from psycopg.rows import DictRow

pytestmark = pytest.mark.integration

_TIMEOUT = 20  # of a call that would never return
_LARGE = "large " * (aio._LARGE_BYTES // 6 + 1)


class _HeldSerde(JsonPlusSerializer):
    """While ``held``, a large value waits in the serializer, and in no other place."""

    def __init__(self) -> None:
        super().__init__()
        self.held = False
        self.reached, self.go_on = threading.Event(), threading.Event()

    def _wait(self, data: bytes) -> None:
        if self.held and len(data) >= aio._LARGE_BYTES:
            self.reached.set()
            assert self.go_on.wait(_TIMEOUT)

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        typ, data = super().dumps_typed(obj)
        self._wait(data)
        return typ, data

    def loads_typed(self, data: tuple[str, bytes]) -> Any:
        self._wait(data[1])
        return super().loads_typed(data)


class _Beside:
    """A saver with one stored checkpoint of thread "large" and one of thread "small"."""

    def __init__(
        self,
        saver: AsyncOpenPostgresCheckpointer,
        serde: _HeldSerde,
        large: RunnableConfig,
    ) -> None:
        self.saver, self.serde, self.large = saver, serde, large


@pytest.fixture(
    params=[{}, {"full_copies_only": True}, {"base_cache_bytes": 0}],
    ids=["patches", "full-copies", "no-cache"],
)
async def beside(db: str, request: pytest.FixtureRequest) -> AsyncGenerator[_Beside]:
    serde = _HeldSerde()
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=serde, min_size=4, **request.param
    ) as saver:
        large = await put_checkpoint(saver, config("large"), "01", [_LARGE])
        await put_checkpoint(saver, config("small"), "01", ["small"])
        yield _Beside(saver, serde, large)
        serde.go_on.set()


async def _put(b: _Beside) -> Any:
    await put_checkpoint(b.saver, b.large, "02", [_LARGE, "more"])
    b.serde.held = False
    got = await b.saver.aget_tuple(config("large"))
    assert got is not None
    return got.checkpoint["channel_values"]["m"]


async def _get(b: _Beside) -> Any:
    got = await b.saver.aget_tuple(config("large"))
    assert got is not None
    return got.checkpoint["channel_values"]["m"]


async def _list(b: _Beside) -> Any:
    (got,) = await collect(b.saver.alist(config("large")))
    return got.checkpoint["channel_values"]["m"]


async def _channel(b: _Beside) -> Any:
    return (await aget_channel_values(b.saver, config("large"), ["m"]))["m"]


@pytest.mark.parametrize("call", [_put, _get, _list, _channel])
async def test_small_conversations_go_on_beside_a_large_one(
    beside: _Beside, call: Callable[[_Beside], Coroutine[Any, Any, Any]]
) -> None:
    saver, serde = beside.saver, beside.serde
    serde.held = True
    large = asyncio.create_task(call(beside))
    assert await asyncio.to_thread(serde.reached.wait, _TIMEOUT)

    async with asyncio.timeout(_TIMEOUT / 2):  # less than the large one waits
        small = await put_checkpoint(
            saver, config("small", "01"), "02", ["small", "more"]
        )
        await saver.aput_writes(small, [("m", "x" * 100_000)], "task")
        got = await saver.aget_tuple(config("small"))
        listed = await collect(saver.alist(config("small")))
    assert not large.done()
    serde.go_on.set()

    assert got is not None
    assert got.checkpoint["channel_values"] == {"m": ["small", "more"]}
    assert [t.checkpoint["id"] for t in listed] == ["02", "01"]
    assert await large == [_LARGE, "more"][: 2 if call is _put else 1]


async def test_a_read_tells_a_new_process_which_conversation_is_large(
    db: str, beside: _Beside
) -> None:
    del beside  # it stored the threads
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
        large = saver._codec_state.large
        assert await saver.aget_tuple(config("small")) is not None
        assert list(large) == []
        assert not saver._codec_state.large_lane.executor._threads

        assert await saver.aget_tuple(config("large")) is not None
        assert list(large) == [("large", "")]
        # trimmed: from the next read on it is a small one
        await put_checkpoint(saver, config("large", "01"), "02", ["trimmed"])
        assert await saver.aget_tuple(config("large")) is not None
        assert list(large) == []


async def test_small_conversations_need_one_thread(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    last = config("t")
    for i in range(3):
        last = await put_checkpoint(ours, last, f"{i:02}", ["x" * 100_000] * (i + 1))
        await ours.aput_writes(last, [("m", "x" * 100_000)], "task")
        assert await ours.aget_tuple(last) is not None
        assert await aget_channel_values(ours, last, ["m"])
    # many checkpoints on one page, 1.3 MB together and none of them large
    for i in range(12):
        await put_checkpoint(ours, config("u"), f"{i:02}", [str(i) * 110_000])
    assert len(await collect(ours.alist(config("u")))) == 12

    assert not ours._codec_state.large_lane.executor._threads


async def test_the_full_copy_of_a_patch_makes_no_conversation_large(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The value and the full copy that it is a patch of have 1.9 MB together."""
    value = random.Random(1).randbytes(470_000).hex()
    last = await put_checkpoint(ours, config("t"), "01", [value])
    assert await ours.aget_tuple(last) is not None
    last = await put_checkpoint(ours, last, "02", [value, "2"])
    await put_values(ours, "t", "03", {}, parent="02")
    assert ours.stats().patch_writes == 1

    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        for saver in (ours, other):  # the other one holds no full copy at first
            for i in ("02", "01"):
                assert await aget_channel_values(saver, config("t", i), ["m"])
                assert await saver.aget_tuple(config("t", i)) is not None
            assert len(await collect(saver.alist(config("t")))) == 3
            history = await saver.aget_delta_channel_history(
                config=config("t", "03"), channels=["m"]
            )
            assert history["m"].get("seed") == [value, "2"]
            assert not saver._codec_state.large
            assert not saver._codec_state.large_lane.executor._threads


@pytest.fixture
def went_to_large(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """For each codec job, whether it went to the thread for large conversations."""
    seen: list[bool] = []
    codec_job = AsyncOpenPostgresCheckpointer._codec_job

    def noting(
        self: AsyncOpenPostgresCheckpointer, fn: Callable[[], Any], *, large: bool
    ) -> asyncio.Future[Any]:
        seen.append(large)
        return codec_job(self, fn, large=large)

    monkeypatch.setattr(AsyncOpenPostgresCheckpointer, "_codec_job", noting)
    return seen


async def test_a_save_that_fetches_or_replaces_its_base_stays_with_the_large(
    db: str, ours: AsyncOpenPostgresCheckpointer, went_to_large: list[bool]
) -> None:
    value = random.Random(1).randbytes(aio._LARGE_BYTES // 2).hex()  # worth a patch
    await put_checkpoint(ours, config("t"), "01", [value])
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        went_to_large.clear()
        # a saver that never saw the conversation learns its size from this save
        await put_checkpoint(other, config("t", "01"), "02", [value, "2"])
        assert went_to_large == [False, True]  # the second fetched the base
        assert other.stats().patch_writes == 1

        # its row was written again, with the same bytes: checked, and patched against
        await execute(
            db, "UPDATE checkpoint_blobs SET blob = blob WHERE version = '01'"
        )
        went_to_large.clear()
        await put_checkpoint(other, config("t", "02"), "03", [value, "3"])
        assert went_to_large == [True] * 2
        assert other.stats().patch_writes == 2

        # with others: checked, and stored whole
        await execute(db, "UPDATE checkpoint_blobs SET blob = '' WHERE version = '01'")
        went_to_large.clear()
        await put_checkpoint(other, config("t", "03"), "04", [value, "4"])
        assert went_to_large == [True] * 3
        assert other.stats().full_copy_writes == 1


async def test_a_small_checkpoint_read_meanwhile_leaves_a_save_with_the_large(
    db: str,
    ours: AsyncOpenPostgresCheckpointer,
    went_to_large: list[bool],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """It takes the conversation off the list while the save waits for a base."""
    value = random.Random(1).randbytes(aio._LARGE_BYTES // 2).hex()  # worth a patch
    small = await put_checkpoint(ours, config("t"), "00", ["small"])
    await put_checkpoint(ours, small, "01", [value])
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as other:
        fetch = other._fetch

        async def read_meanwhile(
            query: LiteralString, params: Mapping[str, Any]
        ) -> list[DictRow]:
            rows = await fetch(query, params)
            if query in {_sql.BASES_SQL, _sql.HELD_BASES_SQL}:
                await other.aget_tuple(small)
            return rows

        monkeypatch.setattr(other, "_fetch", read_meanwhile)
        await put_checkpoint(other, config("t", "01"), "02", [value, "2"])
        assert went_to_large[-2:] == [False, True]  # the read, then the save

        await execute(db, "UPDATE checkpoint_blobs SET blob = '' WHERE version = '01'")
        await put_checkpoint(other, config("t", "02"), "03", [value, "3"])
        assert went_to_large[-3:] == [False, True, True]


async def test_large_pending_writes_go_by_their_own_size(
    ours: AsyncOpenPostgresCheckpointer, went_to_large: list[bool]
) -> None:
    last = await put_checkpoint(ours, config("t"), "01", ["small"])
    went_to_large.clear()
    await ours.aput_writes(last, [("m", _LARGE)], "task")
    assert went_to_large == [True]
    assert not ours._codec_state.large


async def test_large_pending_sends_of_an_old_checkpoint_count(
    ours: AsyncOpenPostgresCheckpointer, went_to_large: list[bool]
) -> None:
    """Before format v4 a checkpoint had them as its parent's writes."""
    parent = await put_checkpoint(ours, config("t"), "01", ["small"])
    await ours.aput_writes(parent, [(TASKS, _LARGE)], "task")
    old = new_checkpoint("02", {}, {}) | {"v": 3}
    child = await ours.aput(parent, cast("Any", old), META, {})
    went_to_large.clear()

    got = await ours.aget_tuple(child)
    assert got is not None
    assert got.checkpoint["channel_values"] == {TASKS: [_LARGE]}
    assert went_to_large == [True]


async def test_a_checkpoint_of_many_channels_is_listed_as_a_large_one(
    ours: AsyncOpenPostgresCheckpointer, beside: _Beside
) -> None:
    """None of its values is large. A page decodes it whole all the same."""
    part = "x" * (aio._LARGE_BYTES // 4)
    await put_values(ours, "t", "01", {f"c{i}": [i, part] for i in range(5)})
    assert not ours._codec_state.large_lane.executor._threads

    assert len(await collect(ours.alist(config("t")))) == 1
    assert ours._codec_state.large_lane.executor._threads


async def test_snapshots_of_a_large_delta_channel_go_to_the_large_thread(
    db: str,
) -> None:
    """The checkpoint a run starts from holds none of the channel's value: only its history
    tells the size of the next snapshot."""

    class State(TypedDict):
        log: Annotated[list[str], DeltaChannel(flatten_writes, snapshot_frequency=3)]

    saved_on: list[str] = []
    read_on: list[str] = []

    class Serde(JsonPlusSerializer):
        def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
            typ, data = super().dumps_typed(obj)
            if len(data) >= aio._LARGE_BYTES:
                saved_on.append(threading.current_thread().name)
            return typ, data

        def loads_typed(self, data: tuple[str, bytes]) -> Any:
            if len(data[1]) >= aio._LARGE_BYTES:
                read_on.append(threading.current_thread().name)
            return super().loads_typed(data)

    def step(_: State) -> dict[str, Any]:
        return {"log": ["x" * 300_000]}

    builder: Any = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, serde=Serde()
    ) as saver:
        graph = builder.compile(checkpointer=saver)
        for _ in range(12):
            await graph.ainvoke({"log": ["a turn"]}, config("t"))

    for threads in (saved_on, read_on):
        assert len(threads) > 2
        assert {name.rsplit("_", 1)[0] for name in threads} == {"opc-codec-large"}


@pytest.mark.parametrize("warm", [False, True])
async def test_a_value_row_without_bytes_is_read_as_before(
    db: str, ours: AsyncOpenPostgresCheckpointer, warm: bool
) -> None:
    """Upstream's column takes NULL. No release writes such a row."""
    await put_checkpoint(ours, config("t"), "01", ["x" * 5_000])
    await execute(db, "UPDATE checkpoint_blobs SET type = 'null', blob = NULL")
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as fresh:
        saver = ours if warm else fresh
        got = await saver.aget_tuple(config("t"))
        listed = await collect(saver.alist(config("t")))
    assert got is not None
    assert [t.checkpoint["channel_values"] for t in (got, *listed)] == [{"m": None}] * 2


async def test_a_saver_remembers_a_bounded_number_of_large_conversations(
    ours: AsyncOpenPostgresCheckpointer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(aio, "_LARGE_HELD", 2)
    monkeypatch.setattr(aio, "_LARGE_BYTES", 10)
    for thread in ("a", "b", "a", "c"):
        await put_checkpoint(ours, config(thread), "01", ["a large value"])

    assert list(ours._codec_state.large) == [("a", ""), ("c", "")]


async def test_closing_waits_for_a_large_conversation_too(beside: _Beside) -> None:
    beside.serde.held = True
    large = asyncio.create_task(_get(beside))
    assert await asyncio.to_thread(beside.serde.reached.wait, _TIMEOUT)
    closing = asyncio.create_task(beside.saver.aclose())
    await asyncio.sleep(0.05)
    assert not closing.done()
    beside.serde.go_on.set()

    await closing
    assert await large == [_LARGE]
