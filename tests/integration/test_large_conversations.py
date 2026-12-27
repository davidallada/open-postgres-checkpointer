# pyright: reportPrivateUsage=false
"""A large conversation does not hold up the others of its saver (ADR-0101)."""

from __future__ import annotations

import asyncio
import threading
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, aio
from open_postgres_checkpointer.ext import aget_channel_values

from ._lifecycle import collect, config, put_checkpoint

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable, Coroutine

    from langchain_core.runnables import RunnableConfig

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

    def large_thread_started(self) -> bool:
        return bool(self.saver._codec_state.large_lane.executor._threads)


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
        # many checkpoints on one page, none of them large
        assert len(await collect(ours.alist(config("t")))) == i + 1

    assert not ours._codec_state.large_lane.executor._threads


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
