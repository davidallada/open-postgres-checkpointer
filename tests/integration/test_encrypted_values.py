"""An encrypting serializer: no channel's value is stored readable (ADR-0100)."""

from __future__ import annotations

import hashlib
import os
from contextlib import asynccontextmanager
from enum import IntEnum, StrEnum
from typing import TYPE_CHECKING, Any, TypedDict

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg import DataError

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, CheckpointerError
from open_postgres_checkpointer.ext import (
    afork_thread,
    aget_channel_history,
    aget_channel_values,
    aget_latest_tuples,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import META, TABLES, config, execute, fetch, new_checkpoint

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration


class _Cipher:
    """XOR with a SHA-256 keystream under a fresh nonce per message, as AES-EAX does."""

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        nonce = os.urandom(16)
        return "stub", nonce + self._xor(nonce, plaintext)

    def decrypt(self, ciphername: str, ciphertext: bytes) -> bytes:
        assert ciphername == "stub"
        return self._xor(ciphertext[:16], ciphertext[16:])

    @staticmethod
    def _xor(nonce: bytes, data: bytes) -> bytes:
        stream = b"".join(
            hashlib.sha256(nonce + i.to_bytes(8, "big")).digest()
            for i in range(len(data) // 32 + 1)
        )
        return bytes(a ^ b for a, b in zip(data, stream, strict=False))


_SERDE = EncryptedSerializer(_Cipher())
_VALUES: dict[str, Any] = {
    "short": "readable-short",
    "long": "readable-long " * 200,
    "empty": "",
    "number": 48_291_537,
    "ratio": 0.4829153,
    "huge": 1e300,
    "yes": True,
    "no": False,
    "none": None,
    "items": ["readable-item"],
}
#: As jsonb gives them back: a large float is an int there
_FROM_JSON = {**_VALUES, "huge": 10**300}
#: What of `_VALUES` a reader of the tables would find
_READABLE = ("readable", "48291537", "0.4829153", "true", "false", "1000000")


@asynccontextmanager
async def _saver(
    uri: str, *, encrypted: bool = True, full_copies: bool = False
) -> AsyncGenerator[AsyncOpenPostgresCheckpointer]:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        uri, serde=_SERDE if encrypted else None, full_copies_only=full_copies
    ) as saver:
        yield saver


async def _put(
    saver: AsyncOpenPostgresCheckpointer,
    checkpoint_id: str,
    values: dict[str, Any],
    *,
    parent: str | None = None,
    new: Sequence[str] | None = None,
    since: str = "1",
) -> RunnableConfig:
    """Channels named in ``new`` (all by default) get the checkpoint's id as version."""
    fresh = values if new is None else new
    versions: Any = {ch: checkpoint_id if ch in fresh else since for ch in values}
    return await saver.aput(
        config("t", parent),
        new_checkpoint(checkpoint_id, values, versions),
        META,
        {ch: versions[ch] for ch in fresh},
    )


async def _readable(uri: str) -> list[str]:
    """Each stored row's columns in which a value of `_VALUES` can be read."""
    found: list[str] = []
    for table in TABLES:
        for (row,) in await fetch(uri, f"SELECT row_to_json(t)::text FROM {table} t"):  # noqa: S608 -- fixed names
            # a bytea shows as hex, so its bytes are looked for as such too
            found += [f"{table}: {r}" for r in _READABLE if r in row]
            found += [f"{table}: {r}" for r in _READABLE if r.encode().hex() in row]
    return found


async def _values(
    saver: AsyncOpenPostgresCheckpointer, checkpoint_id: str | None = None
) -> dict[str, Any]:
    found = await saver.aget_tuple(config("t", checkpoint_id))
    assert found is not None
    return found.checkpoint["channel_values"]


async def test_no_value_is_stored_readable(db: str, full_copies: bool) -> None:
    async with _saver(db, full_copies=full_copies) as saver:
        cfg = await _put(saver, "1", _VALUES)
        await saver.aput_writes(cfg, list(_VALUES.items()), "task")
        # unchanged values are named, not sent as new
        await _put(saver, "2", _VALUES, parent="1", new=())
        warm = [await _values(saver, i) for i in ("1", "2")]
    async with _saver(db, full_copies=full_copies) as fresh:
        cold = [await _values(fresh, i) for i in ("1", "2")]
        listed = [
            t.checkpoint["channel_values"] async for t in fresh.alist(config("t"))
        ]

    assert await _readable(db) == []
    assert warm == cold == listed == [_VALUES] * 2
    assert {k: type(v) for k, v in cold[1].items()} == {
        k: type(v) for k, v in _VALUES.items()
    }


async def test_without_encryption_the_rows_stay_as_they_were(db: str) -> None:
    async with _saver(db, encrypted=False) as saver:
        await _put(saver, "1", _VALUES)
    ((inline,),) = await fetch(
        db, "SELECT checkpoint -> 'channel_values' FROM checkpoints"
    )
    stored = {ch for (ch,) in await fetch(db, "SELECT channel FROM checkpoint_blobs")}

    assert inline == {k: v for k, v in _FROM_JSON.items() if k not in {"long", "items"}}
    assert stored == {"long", "items"}


async def test_a_thread_saved_readable_before_loses_nothing(db: str) -> None:
    """A run goes on from a checkpoint of a saver that did not encrypt these: a channel that
    does not change has no stored value yet."""
    async with _saver(db, encrypted=False) as old:
        await _put(old, "1", _VALUES)
    async with _saver(db) as saver:
        before = await _values(saver)
        await _put(saver, "2", before, parent="1", new=())
        changed = {**before, "short": "readable-new"}
        await _put(saver, "3", changed, parent="2", new=("short",))
    async with _saver(db) as fresh:
        got = [await _values(fresh, i) for i in ("1", "2", "3")]
    inline = dict(
        await fetch(
            db, "SELECT checkpoint_id, checkpoint -> 'channel_values' FROM checkpoints"
        )
    )

    assert before == _FROM_JSON
    assert got == [_VALUES, _VALUES, {**_VALUES, "short": "readable-new"}]
    # the old row stays as it is; a new one names no value but the empty one
    assert "short" in inline["1"]
    assert inline["2"] == inline["3"] == {"none": None}


async def test_every_reader_and_a_fork_return_the_values(db: str) -> None:
    async with _saver(db) as saver:
        await _put(saver, "1", _VALUES)
        await _put(saver, "2", {**_VALUES, "number": 7}, parent="1", new=("number",))
        await afork_thread(saver, "t", "fork", checkpoint_id="2")
        latest = await aget_latest_tuples(saver, ["t", "fork"])
        some = await aget_channel_values(saver, config("t", "2"), ["number", "short"])
        history = [
            e.value async for e in aget_channel_history(saver, config("t"), "number")
        ]

    want = {**_VALUES, "number": 7}
    assert [t.checkpoint["channel_values"] for t in latest.values()] == [want] * 2
    assert some == {"number": 7, "short": "readable-short"}
    assert history == [7, 48_291_537]


async def test_upstream_reads_them_after_a_rollback(db: str) -> None:
    async with _saver(db) as saver:
        await _put(saver, "1", _VALUES)
        await _put(saver, "2", _VALUES, parent="1", new=())
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db, serde=_SERDE) as upstream:
        got = [
            t.checkpoint["channel_values"] async for t in upstream.alist(config("t"))
        ]

    assert got == [_VALUES] * 2


async def test_an_enum_reads_back_as_the_text_or_number_it_is(db: str) -> None:
    """As jsonb gives it back without encryption."""

    class Colour(StrEnum):
        RED = "red"

    class Level(IntEnum):
        HIGH = 3

    async with _saver(db) as saver:
        await _put(saver, "1", {"colour": Colour.RED, "level": Level.HIGH})
    async with _saver(db) as fresh:
        got = await _values(fresh)

    assert {k: (type(v), v) for k, v in got.items()} == {
        "colour": (str, "red"),
        "level": (int, 3),
    }


async def test_a_value_without_a_version_is_refused(db: str) -> None:
    """Stored encrypted, no reader could find it; stored readable, it would be."""
    async with _saver(db) as saver:
        checkpoint = new_checkpoint("1", {"a": "readable"}, {})
        with pytest.raises(CheckpointerError, match="'a' has a value but no version"):
            await saver.aput(config("t"), checkpoint, META, {})

    assert await fetch(db, "SELECT count(*) FROM checkpoints") == [(0,)]


async def test_a_text_no_database_takes_is_refused_as_without_encryption(
    db: str,
) -> None:
    """The serializer would store a lone surrogate as ``?``."""
    async with _saver(db) as saver:
        with pytest.raises(DataError):
            await _put(saver, "1", {"a": "\ud800"})


async def test_a_graph_with_an_interrupt_goes_on_encrypted(db: str) -> None:
    class State(TypedDict):
        name: str
        count: int
        done: bool

    def ask(state: State) -> dict[str, Any]:
        answer = interrupt("readable-question")
        return {"name": f"{state['name']}+{answer}", "count": state["count"] + 1}

    def finish(state: State) -> dict[str, Any]:
        return {"done": state["count"] > 0}

    builder: Any = StateGraph(State)
    out: Any = None
    builder.add_node("ask", ask)
    builder.add_node("finish", finish)
    builder.add_edge(START, "ask")
    builder.add_edge("ask", "finish")
    builder.add_edge("finish", END)
    for turn in range(3):  # each on a saver of its own: another process
        async with _saver(db) as saver:
            graph = builder.compile(checkpointer=saver)
            start = {"name": "readable-name"} | ({} if turn else {"count": 0})
            await graph.ainvoke(start, config("t"))
        async with _saver(db) as saver:
            graph = builder.compile(checkpointer=saver)
            out = await graph.ainvoke(Command(resume="readable-answer"), config("t"))

    assert out == {"name": "readable-name+readable-answer", "count": 3, "done": True}
    assert [r for r in await _readable(db) if "readable" in r] == []


async def test_a_changed_value_is_new_under_its_version_only(db: str) -> None:
    """As for a list, and as in LangGraph's in-memory saver: a version has one value."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"a": "readable-1"})
        await _put(saver, "2", {"a": "readable-2"}, parent="1", new=())
        got = await _values(saver)
    await execute(db, "DELETE FROM checkpoints WHERE checkpoint_id = '2'")

    assert got == {"a": "readable-1"}
