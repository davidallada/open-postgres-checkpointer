"""An encrypting serializer: no channel's value is stored readable (ADR-0100)."""

from __future__ import annotations

import hashlib
import math
import operator
import os
from contextlib import asynccontextmanager
from enum import IntEnum, StrEnum
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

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
    assert got == [_FROM_JSON, _FROM_JSON, {**_FROM_JSON, "short": "readable-new"}]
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
    values = {**_VALUES, "large": 2**70}
    async with _saver(db) as saver:
        await _put(saver, "1", values)
        await _put(saver, "2", values, parent="1", new=())
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db, serde=_SERDE) as upstream:
        got = [
            t.checkpoint["channel_values"] async for t in upstream.alist(config("t"))
        ]

    assert got == [values] * 2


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


@pytest.mark.parametrize("odd", [math.nan, math.inf, "readable-\0"], ids=repr)
@pytest.mark.parametrize("cold", [False, True], ids=["same-saver", "another-saver"])
async def test_a_value_json_refuses_follows_the_same_rules(
    db: str, odd: Any, cold: bool
) -> None:
    async with _saver(db) as saver:
        with pytest.raises(CheckpointerError, match="'v' has a value but no version"):
            await saver.aput(config("t"), new_checkpoint("1", {"v": odd}, {}), META, {})
        await _put(saver, "1", {"v": 5.0, "odd": odd})
    async with _saver(db) as saver:
        if not cold:
            await _values(saver)
        await _put(saver, "2", {"v": 5.0, "odd": odd}, parent="1", new=())
        with pytest.raises(CheckpointerError, match="'v' changed, but its version did"):
            await _put(saver, "3", {"v": odd, "odd": odd}, parent="2", new=())
        assert repr(await _values(saver)) == repr({"v": 5.0, "odd": odd})
    assert [r for r in await _readable(db) if "readable" in r] == []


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


@pytest.mark.parametrize("cold", [False, True], ids=["same-saver", "another-saver"])
@pytest.mark.parametrize("again", [False, True], ids=["next", "saved-again"])
async def test_a_value_changed_under_its_version_is_refused(
    db: str, cold: bool, again: bool
) -> None:
    """A version is stored once, so the change could only be lost, or stored readable."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"a": "readable-1", "n": 1})
    async with _saver(db) as saver:
        if not cold:
            await _values(saver)
        with pytest.raises(CheckpointerError, match="'n' changed, but its version did"):
            await saver.aput(
                config("t", "1"),
                new_checkpoint(
                    "1" if again else "2",
                    {"a": "readable-1", "n": True},  # equal to 1, but not the same
                    {"a": "1", "n": "1"},
                ),
                META,
                {},
            )
        got = await _values(saver)

    assert got == {"a": "readable-1", "n": 1}
    assert await fetch(db, "SELECT checkpoint_id FROM checkpoints") == [("1",)]


async def test_a_first_checkpoint_saved_again_changed_is_refused(db: str) -> None:
    async with _saver(db) as saver:
        await _put(saver, "1", {"n": 1})
        await _put(saver, "1", {"n": 1})  # a retry
        with pytest.raises(CheckpointerError, match="'n' keeps the value it had"):
            await _put(saver, "1", {"n": 2})
        assert await _values(saver) == {"n": 1}


@pytest.mark.parametrize(
    ("first", "second"), [(5, 6), (-1, -2), (-1.0, -2.0), ("readable-1", "readable-2")]
)
@pytest.mark.parametrize("own", [True, False], ids=["own-config", "parent-config"])
async def test_a_value_changed_after_a_listing_is_refused(
    db: str, first: Any, second: Any, own: bool
) -> None:
    """A listing tells the saver nothing, and ``-1`` and ``-2`` have the same `hash`."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"n": 0})
        await _put(saver, "2", {"n": first}, parent="1")
    async with _saver(db) as saver:
        (found,) = [t async for t in saver.alist(config("t"), limit=1)]
        found.checkpoint["channel_values"]["n"] = second
        with pytest.raises(CheckpointerError, match="'n' changed, but its version did"):
            await saver.aput(
                config("t", "2" if own else "1"), found.checkpoint, found.metadata, {}
            )
        assert await _values(saver) == {"n": first}


async def test_an_edit_of_an_older_checkpoint_stops_no_other(db: str) -> None:
    """The edited value is stored for the version. The others have theirs in the JSON."""

    class State(TypedDict):
        name: str
        count: int

    def step(state: State) -> dict[str, Any]:
        return {"count": state["count"] + 1}

    builder: Any = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    async with _saver(db, encrypted=False) as old:
        graph = builder.compile(checkpointer=old)
        await graph.ainvoke({"name": "al", "count": 0}, config("t"))
        await graph.ainvoke({"count": 5}, config("t"))
    async with _saver(db) as saver:
        last = await saver.aget_tuple(config("t"))
        assert last is not None
        last.checkpoint["channel_values"]["name"] = "bo"
        await saver.aput(last.config, last.checkpoint, last.metadata, {})
    async with _saver(db) as saver:
        graph = builder.compile(checkpointer=saver)
        states = [s async for s in graph.aget_state_history(config("t"))]
        names = [s.values["name"] for s in states if "name" in s.values]
        ran = [
            (await graph.ainvoke({"count": 100}, s.config))["name"]
            for s in states
            if "name" in s.values
        ]

    assert names[0] == "bo"
    assert set(names[1:]) == {"al"}
    assert ran == names


async def test_a_copy_of_an_edited_checkpoint_keeps_its_value(db: str) -> None:
    """LangGraph names the parent of the checkpoint it copies, and not that checkpoint. So the
    value may be neither stored for the version nor in the parent's JSON."""

    class State(TypedDict):
        name: str
        count: int

    def step(state: State) -> dict[str, Any]:
        return {"count": state["count"] + 1}

    builder: Any = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    async with _saver(db, encrypted=False) as old:
        graph = builder.compile(checkpointer=old)
        await graph.ainvoke({"name": "al", "count": 0}, config("t"))
    async with _saver(db) as saver:
        last = await saver.aget_tuple(config("t"))
        assert last is not None
        last.checkpoint["channel_values"]["name"] = "bo"
        await saver.aput(last.config, last.checkpoint, last.metadata, {})
    async with _saver(db) as saver:
        graph = builder.compile(checkpointer=saver)
        states = [s async for s in graph.aget_state_history(config("t"))]
        named = [s for s in states if "name" in s.values]
        copies = [
            await graph.aupdate_state(s.config, None, as_node="__copy__") for s in named
        ]
        got = [(await graph.aget_state(c)).values for c in copies]

    assert [s.values["name"] for s in named] == ["bo", "al"]
    assert got == [s.values for s in named]


async def test_each_value_that_a_version_has_in_the_json_can_be_copied(db: str) -> None:
    """For jsonb ``5`` and ``5.0`` are equal."""
    async with _saver(db, encrypted=False) as old:
        for i, n in enumerate((5, 5.0, 7)):
            await _put(old, str(i), {"n": n}, new=("n",) if i == 0 else (), since="0")
    async with _saver(db) as saver:
        await _put(saver, "3", {"n": 7}, parent="2", new=(), since="0")
        for i, n in (("4", 5), ("5", 5.0)):
            # as LangGraph's copy: the parent named is not the checkpoint that is copied
            await _put(saver, i, {"n": n}, parent="3", new=(), since="0")
            assert repr(await _values(saver)) == repr({"n": n})


async def test_a_value_beside_an_empty_row_goes_on(db: str) -> None:
    """Upstream stores such a row for a version without a value, and a read skips it."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"v": ["readable-item"]})
    await execute(db, "UPDATE checkpoint_blobs SET type = 'empty', blob = NULL")
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint =
               jsonb_set(checkpoint, '{channel_values}', '{"v": "readable-1"}')""",
    )
    async with _saver(db) as saver:
        read = await _values(saver)
        await _put(saver, "2", read, parent="1", new=(), since="1")
        assert read == await _values(saver) == {"v": "readable-1"}


async def test_a_text_that_no_read_would_return_is_refused(db: str) -> None:
    """A list is stored for the version, and a read takes it, whatever the JSON has."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"v": ["readable-item"]})
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint =
               jsonb_set(checkpoint, '{channel_values}', '{"v": "readable-1"}')""",
    )
    async with _saver(db) as saver:
        with pytest.raises(CheckpointerError, match="'v' changed, but its version did"):
            await _put(saver, "2", {"v": "readable-1"}, parent="1", new=(), since="1")
        assert await _values(saver) == {"v": ["readable-item"]}


class _Mood(StrEnum):
    GOOD = "readable-good"


class _Level(IntEnum):
    HIGH = 48_291_537


async def test_an_enum_that_an_older_upstream_stored_whole_goes_on(db: str) -> None:
    """Up to 2.0.22 it kept no value in the JSON, so an enum reads back as one."""
    values: dict[str, Any] = {"mood": _Mood.GOOD, "level": _Level.HIGH, "n": 1}
    async with _saver(db) as saver:
        await _put(saver, "1", {"mood": "", "level": 0, "n": 1})
        for channel in ("mood", "level"):
            typ, blob = _SERDE.dumps_typed(values[channel])
            await execute(
                db,
                "UPDATE checkpoint_blobs SET type = %s, blob = %s WHERE channel = %s",
                (typ, blob, channel),
            )
    async with _saver(db) as saver:
        read = await _values(saver)
        await _put(saver, "2", {**read, "n": 2}, parent="1", new=("n",))
        got = await _values(saver)

    assert {k: type(v) for k, v in got.items()} == {
        k: type(v) for k, v in values.items()
    }
    assert got == {**values, "n": 2}


@pytest.mark.parametrize(
    ("encrypted", "number", "inline"),
    [(False, 1e16, "7")]
    + [
        (encrypted, number, repr(number))
        for encrypted in (False, True)
        # most large floats are not equal to the int that jsonb makes of them
        for number in (1e16, 1766812345678901248.0, 1e23, 1e300, -1e17, -0.0, 5.0, 1e-7)
    ],
)
async def test_a_number_an_older_upstream_stored_whole_reads_as_before(
    db: str, encrypted: bool, number: float, inline: str
) -> None:
    """Later releases keep a copy of it in the JSON, which gives a large float back as an int.
    Without encryption the stored number counts, also when that copy was changed."""
    async with _saver(db) as saver:
        await _put(saver, "1", {"n": 0.5})
        await _put(saver, "2", {}, parent="1")
    serde = _SERDE if encrypted else _SERDE.serde
    typ, blob = serde.dumps_typed(number)
    await execute(db, "UPDATE checkpoint_blobs SET type = %s, blob = %s", (typ, blob))
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{channel_values}',
               jsonb_build_object('n', %s::jsonb)) WHERE checkpoint_id = '1'""",
        (inline,),
    )
    first = config("t", "1")
    async with _saver(db, encrypted=encrypted) as saver:
        delta = await saver.aget_delta_channel_history(
            config=config("t", "2"), channels=["n"]
        )
        got = [
            (await _values(saver, "1"))["n"],
            (await aget_channel_values(saver, first, ["n"]))["n"],
            *[e.value async for e in aget_channel_history(saver, first, "n")],
            delta["n"].get("seed"),
        ]

    assert [repr(v) for v in got] == [repr(number)] * 4


async def test_a_run_goes_on_from_a_text_changed_under_its_version(db: str) -> None:
    """Releases before this one kept such a change in the checkpoint's JSON, beside the text
    that is stored for the version. It stays there until the text is set again."""

    class State(TypedDict):
        text: str
        count: int

    def step(state: State) -> dict[str, Any]:
        return {"count": state["count"] + 1}

    builder: Any = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    changed = "readable-changed " * 100
    async with _saver(db) as saver:
        graph = builder.compile(checkpointer=saver)
        await graph.ainvoke({"text": "readable " * 200, "count": 0}, config("t"))
    await execute(
        db,
        """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint,
               '{channel_values,text}', to_jsonb(repeat('readable-changed ', 100)))
           WHERE checkpoint -> 'channel_versions' ? 'text'""",
    )
    async with _saver(db) as saver:
        graph = builder.compile(checkpointer=saver)
        out = [await graph.ainvoke({"count": 5}, config("t"))]
        out.append(await graph.ainvoke({"text": "readable", "count": 7}, config("t")))
        last = await saver.aget_tuple(config("t"))
    ((inline,),) = await fetch(
        db,
        """SELECT checkpoint -> 'channel_values' FROM checkpoints
           ORDER BY checkpoint_id DESC LIMIT 1""",
    )

    assert out == [{"text": changed, "count": 6}, {"text": "readable", "count": 8}]
    assert last is not None
    assert last.checkpoint["channel_values"]["text"] == "readable"
    assert inline == {}


@pytest.mark.parametrize(
    "number",
    [
        2**63,
        2**64 - 1,
        2**64,
        -(2**63),
        -(2**63) - 1,
        2 * 10**19,
        10**23,
        2**70,
        10**400,
    ],
)
async def test_an_int_of_any_size_reads_back_as_it_is(db: str, number: int) -> None:
    """LangGraph's serializer takes none of more than 64 bits."""
    async with _saver(db, encrypted=False) as old:
        await _put(old, "1", {"old": number})
    async with _saver(db) as saver:
        await _values(saver)
        await _put(saver, "2", {"old": number, "new": number}, parent="1", new=("new",))
    async with _saver(db) as fresh:
        got = await _values(fresh)
    ((inline,),) = await fetch(
        db,
        "SELECT checkpoint -> 'channel_values' FROM checkpoints WHERE checkpoint_id = '2'",
    )

    assert {k: (type(v), v) for k, v in got.items()} == {
        "old": (int, number),
        "new": (int, number),
    }
    assert inline == {}


async def test_a_sum_grows_past_64_bits(db: str) -> None:
    class State(TypedDict):
        total: Annotated[int, operator.add]

    def step(_: State) -> dict[str, Any]:
        return {"total": 7 * 10**18}

    builder: Any = StateGraph(State)
    builder.add_node("step", step)
    builder.add_edge(START, "step")
    builder.add_edge("step", END)
    out: Any = None
    for _ in range(3):
        async with _saver(db) as saver:
            out = await builder.compile(checkpointer=saver).ainvoke(
                {"total": 0}, config("t")
            )

    assert out == {"total": 21 * 10**18}


@pytest.mark.parametrize(
    ("first", "second"), [(1, 2), (1, True), (5, 5.0), (0.0, False)]
)
async def test_an_older_checkpoint_keeps_the_number_in_its_row(
    db: str, first: float, second: float
) -> None:
    """Its version is stored later, with the value that a later checkpoint had for it."""
    async with _saver(db, encrypted=False) as old:
        await _put(old, "1", {"n": first, "text": "readable-1"})
    async with _saver(db) as saver:
        # as a channel that turns its value into another one when it is loaded
        later = {"n": second, "text": "readable-2"}
        await _put(saver, "2", later, parent="1", new=())
    async with _saver(db) as fresh:
        got = [await _values(fresh, i) for i in ("1", "2")]
        some = await aget_channel_values(fresh, config("t", "1"), ["n", "text"])
        history = [
            e.value
            async for e in aget_channel_history(
                fresh, {"configurable": {"thread_id": "t", "checkpoint_id": "1"}}, "n"
            )
        ]

    assert repr(got) == repr([{"n": first, "text": "readable-1"}, later])
    assert repr(some) == repr(got[0])
    assert repr(history) == repr([first])


async def test_an_unchanged_value_is_encrypted_once(
    db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with _saver(db) as saver:
        await _put(saver, "1", _VALUES)
    seen: list[bytes] = []
    encrypt = _Cipher.encrypt

    def counting(self: _Cipher, plaintext: bytes) -> tuple[str, bytes]:
        seen.append(plaintext)
        return encrypt(self, plaintext)

    monkeypatch.setattr(_Cipher, "encrypt", counting)
    async with _saver(db) as saver:
        for i in range(2, 5):
            values = {**_VALUES, "number": i}
            await _put(saver, str(i), values, parent=str(i - 1), new=("number",))

    assert len(seen) == 3
