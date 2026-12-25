# pyright: reportPrivateUsage=false
"""A long text in a plain channel (ADR-0096).

Upstream keeps a channel's text inside every checkpoint. This saver stores one of at least
``MIN_TEXT_CHARS`` characters as it stores a list: once, in ``checkpoint_blobs``. It leaves
the text out of a later checkpoint only if it knows that this version of it is stored.
"""

from __future__ import annotations

import random
from enum import StrEnum
from typing import TYPE_CHECKING, Any, TypedDict

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from psycopg.errors import InvalidTextRepresentation

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    PatchConfig,
)
from open_postgres_checkpointer._patch import MIN_TEXT_CHARS
from open_postgres_checkpointer.ext import (
    afork_thread,
    aget_channel_history,
    aget_channel_values,
    aget_latest_tuples,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import META, config, execute, fetch, new_checkpoint

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver, ChannelVersions

pytestmark = pytest.mark.integration

_LONG = random.Random(1).randbytes(1_500).hex()
_OTHER = random.Random(2).randbytes(1_500).hex()


async def _put(
    saver: BaseCheckpointSaver[Any],
    checkpoint_id: str,
    text: Any,
    version: str,
    *,
    new: bool,
    parent: str | None = None,
    thread: str = "t",
) -> RunnableConfig:
    """A checkpoint whose channel ``x`` holds ``text``; ``new``: this put changed it."""
    checkpoint = new_checkpoint(checkpoint_id, {"x": text}, {"x": version})
    versions: ChannelVersions = {"x": version} if new else {}
    return await saver.aput(config(thread, parent), checkpoint, META, versions)


async def _kept_in(db: str, thread: str = "t") -> list[str]:
    """The checkpoints whose own row has ``x``."""
    rows = await fetch(
        db,
        """SELECT checkpoint_id FROM checkpoints
           WHERE thread_id = %s AND checkpoint -> 'channel_values' ? 'x'
           ORDER BY checkpoint_id""",
        (thread,),
    )
    return [r[0] for r in rows]


async def _stored(db: str, thread: str = "t") -> list[str]:
    """The versions of ``x`` stored as values of their own."""
    rows = await fetch(
        db,
        """SELECT version FROM checkpoint_blobs
           WHERE thread_id = %s AND channel = 'x' ORDER BY version""",
        (thread,),
    )
    return [r[0] for r in rows]


async def _read_everywhere(
    saver: AsyncOpenPostgresCheckpointer, expected: dict[str, Any], thread: str = "t"
) -> None:
    """Every way to read ``x`` at each checkpoint returns what that checkpoint was given."""
    listed = {
        t.checkpoint["id"]: t.checkpoint["channel_values"]["x"]
        async for t in saver.alist(config(thread))
    }
    assert listed == expected
    for checkpoint_id, text in expected.items():
        at = config(thread, checkpoint_id)
        got = await saver.aget_tuple(at)
        assert got is not None
        assert got.checkpoint["channel_values"] == {"x": text}
        assert await aget_channel_values(saver, at, ["x"]) == {"x": text}
        history = [v.value async for v in aget_channel_history(saver, at, "x")]
        assert history[0] == text
    latest = await aget_latest_tuples(saver, [thread])
    assert latest[thread].checkpoint["channel_values"] == {"x": expected[max(expected)]}


class _State(TypedDict):
    turn: int
    x: str


def _app(saver: Any) -> Any:
    async def nothing(state: _State) -> dict[str, Any]:
        return {"turn": state["turn"] + 1}

    g: Any = StateGraph(_State)
    g.add_node("one", nothing)
    g.add_node("two", nothing)
    g.add_edge(START, "one")
    g.add_edge("one", "two")
    g.add_edge("two", END)
    return g.compile(checkpointer=saver)


# ── what is stored ────────────────────────────────────────────────────────────


async def test_a_text_that_does_not_change_is_stored_once_over_a_whole_chat(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    app = _app(ours)
    await app.ainvoke({"turn": 0, "x": _LONG}, config("t"))
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        for _ in range(3):  # each process reads the thread, then goes on with it
            await app.ainvoke({"turn": 0}, config("t"))
            await _app(another).ainvoke({"turn": 0}, config("t"))

    assert await _kept_in(db) == []
    assert len(await _stored(db)) == 1
    states = [s async for s in app.aget_state_history(config("t"))]
    assert {s.values["x"] for s in states if "x" in s.values} == {_LONG}


async def test_only_a_text_of_that_length_gets_a_row_of_its_own(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", "x" * (MIN_TEXT_CHARS - 1), "1", new=True)
    await _put(ours, "02", "x" * MIN_TEXT_CHARS, "2", new=True, parent="01")

    assert await _kept_in(db) == ["01"]
    assert await _stored(db) == ["2"]


async def test_a_text_that_grows_is_stored_as_patches(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    await _put(ours, "02", _LONG + "more", "2", new=True, parent="01")
    await _put(ours, "03", _LONG + "more", "2", new=False, parent="02")

    assert await _kept_in(db) == []
    patches = await fetch(db, "SELECT version, base_version FROM opc_blob_patch")
    assert patches == [("2", "1")]
    await _read_everywhere(
        ours, {"01": _LONG, "02": _LONG + "more", "03": _LONG + "more"}
    )


async def test_a_text_another_process_let_grow_is_not_stored_again(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The saver holds the full copy already; its read finds a patch on it."""
    await _put(ours, "01", _LONG, "1", new=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        await another.aget_tuple(config("t"))
        await _put(another, "02", _LONG + "more", "2", new=True, parent="01")
    await ours.aget_tuple(config("t"))

    await _put(ours, "03", _LONG + "more", "2", new=False, parent="02")

    assert await _kept_in(db) == []


async def test_a_text_that_grew_on_a_rewritten_copy_is_not_stored_again(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The read finds that the copy the saver holds has a new row, and loads it again."""
    await _put(ours, "01", _LONG, "1", new=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        await another.aget_tuple(config("t"))
        await _put(another, "02", _LONG + "more", "2", new=True, parent="01")
    await execute(db, "UPDATE checkpoint_blobs SET type = type WHERE version = '1'")
    await ours.aget_tuple(config("t"))

    await _put(ours, "03", _LONG + "more", "2", new=False, parent="02")

    assert await _kept_in(db) == []


@pytest.mark.parametrize(
    "options",
    [{"full_copies_only": True}, {"base_cache_bytes": 0}, {"base_cache_bytes": 999}],
    ids=["full-copies", "no-cache", "smaller-cache-than-the-text"],
)
async def test_a_saver_that_could_not_know_it_is_stored_keeps_it_in_the_checkpoint(
    db: str, options: dict[str, Any]
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, **options) as saver:
        await _put(saver, "01", _LONG, "1", new=True)
        await _put(saver, "02", _LONG, "1", new=False, parent="01")

        assert await _kept_in(db) == ["01", "02"]
        assert await _stored(db) == []
        await _read_everywhere(saver, {"01": _LONG, "02": _LONG})


async def test_a_config_that_holds_no_base_that_small_keeps_it_in_the_checkpoint(
    db: str,
) -> None:
    limits = PatchConfig(min_compress_bytes=100_000, min_patch_bytes=100_000)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, patch_config=limits
    ) as saver:
        await _put(saver, "01", _LONG, "1", new=True)

    assert await _kept_in(db) == ["01"]


async def test_a_text_that_no_read_would_find_or_know_stays_in_the_checkpoint(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """One without a version, a ``str`` Enum, and LangGraph's own input channel."""

    class Text(StrEnum):
        LONG = _LONG

    values = {"unversioned": _LONG, "enum": Text.LONG, "__start__": _LONG}
    checkpoint = new_checkpoint("01", values, {"enum": "1", "__start__": "1"})
    await ours.aput(config("t"), checkpoint, META, dict.fromkeys(values, "1"))

    got = await ours.aget_tuple(config("t"))
    assert got is not None
    assert got.checkpoint["channel_values"] == dict.fromkeys(values, _LONG)
    assert type(got.checkpoint["channel_values"]["enum"]) is str
    assert await fetch(db, "SELECT channel FROM checkpoint_blobs") == []


async def test_a_lone_surrogate_still_fails_the_save(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    """The serializer would store ``?`` in its place."""
    with pytest.raises(InvalidTextRepresentation):
        await _put(ours, "01", _LONG + "\ud800", "1", new=True)


# ── a text that is only in the checkpoints ────────────────────────────────────


async def test_a_thread_another_saver_wrote_keeps_its_text(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Upstream, and this saver before ADR-0096, stored it in the checkpoints only."""
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        await _put(upstream, "01", _LONG, "1", new=True)
    assert await ours.aget_tuple(config("t")) is not None

    await _put(ours, "02", _LONG, "1", new=False, parent="01")
    await _put(ours, "03", _OTHER, "2", new=True, parent="02")
    await _put(ours, "04", _OTHER, "2", new=False, parent="03")

    assert await _kept_in(db) == ["01", "02"]
    assert await _stored(db) == ["2"]
    await _read_everywhere(ours, {"01": _LONG, "02": _LONG, "03": _OTHER, "04": _OTHER})


async def test_a_saver_that_has_not_read_the_text_keeps_it_in_the_checkpoint(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        await _put(another, "02", _LONG, "1", new=False, parent="01")
        assert await _kept_in(db) == ["02"]

        await another.aget_tuple(config("t"))  # it finds the text in both places
        await _put(another, "03", _LONG, "1", new=False, parent="02")

    assert await _kept_in(db) == ["02"]
    await _read_everywhere(ours, dict.fromkeys(["01", "02", "03"], _LONG))


async def test_a_run_from_an_older_checkpoint_keeps_that_ones_text(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    await _put(ours, "02", _OTHER, "2", new=True, parent="01")
    await _put(ours, "03", _LONG, "1", new=False, parent="01")

    await _read_everywhere(ours, {"01": _LONG, "02": _OTHER, "03": _LONG})
    assert await _kept_in(db) == ["03"]  # the saver knew of the later text only


async def test_a_text_whose_base_left_the_cache_is_kept_in_the_checkpoint(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, base_cache_bytes=len(_LONG) + 100
    ) as saver:
        await _put(saver, "01", _LONG, "1", new=True)
        await _put(saver, "01", _LONG, "1", new=True, thread="another")
        await _put(saver, "02", _LONG, "1", new=False, parent="01")

        assert await _kept_in(db) == ["02"]
        await _read_everywhere(saver, {"01": _LONG, "02": _LONG})


# ── a text changed under its old version ──────────────────────────────────────


@pytest.mark.parametrize("text", [_OTHER, "short", None], ids=["long", "short", "none"])
@pytest.mark.parametrize("new", [False, True], ids=["unnamed", "named-as-new"])
async def test_a_text_changed_in_a_checkpoint_that_was_read_needs_a_new_version(
    db: str, ours: AsyncOpenPostgresCheckpointer, text: str | None, *, new: bool
) -> None:
    """Readers take the text stored for that version, so the change would be lost."""
    await _put(ours, "01", _LONG, "1", new=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        await another.aget_tuple(config("t"))
        for saver in (ours, another):
            with pytest.raises(CheckpointerError, match="its version is still '1'"):
                await _put(saver, "02", text, "1", new=new, parent="01")

        await _put(another, "02", text, "2", new=True, parent="01")

    await _read_everywhere(ours, {"01": _LONG, "02": text})


async def test_a_change_the_saver_cannot_notice_is_lost_as_in_a_list(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """Not wanted, but the same for every reader, upstream after ``rehydrate`` included."""
    await _put(ours, "01", _LONG, "1", new=True)
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as another:
        await _put(another, "02", _OTHER, "1", new=False, parent="01")

    await _read_everywhere(ours, {"01": _LONG, "02": _LONG})
    await rehydrate(db)
    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        got = await upstream.aget_tuple(config("t"))
    assert got is not None
    assert got.checkpoint["channel_values"] == {"x": _LONG}


# ── the rest of the library ───────────────────────────────────────────────────


async def test_upstream_reads_it_after_rehydrate(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    await _put(ours, "02", _LONG + "more", "2", new=True, parent="01")
    await _put(ours, "03", _LONG + "more", "2", new=False, parent="02")

    await rehydrate(db)

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        listed = [t async for t in upstream.alist(config("t"))]
    texts = [t.checkpoint["channel_values"]["x"] for t in listed]
    assert texts == [_LONG + "more", _LONG + "more", _LONG]


async def test_the_saver_keeps_it_in_the_checkpoint_after_rehydrate(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    await rehydrate(db)

    await _put(ours, "02", _LONG + "more", "2", new=True, parent="01")
    await _put(ours, "03", _LONG + "more", "2", new=False, parent="02")

    async with AsyncPostgresSaver.from_conn_string(db) as upstream:
        listed = [t async for t in upstream.alist(config("t"))]
    texts = [t.checkpoint["channel_values"]["x"] for t in listed]
    assert texts == [_LONG + "more", _LONG + "more", _LONG]


async def test_a_prune_and_a_fork_keep_it(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "01", _LONG, "1", new=True)
    await _put(ours, "02", _LONG, "1", new=False, parent="01")

    await ours.aprune(["t"], strategy="keep_latest")
    await afork_thread(ours, "t", "fork", checkpoint_id="02")

    await _read_everywhere(ours, {"02": _LONG})
    forked = await ours.aget_tuple(config("fork"))
    assert forked is not None
    assert forked.checkpoint["channel_values"] == {"x": _LONG}
    assert await _kept_in(db, "fork") == []


def test_the_sync_saver_stores_it_once(db: str) -> None:
    with OpenPostgresCheckpointer.from_conn_string(db) as saver:
        first = new_checkpoint("01", {"x": _LONG}, {"x": "1"})
        after = saver.put(config("t"), first, META, {"x": "1"})
        saver.put(after, new_checkpoint("02", {"x": _LONG}, {"x": "1"}), META, {})

        listed = list(saver.list(config("t")))

    assert [t.checkpoint["channel_values"] for t in listed] == [{"x": _LONG}] * 2
