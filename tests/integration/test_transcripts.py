"""Transcripts, the messages of langgraph's beta ``TranscriptChannel`` (ADR-0067).

The rules are upstream's own cases, ``tests/fixtures/transcript_cases.json``, copied from
``langgraph-checkpoint-conformance`` 0.0.3. They run on every langgraph-checkpoint: before
4.4.0, which has no transcript types, on the saver's stand-ins for them. The tests that
drive a real graph need ``TranscriptChannel`` and are skipped without it.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.base.id import uuid6
from psycopg import AsyncConnection, sql
from psycopg.errors import ForeignKeyViolation

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    ThreadConflictError,
    _sql,
    _transcripts,
    ext,
)
from open_postgres_checkpointer._transcripts import (
    Entry,
    Ref,
    TranscriptConflictError,
    Write,
)
from open_postgres_checkpointer.rehydrate import rehydrate

from ._lifecycle import backdate, execute, fetch, paused_before
from ._sync import AsAsync
from .conftest import counted_saver

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from langchain_core.runnables import RunnableConfig

pytestmark = pytest.mark.integration

CASES: list[dict[str, Any]] = json.loads(
    (Path(__file__).parents[1] / "fixtures" / "transcript_cases.json").read_text()
)
_TABLES = (
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
    "opc_thread_head",
    "opc_transcript",
    "opc_transcript_entry",
    "opc_transcript_ref",
)


@pytest.fixture(params=["async", "sync"])
async def either(db: str, request: Any) -> AsyncIterator[Any]:
    """Our async saver, then our sync one behind the async interface."""
    if request.param == "async":
        async with AsyncOpenPostgresCheckpointer.from_conn_string(db) as saver:
            yield saver
    else:
        with OpenPostgresCheckpointer.from_conn_string(db) as saver:
            yield AsAsync(saver)


async def _dump(
    uri: str, thread: str | None = None
) -> dict[str, list[tuple[Any, ...]]]:
    """Every row of every table, or of one thread, to compare whole states."""
    out: dict[str, list[tuple[Any, ...]]] = {}
    for table in _TABLES:
        out[table] = await fetch(
            uri,
            sql.SQL(
                """SELECT (to_jsonb(t) - 'thread_id')::text, thread_id FROM {} t
                   WHERE %(thread)s::text IS NULL OR thread_id = %(thread)s ORDER BY 1, 2"""
            ).format(sql.Identifier(table)),
            {"thread": thread},
        )
    return out


# ───────────────────────────── upstream's rules, case by case ─────────────────────────────


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["name"])
async def test_upstreams_transcript_case(db: str, either: Any, case: Any) -> None:
    """Each step has upstream's outcome, and a refused put leaves every table as it was."""
    names: dict[tuple[str, str], str] = {}
    versions: dict[str, dict[str, int]] = {}

    def ident(kind: str, name: str) -> str:
        new = str(uuid6(clock_seq=-1) if kind == "checkpoint" else uuid.uuid4())
        return names.setdefault((kind, name), new)

    def config(at: dict[str, Any], parent: str | None = None) -> RunnableConfig:
        configurable = {
            "thread_id": ident("thread", at["thread"]),
            "checkpoint_ns": at.get("ns", ""),
        }
        if parent is not None:
            configurable["checkpoint_id"] = ident("checkpoint", parent)
        return {"configurable": configurable}

    for i, step in enumerate(case["steps"]):
        if "read" in step:
            read = step["read"]
            ref = Ref(ident("transcript", read["transcript"]), read["head"])
            if step["expect"] == "invalid":
                with pytest.raises(ValueError, match="entries are stored through"):
                    await either.aget_transcript(config=config(read), ref=ref)
                continue
            got = await either.aget_transcript(config=config(read), ref=ref)
            assert got.transcript_id == ref.transcript_id
            assert [e.value for e in got.entries] == step["expect"]
            assert [e.seq for e in got.entries] == list(range(1, ref.head + 1))
            if "expect_message_ids" in step:
                assert [e.message_id for e in got.entries] == step["expect_message_ids"]
            if "expect_later" in step:
                assert got.has_later_entries == step["expect_later"]
            continue
        put = step["put"]
        values: dict[str, Any] = {
            f"messages{n or ''}": Write(
                ident("transcript", w["transcript"]),
                w["base"],
                w["head"],
                [
                    Entry(e["seq"], e.get("message_id", e["text"]), e["text"])
                    for e in w["entries"]
                ],
                ident("transcript", w["parent"]) if "parent" in w else None,
                w.get("fork_seq"),
            )
            for n, w in enumerate(put["writes"])
        }
        new = {
            k: i + 1
            for k, w in zip(values, put["writes"], strict=True)
            if not w.get("carried")
        }
        before = versions.get(put.get("from", ""), {})
        versions[put["checkpoint"]] = {
            k: new.get(k, before.get(k, i + 1)) for k in values
        }
        checkpoint = empty_checkpoint()
        checkpoint["id"] = ident("checkpoint", put["checkpoint"])
        checkpoint["channel_values"] = values
        checkpoint["channel_versions"] = cast("Any", versions[put["checkpoint"]])
        call = either.aput(config(put, put.get("from")), checkpoint, {"step": i}, new)
        if (expect := step.get("expect")) is None:
            await call
            continue
        rows = await _dump(db)
        with pytest.raises(
            TranscriptConflictError if expect == "conflict" else ValueError
        ):
            await call
        assert await _dump(db) == rows


# ──────────────────────────────── a thread, put by put ────────────────────────────────


class Turn(NamedTuple):
    """One stored checkpoint and what its ``messages`` channel points at."""

    config: RunnableConfig
    ref: Any
    texts: list[str]


# what a database or role can default to
_ISOLATIONS = pytest.mark.parametrize(
    "isolation", [r"read\ committed", r"repeatable\ read"]
)


async def _put(
    saver: Any,
    thread: str,
    texts: Sequence[str],
    *,
    after: Turn | None = None,
    fork_at: int | None = None,
    ns: str = "",
    run_id: str | None = None,
) -> Turn:
    """Store a checkpoint whose list is ``after``'s with ``texts`` appended, or, with
    ``fork_at``, its first ``fork_at`` messages with ``texts`` after them. An ``after``
    with no ``ref`` starts a new transcript, sharing nothing."""
    base = 0 if after is None else len(after.texts)
    parent = None
    transcript = str(uuid.uuid4())
    if after is not None and fork_at is not None:
        base, parent = fork_at, after.ref.transcript_id
    elif after is not None and after.ref is not None:
        transcript = after.ref.transcript_id
    entries = [
        Entry(seq, f"id-{text}", text) for seq, text in enumerate(texts, base + 1)
    ]
    write = Write(transcript, base, base + len(texts), entries, parent, fork_at)
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"messages": write, "count": base}
    checkpoint["channel_versions"] = {"messages": uuid.uuid4().hex}
    config: RunnableConfig = (
        {"configurable": {"thread_id": thread, "checkpoint_ns": ns}}
        if after is None
        else after.config
    )
    stored = await saver.aput(
        config,
        checkpoint,
        {} if run_id is None else {"run_id": run_id},
        checkpoint["channel_versions"],
    )
    kept = [] if after is None else after.texts[:base]
    return Turn(stored, Ref(write.transcript_id, write.head), [*kept, *texts])


async def _texts(saver: Any, turn: Turn, thread: str | None = None) -> list[str]:
    """The messages of ``turn``'s checkpoint, read as LangGraph does: the pointer from the
    checkpoint, then its transcript. ``thread`` reads a copy of it in another thread."""
    configurable = dict(turn.config.get("configurable", {}))
    if thread is not None:
        configurable["thread_id"] = thread
    config: RunnableConfig = {"configurable": configurable}
    got = await saver.aget_tuple(config)
    assert got is not None
    ref = got.checkpoint["channel_values"]["messages"]
    assert tuple(ref) == tuple(turn.ref)
    loaded = await saver.aget_transcript(config=config, ref=turn.ref)
    return [e.value for e in loaded.entries]


async def _held(uri: str, thread: str) -> list[str]:
    """Every message text the thread's transcripts still store, sorted."""
    rows = await fetch(
        uri,
        "SELECT message_id FROM opc_transcript_entry WHERE thread_id = %s",
        (thread,),
    )
    return sorted(message_id.removeprefix("id-") for (message_id,) in rows)


async def test_an_entry_is_stored_once_and_a_large_one_compressed(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    large = "word " * 1000
    turn = await _put(ours, "t", ["a", large])
    for i in range(5):
        turn = await _put(ours, "t", [f"b{i}"], after=turn)

    assert await _texts(ours, turn) == ["a", large, *(f"b{i}" for i in range(5))]
    rows = await fetch(
        db, "SELECT seq, type, length(blob) < 1000 FROM opc_transcript_entry ORDER BY 1"
    )
    assert rows == [
        (1, "msgpack", True),
        (2, "opc:zstd:msgpack", True),
        *((seq, "msgpack", True) for seq in range(3, 8)),
    ]
    # the channel's own value is only its pointer, never a patch
    assert await fetch(
        db, "SELECT DISTINCT type, length(blob) < 200 FROM checkpoint_blobs"
    ) == [("msgpack", True)]


async def test_a_put_without_a_transcript_is_one_statement_and_stores_none(
    db: str,
) -> None:
    async with counted_saver(db) as (saver, statements):
        checkpoint = empty_checkpoint()
        checkpoint["channel_values"] = {"messages": ["a"]}
        checkpoint["channel_versions"] = {"messages": "1"}
        await saver.aput(
            {"configurable": {"thread_id": "t", "checkpoint_ns": ""}},
            checkpoint,
            {},
            {"messages": "1"},
        )
        assert len(statements.rowcounts) == 1
    assert (await _dump(db))["opc_transcript"] == []


async def test_an_entry_that_grows_during_its_put_is_stored_as_it_was(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """LangGraph's serde returns a ``bytearray`` itself, not a copy."""
    live = bytearray(b"before")
    async with paused_before(db, _sql.PUT_SQL) as (writer, paused, go):
        putting = asyncio.create_task(_put(writer, "t", [cast("Any", live)]))
        await paused.wait()
        live += b" and after"
        go.set()
        turn = await putting
    assert await _texts(ours, turn) == [b"before"]


async def test_a_put_the_fence_refuses_stores_no_entry(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    first = await _put(ours, "t", ["a"])
    read = await ours.aget_tuple(first.config)
    assert read is not None
    loser = first._replace(config=read.config)
    await _put(ours, "t", ["winner"], after=first, fork_at=1)
    rows = await _dump(db)

    with pytest.raises(ThreadConflictError):
        await _put(ours, "t", ["loser"], after=loser)
    assert await _dump(db) == rows


@_ISOLATIONS
async def test_two_puts_appending_at_once_conflict_and_the_second_stores_nothing(
    db: str, isolation: str
) -> None:
    options = {"options": f"-c default_transaction_isolation={isolation}"}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, conn_kwargs=options
    ) as saver:
        first = await _put(saver, "t", ["a"])
        outcomes = await asyncio.gather(
            *(_put(saver, "t", [text], after=first) for text in ("b", "c", "d")),
            return_exceptions=True,
        )
    won = [o for o in outcomes if isinstance(o, Turn)]
    assert len(won) == 1
    assert all(isinstance(o, (Turn, TranscriptConflictError)) for o in outcomes)
    assert await _held(db, "t") == sorted(won[0].texts)


async def test_full_copies_mode_refuses_a_transcript(
    db: str, ours_full: AsyncOpenPostgresCheckpointer
) -> None:
    """In that mode every row must be one upstream's saver reads."""
    rows = await _dump(db)
    with pytest.raises(CheckpointerError, match="full-copies mode"):
        await _put(ours_full, "t", ["a"])
    assert await _dump(db) == rows


# ───────────────────────────────────── lifecycle ─────────────────────────────────────


@pytest.mark.parametrize("how", ["delete", "sweep"])
async def test_deleting_a_thread_deletes_its_transcripts_and_no_others(
    db: str, either: Any, how: str
) -> None:
    turn = await _put(either, "t", ["a", "b"])
    await _put(either, "t", ["edited"], after=turn, fork_at=1)
    other = await _put(either, "other", ["x"])
    if how == "delete":
        await either.adelete_thread("t")
    else:
        await backdate(db, "t")
        if isinstance(either, AsAsync):
            report = await asyncio.to_thread(
                either.saver.sweep_expired, timedelta(hours=1)
            )
        else:
            report = await either.asweep_expired(timedelta(hours=1))
        assert report.swept == 1
    assert not any((await _dump(db, "t")).values())
    assert await _texts(either, other) == ["x"]


@pytest.mark.parametrize("by_age", [False, True], ids=["keep_latest", "by_age"])
async def test_prune_deletes_a_transcript_only_once_nothing_reads_it(
    db: str, either: Any, by_age: bool
) -> None:
    old = await _put(either, "t", ["a", "b", "c"])
    fork = await _put(either, "t", ["B"], after=old, fork_at=1)
    side = await _put(either, "t", ["side"], after=old, fork_at=0)
    latest = await _put(either, "t", ["d"], after=fork)
    sub = await _put(either, "t", ["in a subgraph"], ns="child")

    if not by_age:
        await either.aprune(["t"])
    elif isinstance(either, AsAsync):
        await asyncio.to_thread(ext.prune_older_than, either.saver, ["t"], timedelta(0))
    else:
        await ext.aprune_older_than(either, ["t"], timedelta(0))

    # `fork`'s transcript is read, and through it the start of `old`'s; `side`'s is not
    assert await _texts(either, latest) == ["a", "B", "d"]
    assert await _texts(either, sub) == ["in a subgraph"]
    held = await _held(db, "t")
    assert "side" not in held
    assert set(latest.texts) <= set(held)
    assert await fetch(
        db,
        """SELECT count(*) FROM opc_transcript_ref
           WHERE thread_id = 't' AND transcript_id = %s""",
        (side.ref.transcript_id,),
    ) == [(0,)]
    # the thread goes on from what is left
    assert await _texts(either, await _put(either, "t", ["e"], after=latest)) == [
        "a",
        "B",
        "d",
        "e",
    ]


async def test_delete_for_runs_deletes_what_only_that_run_wrote(
    db: str, either: Any
) -> None:
    kept = await _put(either, "t", ["a"], run_id="r1")
    await _put(either, "t", ["secret"], after=kept, fork_at=1, run_id="r2")
    latest = await _put(either, "t", ["b"], after=kept, run_id="r3")
    await either.adelete_for_runs(["r2"])
    assert await _held(db, "t") == ["a", "b"]
    assert await _texts(either, latest) == ["a", "b"]


async def test_a_put_racing_a_prune_of_its_transcript_fails_whole(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """It goes on from a checkpoint being deleted, which no saver supports; it must fail,
    not leave a pointer whose messages are gone."""
    old = await _put(ours, "t", ["a"])
    latest = await _put(ours, "t", ["b"], after=old._replace(ref=None, texts=[]))
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, paused, go):
        pruning = asyncio.create_task(pruner.aprune(["t"]))
        await paused.wait()
        late = await _put(ours, "t", ["late"], after=old)
        go.set()
        with pytest.raises(ForeignKeyViolation):
            await pruning
    assert await _texts(ours, late) == ["a", "late"]
    assert await _texts(ours, latest) == ["b"]


async def _pointers_without_a_value(uri: str) -> int:
    ((n,),) = await fetch(
        uri,
        """SELECT count(*) FROM opc_transcript_ref r WHERE NOT EXISTS (
               SELECT 1 FROM checkpoint_blobs b
               WHERE b.thread_id = r.thread_id AND b.checkpoint_ns = r.checkpoint_ns
                 AND b.channel = r.channel AND b.version = r.version)""",
    )
    return n


@pytest.mark.parametrize("undone", ["appended", "edited"])
async def test_a_rewind_deletes_the_messages_of_what_it_undoes(
    db: str, either: Any, undone: str
) -> None:
    first = await _put(either, "t", ["a", "b"])
    sub = await _put(either, "t", ["in a subgraph"], ns="child")
    target = await _put(either, "t", ["c"], after=first, fork_at=1)
    before = await _dump(db, "t")

    # after it: a longer list or an edit, and a turn on that
    late = await _put(
        either, "t", ["d"], after=target, fork_at=1 if undone == "edited" else None
    )
    await _put(either, "t", ["e"], after=late)
    await _put(either, "t", ["in a later call"], after=sub)
    if isinstance(either, AsAsync):
        await asyncio.to_thread(ext.rewind_thread, either.saver, target.config)
    else:
        await ext.arewind_thread(either, target.config)

    after = await _dump(db, "t")
    for table in ("opc_transcript", "opc_transcript_entry", "opc_transcript_ref"):
        assert after[table] == before[table]
    assert await _texts(either, target) == ["a", "c"]
    assert await _texts(either, sub) == ["in a subgraph"]
    again = await _put(either, "t", ["f"], after=target)
    assert await _texts(either, again) == ["a", "c", "f"]


async def test_a_rewind_waits_for_a_put_under_way_and_undoes_it_too(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """A subgraph's put is not fenced: one that read the thread before the rewind and wrote
    after it would append to messages the rewind deleted."""
    target = await _put(ours, "t", ["root"])
    sub = await _put(ours, "t", ["a"], ns="child")
    target = await _put(ours, "t", ["root 2"], after=target)
    sub = await _put(ours, "t", ["b"], after=sub)

    async with paused_before(db, _sql.PUT_SQL) as (writer, paused, go):
        putting = asyncio.create_task(_put(writer, "t", ["c"], after=sub))
        await paused.wait()
        rewinding = asyncio.create_task(ext.arewind_thread(ours, target.config))
        done, _ = await asyncio.wait({rewinding}, timeout=1)
        assert not done
        go.set()
        await putting
        await rewinding
    assert await _held(db, "t") == ["a", "root", "root 2"]
    assert await _pointers_without_a_value(db) == 0


async def test_a_copy_holds_what_its_checkpoints_read(db: str, either: Any) -> None:
    first = await _put(either, "t", ["a", "b", "c"])
    fork = await _put(either, "t", ["B"], after=first, fork_at=1)
    latest = await _put(either, "t", ["d"], after=fork)
    source = await _dump(db, "t")

    await either.acopy_thread("t", "copy")

    assert await _dump(db, "t") == source
    copied = await _dump(db, "copy")
    for table in ("opc_transcript", "opc_transcript_entry", "opc_transcript_ref"):
        assert [row for row, _ in copied[table]] == [row for row, _ in source[table]]
    await either.adelete_thread("t")
    for turn in (first, fork, latest):
        assert await _texts(either, turn, "copy") == turn.texts


@pytest.mark.parametrize("include_history", [True, False])
async def test_a_fork_holds_only_what_its_checkpoints_read(
    db: str, ours: AsyncOpenPostgresCheckpointer, include_history: bool
) -> None:
    first = await _put(ours, "t", ["a", "b", "c"])
    fork = await _put(ours, "t", ["B"], after=first, fork_at=1)
    await _put(ours, "t", ["after the fork point"], after=fork)
    await _put(ours, "t", ["another branch"], after=first, fork_at=0)

    await ext.afork_thread(
        ours,
        "t",
        "f",
        checkpoint_id=fork.config.get("configurable", {})["checkpoint_id"],
        include_history=include_history,
    )

    assert await _texts(ours, fork, "f") == ["a", "B"]
    # without history, of the first transcript only what the fork shares with it
    assert await _held(db, "f") == (
        ["B", "a", "b", "c"] if include_history else ["B", "a"]
    )
    config = dict(fork.config.get("configurable", {}), thread_id="f")
    on = await _put(
        ours, "f", ["next"], after=fork._replace(config={"configurable": config})
    )
    assert await _texts(ours, on) == ["a", "B", "next"]


async def test_an_export_refuses_a_thread_with_a_transcript(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    await _put(ours, "t", ["a"])
    with pytest.raises(CheckpointerError, match="nothing was exported"):
        await ext.aexport_thread(ours, "t")
    with pytest.raises(CheckpointerError, match="nothing was exported"):
        await anext(ext.aexport_thread_stream(ours, "t"))


async def test_archiving_stops_before_it_deletes_a_thread_with_a_transcript(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    turn = await _put(ours, "t", ["a"])
    await backdate(db, "t")
    discarded: list[str] = []

    async def write(_thread_id: str, chunks: AsyncIterator[bytes]) -> None:
        async for _ in chunks:
            pass

    async def discard(thread_id: str) -> None:
        discarded.append(thread_id)

    with pytest.raises(CheckpointerError, match="nothing was exported"):
        await ext.aarchive_expired(ours, timedelta(hours=1), write, discard=discard)
    assert await _texts(ours, turn) == ["a"]


async def test_rehydrate_refuses_a_transcript_before_it_changes_anything(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    turn = await _put(ours, "t", ["a"])
    with pytest.raises(CheckpointerError, match="the first is 't'"):
        await rehydrate(db)
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(0,)]
    turn = await _put(ours, "t", ["b"], after=turn)  # still served

    await ours.adelete_thread("t")
    await rehydrate(db)
    with pytest.raises(CheckpointerError, match="rehydrate has run"):
        await _put(ours, "t", ["a"])


async def test_rehydrate_leaves_a_switch_that_was_already_on(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "t", ["a"])
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    switch = await fetch(db, "SELECT * FROM opc_patching_off")
    with pytest.raises(CheckpointerError, match="nothing was changed"):
        await rehydrate(db)
    assert await fetch(db, "SELECT * FROM opc_patching_off") == switch


async def test_rehydrate_refused_by_a_put_under_way_changes_nothing(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The database's first transcript commits after rehydrate looked for one."""
    async with paused_before(db, _transcripts._INSERT_SQL) as (writer, paused, go):
        putting = asyncio.create_task(_put(writer, "t", ["a"]))
        await paused.wait()
        rehydrating = asyncio.create_task(rehydrate(db))
        done, _ = await asyncio.wait({rehydrating}, timeout=1)
        assert not done
        go.set()
        turn = await putting
        with pytest.raises(CheckpointerError, match="hold a TranscriptChannel"):
            await rehydrating
    assert await fetch(db, "SELECT count(*) FROM opc_patching_off") == [(0,)]
    assert await _texts(ours, await _put(ours, "t", ["b"], after=turn)) == ["a", "b"]


@_ISOLATIONS
async def test_a_put_that_meets_rehydrate_setting_its_switch_stores_nothing(
    db: str, isolation: str
) -> None:
    options = {"options": f"-c default_transaction_isolation={isolation}"}
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(
            db, conn_kwargs=options
        ) as saver,
        await AsyncConnection.connect(db) as rehydrating,
    ):
        # as rehydrate does: look for a transcript and set the switch, under this lock
        await rehydrating.execute(_sql.TRANSCRIPTS_LOCK_SQL)
        putting = asyncio.create_task(_put(saver, "t", ["a"]))
        done, _ = await asyncio.wait({putting}, timeout=1)
        assert not done
        await rehydrating.execute(_sql.PATCHING_OFF_SQL)
        await rehydrating.commit()
        with pytest.raises(CheckpointerError, match="full-copies mode"):
            await putting
    assert not any((await _dump(db, "t")).values())


async def test_messages_an_older_saver_left_behind_stop_rehydrate_until_deleted(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    await _put(ours, "t", ["a"])
    # an older saver's delete, which does not know the transcript tables
    for table in ("checkpoints", "checkpoint_blobs", "opc_thread_head"):
        await execute(db, sql.SQL("DELETE FROM {}").format(sql.Identifier(table)))
    with pytest.raises(CheckpointerError, match="the first is 't'"):
        await rehydrate(db)
    await ours.adelete_thread("t")
    await rehydrate(db)


async def test_a_running_saver_refuses_a_transcript_once_patching_is_off(
    db: str, ours: AsyncOpenPostgresCheckpointer
) -> None:
    """The saver learns of the switch from the put it refuses."""
    turn = await _put(ours, "t", ["a"])
    await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    rows = await _dump(db)
    with pytest.raises(CheckpointerError, match="full-copies mode"):
        await _put(ours, "t", ["b"], after=turn)
    assert await _dump(db) == rows
    assert await _texts(ours, turn) == ["a"]
