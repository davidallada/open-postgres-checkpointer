"""``ext.aprune_older_than`` (ADR-0068): what an age cut keeps, and that everything kept still
works.

The oracle, :func:`_must_keep`, is computed from the operation's definition over what the
saver reads back, never from its SQL or its policy. Checkpoints are aged by moving their
``ts`` back; their ids stay as LangGraph made them, so the ids say nothing about age.
"""

from __future__ import annotations

import asyncio
import random
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
from langchain_core.messages import AIMessage
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
from psycopg.errors import ForeignKeyViolation, SerializationFailure

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
    _sql,
)
from open_postgres_checkpointer.ext import aprune_older_than, prune_older_than

from ._lifecycle import (
    HandBuiltThread,
    big_graph,
    blobs,
    config,
    execute,
    fetch,
    messages,
    paused_before,
    read_back,
    run_turns,
    user_message,
)
from .conftest import (
    UpstreamWrittenDb,
    _Chat,
    _chat_graph,
    _DeltaChat,
    _subgraph_graph,
    counted_saver,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

pytestmark = pytest.mark.integration

_Key = tuple[str, str]  # (checkpoint_ns, checkpoint_id)
_MONTH = timedelta(days=30)


def _own_history_graph(schema: type[Any]) -> Any:
    """A parent whose subgraph keeps one history per thread (``checkpointer=True``)."""
    g: Any = StateGraph(_Chat)
    g.add_node("child", _chat_graph(schema).compile(checkpointer=True))
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


async def _ask(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    first = interrupt("first?")
    return {"messages": [AIMessage(content=f"got {first}")]}


async def _ask_again(state: dict[str, Any]) -> dict[str, list[AIMessage]]:
    second = interrupt("second?")
    return {"messages": [AIMessage(content=f"got {second}")]}


def _paused_call_graph() -> Any:
    """A subgraph that stops twice, so one call has checkpoints from before and after a
    resume."""
    sub: Any = StateGraph(_Chat)
    sub.add_node("ask", _ask)
    sub.add_node("again", _ask_again)
    sub.add_edge(START, "ask")
    sub.add_edge("ask", "again")
    sub.add_edge("again", END)
    g: Any = StateGraph(_Chat)
    g.add_node("child", sub.compile())
    g.add_edge(START, "child")
    g.add_edge("child", END)
    return g


_GRAPHS: dict[str, Any] = {
    "plain": big_graph(delta=False),
    "delta": big_graph(),
    "calls": _subgraph_graph(),
    "own-history": _own_history_graph(_Chat),
    "own-delta-history": _own_history_graph(_DeltaChat),
}


async def _age(uri: str, thread: str, keys: Iterable[_Key], days: int = 40) -> None:
    """Move the ``ts`` of the checkpoints ``keys`` back by ``days``."""
    pairs = list(keys)
    await execute(
        uri,
        """UPDATE checkpoints c SET checkpoint = jsonb_set(c.checkpoint, '{ts}', to_jsonb(
               to_char(((c.checkpoint ->> 'ts')::timestamptz - make_interval(days => %s))
                       AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US') || '+00:00'))
           FROM unnest(%s::text[], %s::text[]) k(ns, id)
           WHERE c.thread_id = %s AND c.checkpoint_ns = k.ns AND c.checkpoint_id = k.id""",
        (days, [ns for ns, _ in pairs], [i for _, i in pairs], thread),
    )


def _must_keep(before: dict[_Key, Any], old: set[_Key], keep_last: int) -> set[_Key]:
    """What must survive, from the definition. Not listed here: a ``DeltaChannel`` history's
    ancestors, which :func:`_assert_pruned` accounts for one by one."""
    names = {ns for ns, _ in before}
    newest = {
        ns: sorted((k for k in before if k[0] == ns), reverse=True) for ns in names
    }
    keep = {k for k in before if k not in old}
    for keys in newest.values():
        keep |= set(keys[:keep_last])
    call_root = {
        ns: ("", before[keys[0]][1]["parents"][""])
        for ns, keys in newest.items()
        if ":" in ns
    }
    # the root checkpoint of a call that has a checkpoint too young to delete
    keep |= {
        root
        for ns, root in call_root.items()
        if root in before and any(k not in old for k in newest[ns])
    }
    # what a run from each kept root checkpoint loads for a subgraph with its own history
    for ns in names - {""} - set(call_root):
        for _, root_id in [k for k in keep if k[0] == ""]:
            keep |= set([k for k in newest[ns] if k[1] < root_id][:1])
    # a call goes with its root checkpoint
    return {
        k
        for k in keep
        if k[0] not in call_root
        or call_root[k[0]] in keep
        or call_root[k[0]] not in before
    }


async def _parents(uri: str, thread: str) -> dict[_Key, _Key | None]:
    rows = await fetch(
        uri,
        """SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id FROM checkpoints
           WHERE thread_id = %s""",
        (thread,),
    )
    return {(ns, i): (ns, p) if p is not None else None for ns, i, p in rows}


async def _assert_no_orphans(uri: str, thread: str) -> None:
    """No parent, write, stored value or patch row is left that nothing kept uses."""
    parents = await _parents(uri, thread)
    assert {p for p in parents.values() if p is not None} <= parents.keys()
    writes = await fetch(
        uri,
        "SELECT DISTINCT checkpoint_ns, checkpoint_id FROM checkpoint_writes"
        " WHERE thread_id = %s",
        (thread,),
    )
    assert set(writes) <= parents.keys()
    named = {
        (ns, ch, v)
        for ns, ch, v in await fetch(
            uri,
            """SELECT c.checkpoint_ns, v.key, v.value FROM checkpoints c,
                      jsonb_each_text(c.checkpoint -> 'channel_versions') v
               WHERE c.thread_id = %s""",
            (thread,),
        )
    }
    stored, bases = await blobs(uri, thread)
    used = named | {(ns, ch, base) for (ns, ch, _), base in bases.items()}
    assert stored <= used
    patches = await fetch(
        uri,
        "SELECT checkpoint_ns, channel, version, base_version FROM opc_blob_patch"
        " WHERE thread_id = %s",
        (thread,),
    )
    for ns, ch, version, base in patches:
        assert (ns, ch, version) in named
        assert (ns, ch, base) in stored


async def _assert_pruned(
    saver: AsyncOpenPostgresCheckpointer,
    uri: str,
    thread: str,
    old: set[_Key],
    keep_last: int = 1,
) -> tuple[dict[_Key, Any], dict[_Key, Any]]:
    """Prune ``thread`` at a month and check the result against the oracle. Returns what it
    read back before and after."""
    before = await read_back(saver, thread)
    parents = await _parents(uri, thread)
    must_keep = _must_keep(before, old, keep_last)

    deleted = await aprune_older_than(saver, [thread], _MONTH, keep_last=keep_last)

    after = await read_back(saver, thread)
    assert deleted == len(before) - len(after)
    assert before.keys() - after.keys() <= old
    # each kept one reads back the same, DeltaChannel history and pending writes included
    assert {k: after.get(k) for k in must_keep} == {k: before[k] for k in must_keep}
    # any other left is an ancestor of a kept one whose history has a DeltaChannel
    ancestors: set[_Key] = set()
    for key in must_keep:
        if "counters_since_delta_snapshot" in before[key][1]:
            at = parents[key]
            while at is not None and at not in ancestors:
                ancestors.add(at)
                at = parents.get(at)
    assert after.keys() - must_keep <= ancestors
    assert {k: v[0] for k, v in after.items()} == {k: before[k][0] for k in after}
    await _assert_no_orphans(uri, thread)
    # and once more changes nothing
    assert await aprune_older_than(saver, [thread], _MONTH, keep_last=keep_last) == 0
    return before, after


@pytest.mark.parametrize("kind", _GRAPHS)
@pytest.mark.parametrize("seed", range(4))
async def test_a_random_cut_keeps_what_it_must_and_the_thread_runs_on(
    saver: AsyncOpenPostgresCheckpointer, db: str, kind: str, seed: int
) -> None:
    """Each seed cuts at a random checkpoint, forks included, then runs the pruned thread and
    an unpruned copy from the head and from every kept root checkpoint: same answers."""
    rng = random.Random(seed)
    app = _GRAPHS[kind].compile(checkpointer=saver)
    await run_turns(app, "t", 5, run_id="run")
    roots = sorted(i for ns, i in await read_back(saver, "t") if ns == "")
    await app.ainvoke(user_message("fork"), config("t", rng.choice(roots)))
    keys = sorted(await read_back(saver, "t"), key=lambda k: k[1])
    old = set(keys[: rng.randint(len(keys) // 3, len(keys) - 1)])
    await _age(db, "t", old)
    await saver.acopy_thread("t", "whole")

    before, after = await _assert_pruned(saver, db, "t", old, rng.randint(1, 3))

    # a DeltaChannel's chain can reach back to the thread's start this early
    assert len(after) < len(before) or kind == "delta"
    kept_roots = sorted(
        i for ns, i in _must_keep(before, old, 1) if ns == "" and (ns, i) in after
    )

    def said(state: dict[str, Any]) -> list[Any]:
        return [(m.type, m.content) for m in state["messages"]]

    for at in (*kept_roots, None):
        states = [
            await app.ainvoke(user_message("next"), config(thread, at))
            for thread in ("t", "whole")
        ]
        assert said(states[0]) == said(states[1]), at


async def test_a_subgraph_with_its_own_history_replays_from_the_first_kept_root(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The cut falls between two turns. A run from the third turn's first checkpoint needs
    the subgraph's state from the second turn, which is old and not among its latest."""
    app = _own_history_graph(_Chat).compile(checkpointer=ours)
    await run_turns(app, "t", 4, run_id="run")
    before = await read_back(ours, "t")
    first_kept = min(
        k for k, v in before.items() if k[0] == "" and v[1]["run_id"] == "run-2"
    )
    old = {k for k in before if k[1] < first_kept[1]}
    await _age(db, "t", old)
    # the subgraph's state that run loads
    needed = max(k for k in before if k[0] == "child" and k[1] < first_kept[1])
    assert needed in old

    _, after = await _assert_pruned(ours, db, "t", old)
    assert after.keys() == (before.keys() - old) | {needed}


async def test_a_call_resumed_after_a_long_wait_keeps_its_root_checkpoint(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """A run waits for an answer longer than the age. The call's checkpoints stored since the
    answer are recent; without its root checkpoint the prune would drop them, and the second
    answer would have no call to go to."""
    app = _paused_call_graph().compile(checkpointer=ours)
    await run_turns(app, "t", 1)
    old = set(await read_back(ours, "t"))
    await _age(db, "t", old)
    await app.ainvoke(Command(resume="one"), config("t"))
    # an update makes a newer root checkpoint, so the call's own is no longer the latest
    (call_root,) = {
        v[1]["parents"][""] for (ns, _), v in (await read_back(ours, "t")).items() if ns
    }
    await app.aupdate_state(config("t"), {"messages": []}, as_node="child")

    before, after = await _assert_pruned(ours, db, "t", old)

    assert ("", call_root) in old
    assert ("", call_root) in after
    recent_in_call = {k for k in before if k[0] and k not in old}
    assert recent_in_call
    assert recent_in_call <= after.keys()
    done = await app.ainvoke(Command(resume="two"), config("t", call_root))
    assert [m.content for m in done["messages"]][-2:] == ["got one", "got two"]


async def test_a_daily_thread_does_not_keep_each_runs_last_checkpoint(
    saver: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph(delta=False).compile(checkpointer=saver)
    await run_turns(app, "t", 6, run_id="run")
    before = await read_back(saver, "t")
    old = {k for k, v in before.items() if v[1]["run_id"] not in ("run-4", "run-5")}
    await _age(db, "t", old)

    _, after = await _assert_pruned(saver, db, "t", old)

    assert saver._base_cache.held == 0  # its bases may be gone, as after `aprune`
    assert {v[1]["run_id"] for v in after.values()} == {"run-4", "run-5"}


async def test_an_old_thread_keeps_its_latest_state_and_a_young_one_sends_one_statement(
    db: str,
) -> None:
    async with counted_saver(db) as (saver, statements):
        app = _GRAPHS["delta"].compile(checkpointer=saver)
        await run_turns(app, "old", 12)
        await run_turns(app, "young", 4)
        old = set(await read_back(saver, "old"))
        await _age(db, "old", old)
        state = (await app.aget_state(config("old"))).values
        before, after = await _assert_pruned(saver, db, "old", old)
        assert len(after) < len(before) // 2
        assert (await app.aget_state(config("old"))).values == state

        young = await read_back(saver, "young")
        statements.rowcounts.clear()
        assert await aprune_older_than(saver, ["young", "absent"], _MONTH) == 0
        assert statements.rowcounts == [0, 0]
        assert await read_back(saver, "young") == young


async def test_a_checkpoint_without_a_ts_is_kept(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t = await _chain(ours, 4)
    await _age(db, "t", t.versions)
    await execute(
        db,
        "UPDATE checkpoints SET checkpoint = checkpoint - 'ts' WHERE checkpoint_id = '01'",
    )
    assert await aprune_older_than(ours, ["t"], _MONTH) == 2
    assert (await _parents(db, "t")).keys() == {("", "01"), ("", "03")}


async def test_the_age_is_elapsed_time_in_a_zone_that_changed_its_clocks(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """Counted back in calendar days across a change to summer time, the cut comes an hour
    too late and takes a checkpoint younger than the age. One hemisphere or the other is in
    summer time on any date, so the database finds such a zone and a number of days."""
    ((zone, days),) = await fetch(
        db,
        """SELECT zone, d FROM unnest(ARRAY['Australia/Sydney', 'America/New_York']) zone,
                  generate_series(1, 366) d
           WHERE (now() AT TIME ZONE zone - make_interval(days => d)) AT TIME ZONE zone
                 = now() - make_interval(hours => 24 * d) + interval '1 hour'
           ORDER BY d LIMIT 1""",
        (),
    )
    await _chain(ours, 3)
    for checkpoint_id, minutes in (("00", 30), ("01", -30)):  # older, younger
        await execute(
            db,
            """UPDATE checkpoints SET checkpoint = jsonb_set(checkpoint, '{ts}', to_jsonb(
                   now() - make_interval(hours => 24 * %s, mins => %s)))
               WHERE checkpoint_id = %s""",
            (days, minutes, checkpoint_id),
        )
    uri = f"{db} options='-c TimeZone={zone}'"
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        (row,) = await saver._fetch("SELECT current_setting('TimeZone') AS zone", {})
        assert row["zone"] == zone
        await aprune_older_than(saver, ["t"], timedelta(days=days))
    assert (await _parents(db, "t")).keys() == {("", "01"), ("", "02")}


async def test_the_longest_age_deletes_nothing(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t = await _chain(ours, 3)
    await _age(db, "t", t.versions)
    assert await aprune_older_than(ours, ["t"], timedelta.max) == 0


@pytest.mark.parametrize("keep_last", [1, 3])
async def test_threads_upstream_wrote(
    upstream_written_db: UpstreamWrittenDb, keep_last: int
) -> None:
    """Every thread upstream wrote, the corpus included, cut in the middle of its ids."""
    uri = upstream_written_db.uri
    async with AsyncOpenPostgresCheckpointer.from_conn_string(uri) as saver:
        await saver.setup()
        threads = sorted({t for t, _, _ in upstream_written_db.checkpoints})
        total = 0
        for thread in threads:
            before = await read_back(saver, thread)
            keys = sorted(before, key=lambda k: k[1])
            old = set(keys[: len(keys) * 2 // 3])
            await _age(uri, thread, old)
            # the corpus was written long ago: its other checkpoints move ahead of any cut
            await _age(uri, thread, before.keys() - old, days=-3650)
            before = await read_back(saver, thread)
            must_keep = _must_keep(before, old, keep_last)

            total += await aprune_older_than(
                saver, [thread], _MONTH, keep_last=keep_last
            )

            after = await read_back(saver, thread)
            assert before.keys() - after.keys() <= old, thread
            assert {k: after.get(k) for k in must_keep} == {
                k: before[k] for k in must_keep
            }, thread
        for thread, (builder, _) in upstream_written_db.states.items():
            state = await builder.compile(checkpointer=saver).aget_state(config(thread))
            assert state.values == upstream_written_db.states[thread][1].values
    assert total > 20


async def test_prune_older_than_sync_parity(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    app = big_graph().compile(checkpointer=ours)
    await run_turns(app, "a", 12)
    keys = sorted(await read_back(ours, "a"))
    await _age(db, "a", keys[:-3])
    await ours.acopy_thread("a", "s")
    n = await aprune_older_than(ours, ["a"], _MONTH, keep_last=2)
    with OpenPostgresCheckpointer.from_conn_string(db) as sync:
        assert prune_older_than(sync, ["s"], _MONTH, keep_last=2) == n > 0
    assert await read_back(ours, "s") == await read_back(ours, "a")


# ── races ───────────────────────────────────────────────────────────────────────────


async def _chain(saver: AsyncOpenPostgresCheckpointer, n: int) -> HandBuiltThread:
    """Thread ``t``: ``n`` checkpoints in one chain, ids ``00``.. so the last is the latest."""
    t = HandBuiltThread(saver, "t")
    parent = None
    for i in range(n):
        parent = await t.put(20 + i, parent=parent, checkpoint_id=f"{i:02}")
    return t


async def _arrived(prune: asyncio.Task[int], arrived: asyncio.Event) -> None:
    """``prune`` is at its paused statement; one that ended first raises its error."""
    waiting = asyncio.create_task(arrived.wait())
    async with asyncio.timeout(30):  # a hang guard, not a latency claim
        await asyncio.wait([prune, waiting], return_when=asyncio.FIRST_COMPLETED)
    waiting.cancel()
    if prune.done():
        prune.result()
    assert arrived.is_set()


@pytest.mark.parametrize(
    "statement",
    [_sql.RETAIN_CHECKPOINTS_SQL, _sql.RETAIN_DELETE_SQL],
    ids=["before-the-snapshot", "before-the-delete"],
)
async def test_a_run_appending_during_the_prune_is_kept_and_reads_back(
    ours: AsyncOpenPostgresCheckpointer, db: str, statement: str
) -> None:
    """The old checkpoints are read before the snapshot, so one stored in between is new to
    the policy too; it is kept, with the base it is patched on."""
    t = await _chain(ours, 5)
    await _age(db, "t", t.versions)
    async with paused_before(db, statement) as (pruner, arrived, go):
        prune = asyncio.create_task(aprune_older_than(pruner, ["t"], _MONTH))
        await _arrived(prune, arrived)
        await t.put(25, parent="04", checkpoint_id="05")
        go.set()
        await prune
    after = await read_back(ours, "t")
    assert after["", "05"][0]["channel_values"] == {"m": messages(25)}
    assert after.keys() <= {("", "04"), ("", "05")}
    assert ("", "m", t.versions["", "05"]["m"]) in (await blobs(db, "t"))[1]
    await _assert_no_orphans(db, "t")


async def test_a_prune_that_loses_to_aprune_fails_whole_and_a_retry_succeeds(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    t = await _chain(ours, 5)
    await _age(db, "t", t.versions)
    async with paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go):
        prune = asyncio.create_task(aprune_older_than(pruner, ["t"], _MONTH))
        await _arrived(prune, arrived)
        await ours.aprune(["t"], keep_last=2)
        go.set()
        with pytest.raises(SerializationFailure):
            await prune
        assert (await _parents(db, "t")).keys() == {("", "03"), ("", "04")}
        assert await aprune_older_than(pruner, ["t"], _MONTH) == 1
    after = await read_back(ours, "t")
    assert {k: v[0]["channel_values"] for k, v in after.items()} == {
        ("", "04"): {"m": messages(24)}
    }
    await _assert_no_orphans(db, "t")


async def test_a_fork_patched_on_a_base_the_prune_deletes_fails_the_prune(
    ours: AsyncOpenPostgresCheckpointer, db: str
) -> None:
    """The fork commits a patch on the deleted checkpoint's full copy inside the prune's
    snapshot: the prune fails whole, the fork stands, and a retry keeps the fork's base."""
    t = HandBuiltThread(ours, "t")
    await t.put(20, checkpoint_id="00")
    ours._base_cache.clear()
    await t.put(1, checkpoint_id="01")  # shares no base with 00
    await _age(db, "t", t.versions)
    async with (
        AsyncOpenPostgresCheckpointer.from_conn_string(db) as forker,
        paused_before(db, _sql.RETAIN_DELETE_SQL) as (pruner, arrived, go),
    ):
        prune = asyncio.create_task(aprune_older_than(pruner, ["t"], _MONTH))
        await _arrived(prune, arrived)
        t.saver = forker
        await t.put(21, parent="00", checkpoint_id="02")
        assert ("", "m", t.versions["", "02"]["m"]) in (await blobs(db, "t"))[1]
        go.set()
        with pytest.raises(ForeignKeyViolation):
            await prune
        assert len(await _parents(db, "t")) == 3
        await aprune_older_than(pruner, ["t"], _MONTH)
    after = await read_back(ours, "t")
    assert after.keys() == {("", "02")}
    assert after["", "02"][0]["channel_values"] == {"m": messages(21)}
    await _assert_no_orphans(db, "t")
