# pyright: reportPrivateUsage=false
"""Time travel to a ``DeltaChannel`` checkpoint more than one history page behind the head.

A finding against upstream 3.1.2: the delta history read paged the thread newest-first from
the head, 1,024 rows a page, and a target outside the first page left its walk cursor at
``None``, so the channel came back empty with no error. Upstream 3.2.0 starts the first page
at the target itself (``checkpoint_id <= target``) and does not seed a walk until the
target's row is seen. This test settles the behaviour on the installed upstream and on our
saver with a real graph: one ``DeltaChannel`` thread of more than one page of checkpoints,
read through the graph's own ``aget_state`` at old checkpoints. Upstream's page is patched
down to 64 rows, so the thread needs ~270 checkpoints rather than over 1,024. Both savers
read the right value; with upstream's walk reverted to the 3.1.2 shape, the unseeded deep
target fails.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from psycopg import AsyncConnection

from ._lifecycle import config
from .conftest import _chat_graph, _DeltaChat

if TYPE_CHECKING:
    from langgraph.checkpoint.base import BaseCheckpointSaver

pytestmark = pytest.mark.integration

# upstream's history page, patched down from 1,024 (our saver does not page)
_PAGE = 64
# A turn writes three checkpoints (input, start, model): 90 turns is ~270 checkpoints.
_TURNS = 90
# Turn 2 ends before the channel's first snapshot (every 100 updates, two per turn), so its
# walk goes to the root unseeded; turn 60 replays from the turn-50 snapshot. Both end more
# than one page behind the head. The control ends a few checkpoints behind the head.
_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL = 2, 60, _TURNS - 5


async def _newer_rows(uri: str, thread: str, checkpoint_id: str) -> int:
    async with await AsyncConnection.connect(uri) as conn:
        cur = await conn.execute(
            """SELECT count(*) FROM checkpoints
            WHERE thread_id = %s AND checkpoint_ns = '' AND checkpoint_id > %s""",
            (thread, checkpoint_id),
        )
        row = await cur.fetchone()
    assert row is not None
    return int(row[0])


def _messages(values: dict[str, Any]) -> list[tuple[str | None, Any]]:
    return [(m.id, m.content) for m in values["messages"]]


async def test_time_travel_more_than_a_page_behind_the_head(
    upstream_or_ours: BaseCheckpointSaver[Any],
    fresh_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # upstream's aio reads the module global at call time; raising (the default) fails
    # loudly if upstream renames it, instead of silently testing a 1,024-row page
    monkeypatch.setattr("langgraph.checkpoint.postgres.aio._DELTA_PAGE_SIZE", _PAGE)
    app = _chat_graph(_DeltaChat).compile(checkpointer=upstream_or_ours)
    thread = "t"
    # the turn's last checkpoint -> the messages ainvoke returned there, held in memory
    expected: dict[str, list[tuple[str | None, Any]]] = {}
    ends: dict[int, str] = {}
    for turn in range(_TURNS):
        out = await app.ainvoke(
            {"messages": [{"role": "user", "content": f"turn-{turn}"}]}, config(thread)
        )
        if turn in (_DEEP_UNSEEDED, _DEEP_SEEDED, _CONTROL):
            head = await upstream_or_ours.aget_tuple(config(thread))
            assert head is not None
            ends[turn] = head.checkpoint["id"]
            expected[ends[turn]] = _messages(out)

    async def time_travel(turn: int) -> tuple[bool, bool, bool]:
        """(beyond the head's first page, replays from a seed, read == ainvoke's value)."""
        cid = ends[turn]
        assert len(expected[cid]) == 2 * (turn + 1)  # non-empty, distinct per turn
        history = await upstream_or_ours.aget_delta_channel_history(
            config=config(thread, cid), channels=["messages"]
        )
        state = await app.aget_state(config(thread, cid))
        return (
            await _newer_rows(fresh_db, thread, cid) > _PAGE,
            "seed" in history["messages"],
            _messages(state.values) == expected[cid],
        )

    assert await time_travel(_DEEP_UNSEEDED) == (True, False, True)
    assert await time_travel(_DEEP_SEEDED) == (True, True, True)
    assert await time_travel(_CONTROL) == (False, True, True)
