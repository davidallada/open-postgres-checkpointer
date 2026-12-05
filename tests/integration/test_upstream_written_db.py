"""The upstream-written database reads back through a fresh upstream saver.

This proves the ``upstream_written_db`` fixture that other tests point our saver at:
if upstream itself cannot read the database back to the recorded values, the fixture
is wrong, not the reader. It also pins the shapes the fixture exists to provide, so it
cannot rot into "reads back, but no longer interesting".
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from .conftest import checkpoint_key

if TYPE_CHECKING:
    from .conftest import UpstreamWrittenDb

pytestmark = pytest.mark.integration


async def test_fresh_upstream_saver_reads_every_seeded_thread(
    upstream_written_db: UpstreamWrittenDb,
) -> None:
    db = upstream_written_db
    async with AsyncPostgresSaver.from_conn_string(db.uri) as fresh:
        read = {checkpoint_key(t): t async for t in fresh.alist(None)}
        assert read == db.checkpoints
        for thread, (builder, expected) in db.states.items():
            app = builder.compile(checkpointer=fresh)
            state = await app.aget_state({"configurable": {"thread_id": thread}})
            assert state == expected, thread

    # the shapes the fixture exists to provide
    threads = {thread for thread, _, _ in db.checkpoints}
    assert {"chat-01", "delta-01", "pregel-tasks-01", "toast-01"} <= threads  # corpus
    assert any(ns for thread, ns, _ in db.checkpoints if thread == "seed-subgraph")
    delta = db.states["seed-delta"][1]
    assert len(delta.values["messages"]) == 10
    # checkpoint ids sort by creation, so the largest is the head
    head = db.checkpoints[max(k for k in db.checkpoints if k[:2] == ("seed-delta", ""))]
    assert "messages" not in head.checkpoint["channel_values"]  # only the graph has it
    interrupted = db.states["seed-interrupt"][1]
    assert interrupted.next == ("ask",)
    assert [i.value for i in interrupted.interrupts] == [{"question": "approve?"}]
