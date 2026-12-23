"""A put holding a `TranscriptChannel`'s value is refused before it sends a statement."""

from __future__ import annotations

import pickle
from typing import TYPE_CHECKING, Any, NamedTuple, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.serde import types as serde_types

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    aio,
)

from .conftest import OpenPool

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from psycopg import AsyncConnection
    from psycopg_pool import AsyncConnectionPool


class PickleSerde:
    """Takes any value, a transcript write too, which upstream's own serde refuses."""

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        return "pickle", pickle.dumps(obj)

    def loads_typed(self, data: tuple[str, bytes]) -> Any:
        return pickle.loads(data[1])  # noqa: S301 -- the test's own bytes


class _StandIn(NamedTuple):
    """In place of the types langgraph-checkpoint has only from 4.4.0 on."""

    transcript_id: str
    base: int
    head: int


@pytest.mark.parametrize("name", ["_TranscriptWrite", "_TranscriptRef"])
@pytest.mark.parametrize("versioned", [True, False], ids=["changed", "carried"])
async def test_a_put_refuses_a_transcript_before_it_sends_a_statement(
    monkeypatch: pytest.MonkeyPatch, name: str, versioned: bool
) -> None:
    value: Any
    if (real := getattr(serde_types, name, None)) is None:
        monkeypatch.setattr(aio, "_TRANSCRIPT_TYPES", (_StandIn,))
        value = _StandIn("tr", 0, 1)
    else:
        value = real("tr", 0, 1) if name == "_TranscriptWrite" else real("tr", 1)
    config: RunnableConfig = {"configurable": {"thread_id": "t", "checkpoint_ns": ""}}
    checkpoint = empty_checkpoint()
    checkpoint["channel_values"] = {"messages": value}
    checkpoint["channel_versions"] = {"messages": "1"}

    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(pool, serde=PickleSerde()) as saver:
        # a put that got as far as a statement fails on the pool instead
        with pytest.raises(
            CheckpointerError, match="'messages' is a TranscriptChannel"
        ):
            await saver.aput(
                config, checkpoint, {}, {"messages": "1"} if versioned else {}
            )
