# pyright: reportPrivateUsage=false
"""Deletes, prunes, copies, forks and rewinds send the two statements that open their transaction
together, one round trip fewer, and stay one ordinary transaction: refused, failed or
cancelled, they leave the thread as it was and the connection usable."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, LiteralString

import pytest
from psycopg import AsyncConnection, AsyncCursor, AsyncPipeline
from psycopg.pq import PipelineStatus

from open_postgres_checkpointer import _sql
from open_postgres_checkpointer.ext import _sql as _ext_sql
from open_postgres_checkpointer.ext import afork_thread, arewind_thread

from ._lifecycle import (
    all_read_back,
    config,
    counts,
    grow,
    put_checkpoint,
    wait_for_lock,
)
from .conftest import saver_with_cursor

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from psycopg.abc import Query

    from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

    Operation = Callable[[AsyncOpenPostgresCheckpointer], Awaitable[None]]

pytestmark = pytest.mark.integration


async def _delete(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.adelete_thread("t")


async def _prune(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.aprune(["t"], keep_last=2)


async def _copy(saver: AsyncOpenPostgresCheckpointer) -> None:
    await saver.acopy_thread("t", "dst")


async def _fork(saver: AsyncOpenPostgresCheckpointer) -> None:
    tip = await saver.aget_tuple(config("t"))
    assert tip is not None
    await afork_thread(saver, "t", "dst", checkpoint_id=tip.checkpoint["id"])


async def _rewind(saver: AsyncOpenPostgresCheckpointer) -> None:
    await arewind_thread(saver, config("t", "c03"))


#: Each operation, the statements it sends together, and the checkpoints of a five-step
#: thread left in ("t", "dst").
OPERATIONS = [
    pytest.param(
        _delete,
        (_sql.DELETE_ROOTS_SQL, _sql.DELETE_LOCK_SQL, _sql.DELETE_THREADS_SQL),
        (0, 0),
        id="delete",
    ),
    pytest.param(
        _prune, (_sql.SNAPSHOT_SQL, _sql.RETAIN_CHECKPOINTS_SQL), (2, 0), id="prune"
    ),
    pytest.param(_copy, (_sql.COPY_LOCK_SQL, _sql.COPY_THREAD_SQL), (5, 5), id="copy"),
    pytest.param(
        _fork, (_sql.COPY_LOCK_SQL, _ext_sql.FORK_THREAD_SQL), (5, 5), id="fork"
    ),
    pytest.param(
        _rewind,
        (_ext_sql.REWIND_ROOTS_SQL, _ext_sql.REWIND_HEAD_SQL, _sql.DELETE_LOCK_SQL),
        (3, 0),
        id="rewind",
    ),
]


@pytest.mark.parametrize("libpq_has_pipelines", [True, False])
@pytest.mark.parametrize(("operation", "together", "left"), OPERATIONS)
async def test_the_opening_statements_share_a_pipeline_where_libpq_has_one(
    db: str,
    monkeypatch: pytest.MonkeyPatch,
    operation: Operation,
    together: tuple[LiteralString, ...],
    left: tuple[int, int],
    libpq_has_pipelines: bool,
) -> None:
    """The statements go out in pipeline mode, or one by one on a libpq before 14; the
    operation leaves the same rows either way."""
    modes: dict[Query, PipelineStatus] = {}

    class Recording(AsyncCursor[Any]):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            modes[query] = self.connection.info.pipeline_status
            return await super().execute(query, *args, **kwargs)

    async with saver_with_cursor(db, Recording) as saver:
        await grow(saver, "t", 5)
        if not libpq_has_pipelines:
            monkeypatch.setattr(AsyncPipeline, "is_supported", lambda: False)

        await operation(saver)

        read_back = (await all_read_back(saver, "t"), await all_read_back(saver, "dst"))

    expected = PipelineStatus.ON if libpq_has_pipelines else PipelineStatus.OFF
    assert {modes[query] for query in together} == {expected}
    assert read_back == left


async def test_a_delete_cancelled_while_it_waits_for_a_writer_deletes_nothing(
    db: str,
) -> None:
    """Its delete is already on the wire behind the lock it waits for; cancelled, neither
    takes effect, and the pool's only connection serves the next call."""
    async with (
        saver_with_cursor(db, AsyncCursor[Any], pool_size=1) as saver,
        await AsyncConnection.connect(db) as writer,
    ):
        await grow(saver, "t", 3)
        before = await counts(db, "t")
        await writer.execute(
            "SELECT 1 FROM opc_thread_head WHERE thread_id = 't' FOR UPDATE"
        )
        delete = asyncio.create_task(saver.adelete_thread("t"))
        await wait_for_lock(db, marker="opc_thread_head")
        delete.cancel()
        with pytest.raises(asyncio.CancelledError):
            await delete
        await writer.rollback()

        assert await counts(db, "t") == before
        assert await all_read_back(saver, "t") == 3
        await put_checkpoint(saver, config("u"), "01")
