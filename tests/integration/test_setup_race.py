"""Concurrent ``setup()`` calls from multiple replicas on one fresh database.

Each replica is its own saver on its own connection. A barrier holds every replica at a pin
until all have reached it, so the overlap is certain rather than likely:

- after reading ``checkpoint_migrations`` and before applying any migration — the worst
  interleaving for savers that read the ledger outside any lock they share (upstream, and
  one of ours racing upstream);
- after first trying our migration lock — the furthest several of ours can get together,
  since the lock admits one at a time.

A replica whose ``setup()`` ends before its pin still counts as arrived.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

import pytest
from langgraph.checkpoint.base import empty_checkpoint
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection, AsyncCursor
from psycopg.errors import DuplicateObject, DuplicateTable, UniqueViolation

import open_postgres_checkpointer._migrations as _migrations
from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer
from open_postgres_checkpointer._errors import MigrationError

from ._lifecycle import config
from .conftest import _new_database, saver_with_cursor
from .test_setup_and_pool import _schema

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Callable

    from psycopg.abc import Query

pytestmark = pytest.mark.integration

Pin = Literal["ledger read", "lock try"]
_PINS: dict[Pin, Callable[[str], bool]] = {
    "ledger read": lambda q: (
        q.lstrip().startswith("SELECT") and "FROM checkpoint_migrations" in q
    ),
    "lock try": lambda q: "pg_try_advisory_lock" in q,
}
# Each arm's replicas: (saver, where it waits for the others).
_ARMS: dict[str, list[tuple[str, Pin]]] = {
    "upstream": [("upstream", "ledger read")] * 3,
    "ours": [("ours", "lock try")] * 3,
    "mixed": [("upstream", "ledger read"), ("ours", "ledger read")],
}
# Concurrent DDL on a fresh database can fail on CREATE TABLE IF NOT EXISTS
# (pg_type_typname_nsp_index UniqueViolation, DuplicateObject, or DuplicateTable)
# or on inserting version 0 into checkpoint_migrations (checkpoint_migrations_pkey).
_LOSES = (
    "raises UniqueViolation: duplicate key value violates unique constraint "
    + '"pg_type_typname_nsp_index" or "checkpoint_migrations_pkey", or DuplicateObject or DuplicateTable'
)
_UPSTREAM_LOSES = pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason=f"upstream's setup() takes no lock; every replica but one {_LOSES}",
)


def _pinned(pin: Pin, barrier: asyncio.Barrier) -> type[_Pinned]:
    """A cursor class that, after the first statement matching ``pin``, waits at ``barrier``."""

    class Pinned(_Pinned):
        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            result = await super().execute(query, *args, **kwargs)
            if not Pinned.reached and _PINS[pin](str(query)):
                Pinned.reached = True
                await barrier.wait()
            return result

    return Pinned


class _Pinned(AsyncCursor[Any]):
    #: whether this replica has reached its pin
    reached = False


def _raises_unique(n: int) -> type[_RaisesUnique]:
    """A cursor class that fails the first ``n`` ``INSERT INTO checkpoint_migrations``.

    It raises instead of executing, as a real concurrent insert of the same primary
    key would.
    """

    class RaisesUnique(_RaisesUnique):
        raises_left = n

        async def execute(self, query: Query, *args: Any, **kwargs: Any) -> Any:
            if (
                "INSERT INTO checkpoint_migrations" in str(query)
                and RaisesUnique.raises_left > 0
            ):
                RaisesUnique.raises_left -= 1
                RaisesUnique.raised += 1
                raise UniqueViolation("duplicate key value violates unique constraint")
            return await super().execute(query, *args, **kwargs)

    return RaisesUnique


class _RaisesUnique(AsyncCursor[Any]):
    #: how many matching statements still raise, and how many already did
    raises_left = 0
    raised = 0


@asynccontextmanager
async def _replica(
    uri: str, kind: str, cursor: type[AsyncCursor[Any]] | None = None
) -> AsyncGenerator[AsyncPostgresSaver | AsyncOpenPostgresCheckpointer]:
    """A saver on its own connection (upstream) or pool (ours), as a replica would hold."""
    if kind == "upstream":
        async with AsyncPostgresSaver.from_conn_string(uri) as saver:
            if cursor is not None:
                cast("AsyncConnection[Any]", saver.conn).cursor_factory = cursor
            yield saver
        return
    async with saver_with_cursor(uri, cursor or AsyncCursor) as saver:
        yield saver


async def _race(uri: str, arm: str) -> list[Exception | None]:
    """Every replica of ``arm`` calls ``setup()`` at once; each one's exception, or None."""
    replicas = _ARMS[arm]
    barrier = asyncio.Barrier(len(replicas))

    async def one(kind: str, pin: Pin) -> Exception | None:
        cursor = _pinned(pin, barrier)
        async with _replica(uri, kind, cursor) as saver:
            try:
                await saver.setup()
            except Exception as e:
                error: Exception | None = e
            else:
                error = None
            if not cursor.reached:  # it ended before its pin: let the others go on
                await barrier.wait()
            return error

    async with asyncio.timeout(60):  # a hang guard, not a latency claim
        return await asyncio.gather(*(one(kind, pin) for kind, pin in replicas))


async def _setup_one_by_one(uri: str, arm: str) -> None:
    for kind, _ in _ARMS[arm]:
        async with _replica(uri, kind) as saver:
            await saver.setup()


async def _round_trips(uri: str, arm: str) -> list[bool]:
    """Whether each replica, restarted, reads back a checkpoint it puts."""
    out: list[bool] = []
    for i, (kind, _) in enumerate(_ARMS[arm]):
        async with _replica(uri, kind) as saver:
            checkpoint = empty_checkpoint()
            written = await saver.aput(config(f"t{i}"), checkpoint, {}, {})
            read = await saver.aget_tuple(written)
            out.append(read is not None and read.checkpoint["id"] == checkpoint["id"])
    return out


@pytest.fixture(scope="session")
def reference(postgres_uri: str) -> dict[str, dict[str, list[tuple[Any, ...]]]]:
    """Each arm's schema with its savers set up one after another: what a race must reach."""

    async def build() -> dict[str, dict[str, list[tuple[Any, ...]]]]:
        out: dict[str, dict[str, list[tuple[Any, ...]]]] = {}
        for arm in _ARMS:
            async with _new_database(postgres_uri, "reference") as uri:
                await _setup_one_by_one(uri, arm)
                out[arm] = await _schema(uri)
        return out

    return asyncio.run(build())


@pytest.mark.parametrize(
    "arm",
    [
        pytest.param("upstream", marks=_UPSTREAM_LOSES),
        "ours",
    ],
)
async def test_replicas_racing_setup_all_succeed(
    fresh_db: str, reference: dict[str, Any], arm: str
) -> None:
    outcomes = await _race(fresh_db, arm)

    assert outcomes == [None] * len(_ARMS[arm])
    assert await _schema(fresh_db) == reference[arm]
    assert await _round_trips(fresh_db, arm) == [True] * len(_ARMS[arm])


async def test_a_replica_that_lost_the_setup_race_recovers_on_restart(
    fresh_db: str, reference: dict[str, Any]
) -> None:
    arm = "upstream"
    outcomes = await _race(fresh_db, arm)
    # each replica restarts and calls setup() again
    await _setup_one_by_one(fresh_db, arm)

    # exactly one replica applies the migrations; every other one fails loudly
    assert outcomes.count(None) == 1
    assert {type(e) for e in outcomes if e is not None} <= {
        UniqueViolation,
        DuplicateObject,
        DuplicateTable,
    }
    assert await _schema(fresh_db) == reference[arm]
    assert await _round_trips(fresh_db, arm) == [True] * len(_ARMS[arm])


async def test_our_setup_retries_after_a_unique_violation(
    fresh_db: str, reference: dict[str, Any]
) -> None:
    cursor = _raises_unique(1)
    async with _replica(fresh_db, "ours", cursor) as saver:
        await saver.setup()
    assert await _schema(fresh_db) == reference["ours"]
    assert cursor.raised == 1


async def test_our_setup_raises_migration_error_when_collisions_outlast_the_deadline(
    fresh_db: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_migrations, "_LOCK_WAIT_S", 0.5)
    cursor = _raises_unique(10**6)
    async with _replica(fresh_db, "ours", cursor) as saver:
        with pytest.raises(MigrationError, match=r"setup\(\)"):
            await saver.setup()
    assert cursor.raised > 1


@pytest.mark.parametrize("attempt", range(8))
async def test_in_a_race_with_upstream_our_setup_never_raises(
    fresh_db: str, reference: dict[str, Any], attempt: int
) -> None:
    outcomes = await _race(fresh_db, "mixed")
    assert outcomes[1] is None
    await _setup_one_by_one(fresh_db, "mixed")
    assert await _schema(fresh_db) == reference["mixed"]
    assert await _round_trips(fresh_db, "mixed") == [True, True]
