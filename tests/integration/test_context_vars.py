"""A serializer that reads the caller's context variables, such as a cipher that takes the
key of the request's tenant from a ``ContextVar``.

The saver serializes on a thread of its own, so it has to take the caller's variables along,
as ``asyncio.to_thread`` does for upstream's saver.
"""

from __future__ import annotations

import asyncio
import operator
from contextvars import ContextVar, copy_context
from typing import TYPE_CHECKING, Annotated, Any, TypedDict

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.encrypted import EncryptedSerializer
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)
from open_postgres_checkpointer.ext import aget_channel_values

from ._lifecycle import config, fetch

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from langgraph.checkpoint.base import BaseCheckpointSaver

pytestmark = pytest.mark.integration

_TENANT: ContextVar[str] = ContextVar("tenant", default="no-tenant")


class _TenantCipher:
    """Names the key it used, which the serializer stores in the value's type, and refuses
    to read with another."""

    def encrypt(self, plaintext: bytes) -> tuple[str, bytes]:
        return _TENANT.get(), plaintext

    def decrypt(self, ciphername: str, ciphertext: bytes) -> bytes:
        if ciphername != _TENANT.get():
            msg = f"a value of {ciphername!r} read with the key of {_TENANT.get()!r}"
            raise PermissionError(msg)
        return ciphertext


_SERDE = EncryptedSerializer(_TenantCipher())


def _extend(state: list[str], writes: Sequence[list[str]]) -> list[str]:
    return [*state, *(item for w in writes for item in w)]


class _State(TypedDict):
    items: Annotated[list[str], operator.add]
    log: Annotated[list[str], DeltaChannel(_extend, snapshot_frequency=2)]


def _ask(_state: _State) -> dict[str, list[str]]:
    answer = interrupt("go on?")
    return {"items": [answer], "log": [answer]}


def _app(saver: BaseCheckpointSaver[Any]) -> Any:
    g: Any = StateGraph(_State)
    g.add_node("ask", _ask)
    g.add_edge(START, "ask")
    g.add_edge("ask", END)
    return g.compile(checkpointer=saver)


# over 256 bytes, so the saver stores it in its own format
_TEXT = "text " * 100
_INPUT = {"items": [_TEXT], "log": [_TEXT]}
_RESUMED = {"items": [_TEXT, "yes"], "log": [_TEXT, "yes"]}


async def _as_tenant(
    tenant: str, call: Callable[[], Awaitable[dict[str, Any]]]
) -> dict[str, Any]:
    """``call()`` in a task of its own, the only one that sees ``tenant``'s key."""

    async def run() -> dict[str, Any]:
        _TENANT.set(tenant)
        return await call()

    return await asyncio.create_task(run())


async def _run(first: Any, second: Any, tenant: str) -> dict[str, Any]:
    """A run of ``tenant``'s that stops at the interrupt on ``first`` and goes on on
    ``second``."""

    async def run() -> dict[str, Any]:
        await first.ainvoke(_INPUT, config(tenant))
        return await second.ainvoke(Command(resume="yes"), config(tenant))

    return await _as_tenant(tenant, run)


async def _keys_used(db: str) -> set[tuple[str, str, str]]:
    """Each thread's table and the key of the rows it holds there."""
    rows = await fetch(
        db,
        """SELECT DISTINCT thread_id, 'values', split_part(type, '+', 2)
           FROM checkpoint_blobs
           UNION
           SELECT DISTINCT thread_id, 'writes', split_part(type, '+', 2)
           FROM checkpoint_writes""",
    )
    return {(thread, table, key) for thread, table, key in rows}


_OWN_KEYS_ONLY = {
    (tenant, table, tenant)
    for tenant in ("acme", "globex")
    for table in ("values", "writes")
}


async def test_two_tenants_at_once_each_store_and_resume_with_their_own_key(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=_SERDE) as ours:
        app = _app(ours)

        resumed = await asyncio.gather(_run(app, app, "acme"), _run(app, app, "globex"))

    assert resumed == [_RESUMED, _RESUMED]
    assert await _keys_used(db) == _OWN_KEYS_ONLY


async def test_the_sync_saver_stores_and_resumes_with_each_tenants_own_key(
    db: str,
) -> None:
    def run(app: Any, tenant: str) -> dict[str, Any]:
        _TENANT.set(tenant)
        app.invoke(_INPUT, config(tenant))
        return app.invoke(Command(resume="yes"), config(tenant))

    with OpenPostgresCheckpointer.from_conn_string(db, serde=_SERDE) as ours:
        app = _app(ours)

        resumed = [copy_context().run(run, app, t) for t in ("acme", "globex")]

    assert resumed == [_RESUMED, _RESUMED]
    assert await _keys_used(db) == _OWN_KEYS_ONLY


async def test_a_thread_upstream_wrote_with_a_tenants_key_goes_on_with_it(
    db: str,
) -> None:
    async with (
        AsyncPostgresSaver.from_conn_string(db, serde=_SERDE) as upstream,
        AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=_SERDE) as ours,
    ):
        resumed = await _run(_app(upstream), _app(ours), "acme")

    assert resumed == _RESUMED


async def test_a_channel_read_uses_the_callers_key(db: str) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=_SERDE) as ours:
        app = _app(ours)
        await _run(app, app, "acme")

        values = await _as_tenant(
            "acme", lambda: aget_channel_values(ours, config("acme"), ["items"])
        )

    assert values == {"items": _RESUMED["items"]}


async def test_two_tenants_histories_listed_at_once_are_each_read_with_their_own_key(
    db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(db, serde=_SERDE) as ours:
        app = _app(ours)
        tenants = ("acme", "globex")
        for tenant in tenants:
            await _run(app, app, tenant)

        async def newest(tenant: str) -> dict[str, Any]:
            states = [s async for s in app.aget_state_history(config(tenant))]
            return states[0].values

        listed = await asyncio.gather(
            *(_as_tenant(t, lambda t=t: newest(t)) for t in tenants)
        )

    assert listed == [_RESUMED, _RESUMED]
