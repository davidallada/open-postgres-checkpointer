"""How a saver is built, checked and closed, without a server: ``from_conn_string`` raises
a bad conninfo's own connection error at once, as upstream's does, instead of the pool's
timeout that hides it, and refuses bad pool arguments; the pool's checkout check, probe and
connection defaults; what the constructor refuses; ``aclose``, allowlist clones and the
unclosed-saver warning. Also ``aprune``'s thread-id deduplication and which full copies a
page load keeps for the base cache."""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer
from psycopg import AsyncConnection, OperationalError
from psycopg_pool import PoolTimeout

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    CheckpointerError,
    OpenPostgresCheckpointer,
    PoolConfigError,
)

from .conftest import OpenPool

if TYPE_CHECKING:
    from pathlib import Path

    from psycopg_pool import AsyncConnectionPool


def _unreachable(tmp_path: Path) -> str:
    """A conninfo whose socket directory holds no server: refused on any host, no network."""
    return f"postgresql:///nodb?host={tmp_path}"


async def test_the_async_saver_raises_the_connection_error(tmp_path: Path) -> None:
    with pytest.raises(OperationalError) as raised:
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            _unreachable(tmp_path)
        ) as saver:
            await saver.setup()

    assert not isinstance(raised.value, PoolTimeout)


def test_the_sync_saver_raises_the_connection_error(tmp_path: Path) -> None:
    with (
        pytest.raises(OperationalError) as raised,
        OpenPostgresCheckpointer.from_conn_string(_unreachable(tmp_path)) as saver,
    ):
        saver.setup()

    assert not isinstance(raised.value, PoolTimeout)


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"base_cache_bytes": -1}, "non-negative"),
        ({"min_size": -1}, "min_size"),
        ({"max_size": 0}, "max_size|min_size"),
        ({"min_size": 5, "max_size": 2}, "max_size"),
        ({"pool_kwargs": {"open": True}}, "reserved"),
        ({"pool_kwargs": {"kwargs": {"autocommit": True}}}, "reserved"),
        ({"pool_kwargs": {"min_size": 2}}, "reserved"),
        ({"pool_kwargs": {"max_size": 8}}, "reserved"),
    ],
)
async def test_from_conn_string_rejects_bad_pool_args_before_connecting(
    tmp_path: Path, kwargs: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            _unreachable(tmp_path), **kwargs
        ):
            pass


async def test_from_conn_string_rejects_autocommit_false_in_conn_kwargs(
    tmp_path: Path,
) -> None:
    with pytest.raises(PoolConfigError, match="autocommit"):
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            _unreachable(tmp_path), conn_kwargs={"autocommit": False}
        ):
            pass


@dataclasses.dataclass
class _Item:
    value: int


async def test_aclose_is_idempotent_and_safe_with_allowlist_clones() -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    saver = AsyncOpenPostgresCheckpointer(pool, serde=strict)
    clone = cast(
        "AsyncOpenPostgresCheckpointer",
        saver.with_allowlist({(_Item.__module__, _Item.__qualname__)}),
    )
    assert clone is not saver

    # Closing a clone never shuts down the owning saver's codec thread.
    await clone.aclose()
    assert await saver._on_codec_thread(lambda: 42) == 42

    # Closing the owning saver is idempotent and closes the shared codec state for clones too.
    await saver.aclose()
    await saver.aclose()
    assert not pool.closed
    with pytest.raises(CheckpointerError, match="closed"):
        async with saver:
            pass
    with pytest.raises(CheckpointerError, match="closed"):
        await saver._on_codec_thread(lambda: 1)
    with pytest.raises(CheckpointerError, match="closed"):
        await clone._on_codec_thread(lambda: 1)


async def test_with_allowlist_clones_share_patching_off_and_migrations_checked() -> (
    None
):
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    async with AsyncOpenPostgresCheckpointer(pool, serde=strict) as saver:
        clone_a = cast(
            "AsyncOpenPostgresCheckpointer",
            saver.with_allowlist({(_Item.__module__, _Item.__qualname__)}),
        )
        clone_b = cast(
            "AsyncOpenPostgresCheckpointer",
            saver.with_allowlist({(_Item.__module__, _Item.__qualname__)}),
        )
        assert not saver._codec_state.patching_off
        assert not clone_a._codec_state.patching_off
        assert not clone_b._codec_state.patching_off

        clone_a._turn_patching_off()
        assert saver._codec_state.patching_off
        assert saver._full_copies
        assert clone_b._codec_state.patching_off
        assert clone_b._full_copies

        saver._codec_state.migrations_checked = True
        assert clone_a._codec_state.migrations_checked
        assert clone_b._codec_state.migrations_checked


async def test_aprune_deduplicates_thread_ids_preserving_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    seen: list[str] = []

    async def fake_retain(thread_id: str, _policy: object) -> int:
        seen.append(thread_id)
        return 0

    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        monkeypatch.setattr(saver, "_retain", fake_retain)
        await saver.aprune(["t1", "t2", "t1", "t3", "t2"])

    assert seen == ["t1", "t2", "t3"]


async def test_load_page_keeps_only_uncached_cacheable_full_copies_for_priming(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from open_postgres_checkpointer import _patch

    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    async with AsyncOpenPostgresCheckpointer(pool) as saver:
        serde = saver.serde
        base_items = [f"turn-{i}: payload-{i * 7919}" for i in range(200)]
        base_typ, base_raw = serde.dumps_typed(base_items)
        patch_typ, patch_raw = serde.dumps_typed([*base_items, "turn-200: appended"])
        cached_typ, cached_raw = serde.dumps_typed({"c": "c" * 1000})
        uncached_typ, uncached_raw = serde.dumps_typed({"u": "u" * 1000})
        start_typ, start_raw = serde.dumps_typed({"s": "s" * 1000})

        base_enc = _patch.encode(
            base_typ, base_raw, None, "1", config=_patch.DEFAULT_PATCH_CONFIG
        )
        base_obj = _patch.Base.from_raw("1", base_raw, len(base_enc.blob))
        patch_enc = _patch.encode(
            patch_typ, patch_raw, base_obj, "2", config=_patch.DEFAULT_PATCH_CONFIG
        )
        assert patch_enc.base_version == "1"
        cached_enc = _patch.encode(
            cached_typ, cached_raw, None, "1", config=_patch.DEFAULT_PATCH_CONFIG
        )
        uncached_enc = _patch.encode(
            uncached_typ, uncached_raw, None, "1", config=_patch.DEFAULT_PATCH_CONFIG
        )
        start_enc = _patch.encode(
            start_typ, start_raw, None, "1", config=_patch.DEFAULT_PATCH_CONFIG
        )

        # 17-tuples matching _sql._read_sql:
        # (n, thread_id, ns, cp_id, parent_id, checkpoint, metadata, head_seq,
        #  versions, pending_writes, pending_sends, channel, version, type, blob, base_version,
        #  xid)
        rows: list[tuple[Any, ...]] = [
            (
                0,
                "t1",
                "",
                "cp1",
                None,
                {
                    "id": "cp1",
                    "channel_values": {},
                    "channel_versions": {},
                },
                {},
                1,
                [
                    ["patched", "2"],
                    ["cached", "1"],
                    ["uncached", "1"],
                    ["__start__", "1"],
                ],
                [],
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ),
            (
                None,
                "t1",
                "",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "patched",
                "1",
                base_enc.typ,
                base_enc.blob,
                None,
                "700",
            ),
            (
                None,
                "t1",
                "",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "patched",
                "2",
                patch_enc.typ,
                patch_enc.blob,
                "1",
                "700",
            ),
            (
                None,
                "t1",
                "",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "cached",
                "1",
                cached_enc.typ,
                cached_enc.blob,
                None,
                "700",
            ),
            (
                None,
                "t1",
                "",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "uncached",
                "1",
                uncached_enc.typ,
                uncached_enc.blob,
                None,
                "700",
            ),
            (
                None,
                "t1",
                "",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "__start__",
                "1",
                start_enc.typ,
                start_enc.blob,
                None,
                "700",
            ),
        ]

        observed_keep: list[set[_patch.Key]] = []
        real_stored = _patch.Stored

        class _SpyStored(real_stored):
            def __init__(
                self,
                value_rows: dict[_patch.Key, _patch.Encoded],
                *,
                keep: Any = (),
                cached_bases: Any = None,
                skipped_bases: Any = None,
            ) -> None:
                observed_keep.append(set(keep))
                super().__init__(
                    value_rows,
                    keep=keep,
                    cached_bases=cached_bases,
                    skipped_bases=skipped_bases,
                )

        monkeypatch.setattr(_patch, "Stored", _SpyStored)

        cached_base = _patch.Base.from_raw("1", cached_raw, len(cached_enc.blob), "700")
        tuples, primed = saver._load_page(
            rows,
            prime_bound=1 << 20,
            cached_bases={"cached": cached_base},
        )

        assert len(tuples) == 1
        assert observed_keep == [{("t1", "", "uncached", "1")}]
        assert {(ch, base.xid) for (_, _, ch), base in primed} == {
            ("patched", "700"),
            ("uncached", "700"),
        }


def test_socket_needs_check_on_idle_readable_closed_and_select_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import select
    import socket
    import types

    from open_postgres_checkpointer import _connection

    left, right = socket.socketpair()
    try:
        assert not _connection.socket_needs_check(left.fileno())

        # Unread data (e.g. Postgres FATAL or TLS ticket) triggers a check.
        right.sendall(b"x")
        assert _connection.socket_needs_check(left.fileno())
        assert left.recv(1) == b"x"
        assert not _connection.socket_needs_check(left.fileno())

        # Windows fallback (no select.poll) behaves identically.
        select_only = types.SimpleNamespace(select=select.select)
        monkeypatch.setattr(_connection, "select", select_only)
        assert not _connection.socket_needs_check(left.fileno())

        # Peer close (EOF) triggers a check on both paths.
        right.close()
        assert _connection.socket_needs_check(left.fileno())
        monkeypatch.undo()
        assert _connection.socket_needs_check(left.fileno())
    finally:
        left.close()
        right.close()

    # Invalid/closed fd returns True rather than leaking OSError/ValueError.
    assert _connection.socket_needs_check(-1)


async def test_check_connection_fast_skips_network_on_healthy_idle_socket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import socket

    from psycopg_pool import AsyncConnectionPool

    from open_postgres_checkpointer import _connection

    calls = 0

    async def spy_check(_conn: Any) -> None:
        nonlocal calls
        calls += 1

    monkeypatch.setattr(
        AsyncConnectionPool, "check_connection", staticmethod(spy_check)
    )

    left, right = socket.socketpair()
    try:

        class _FakeConn:
            closed = False
            broken = False

            def fileno(self) -> int:
                return left.fileno()

        conn = cast("AsyncConnection[Any]", _FakeConn())

        # Healthy idle socket: 0 calls to check_connection.
        await _connection.check_connection_fast(conn)
        assert calls == 0

        # Closed/broken/negative fd or readable socket: delegates to check_connection.
        conn_closed = _FakeConn()
        conn_closed.closed = True
        await _connection.check_connection_fast(
            cast("AsyncConnection[Any]", conn_closed)
        )
        assert calls == 1

        conn_broken = _FakeConn()
        conn_broken.broken = True
        await _connection.check_connection_fast(
            cast("AsyncConnection[Any]", conn_broken)
        )
        assert calls == 2

        right.close()
        await _connection.check_connection_fast(conn)
        assert calls == 3

        conn_no_socket = _FakeConn()
        conn_no_socket.fileno = lambda: -1
        await _connection.check_connection_fast(
            cast("AsyncConnection[Any]", conn_no_socket)
        )
        assert calls == 4
    finally:
        left.close()
        right.close()


async def test_from_conn_string_default_check_and_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from open_postgres_checkpointer import _connection

    recorded_checks: list[Any] = []

    class _DummyPool:
        closed = False
        name = "dummy"

        def __init__(self, *_args: Any, **kwargs: Any) -> None:
            recorded_checks.append(kwargs.get("check"))

        async def __aenter__(self) -> _DummyPool:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            self.closed = True

    class _DummyConn:
        async def __aenter__(self) -> _DummyConn:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            pass

    async def _fake_connect(*_args: Any, **_kwargs: Any) -> _DummyConn:
        return _DummyConn()

    monkeypatch.setattr(_connection, "AsyncConnectionPool", _DummyPool)
    monkeypatch.setattr(
        _connection.AsyncConnection, "connect", staticmethod(_fake_connect)
    )

    async def _custom_check(_conn: Any) -> None:
        pass

    async with AsyncOpenPostgresCheckpointer.from_conn_string("postgresql://x"):
        pass
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        "postgresql://x", pool_kwargs={"check": None}
    ):
        pass
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        "postgresql://x", pool_kwargs={"check": _custom_check}
    ):
        pass

    assert callable(recorded_checks[0])
    assert recorded_checks[1] is None
    assert recorded_checks[2] is _custom_check


def test_merge_conn_kwargs_defaults_and_precedence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from open_postgres_checkpointer import _connection

    monkeypatch.delenv("PGCONNECT_TIMEOUT", raising=False)
    monkeypatch.delenv("PGAPPNAME", raising=False)

    # Plain URI gets all defaults.
    assert _connection.merge_conn_kwargs("postgresql://h/db", {}) == {
        "prepare_threshold": 0,
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 3,
        "tcp_user_timeout": 60000,
        "connect_timeout": 10,
        "application_name": "open-postgres-checkpointer",
        "autocommit": True,
    }

    # Parameters already in the URI are not overridden by defaults.
    uri_merged = _connection.merge_conn_kwargs(
        "postgresql://h/db?connect_timeout=3&application_name=from-uri&keepalives_idle=60",
        {},
    )
    assert "connect_timeout" not in uri_merged
    assert "application_name" not in uri_merged
    assert "keepalives_idle" not in uri_merged
    assert uri_merged["keepalives"] == 1
    assert uri_merged["keepalives_interval"] == 10
    assert uri_merged["keepalives_count"] == 3

    # Disabling keepalives via URI or conn_kwargs suppresses keepalives_* defaults.
    assert "keepalives_idle" not in _connection.merge_conn_kwargs(
        "postgresql://h/db?keepalives=0", {}
    )
    disabled = _connection.merge_conn_kwargs("postgresql://h/db", {"keepalives": 0})
    assert disabled["keepalives"] == 0
    assert "keepalives_idle" not in disabled

    # PGCONNECT_TIMEOUT and PGAPPNAME env vars are respected.
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "5")
    monkeypatch.setenv("PGAPPNAME", "from-env")
    env_merged = _connection.merge_conn_kwargs("postgresql://h/db", {})
    assert "connect_timeout" not in env_merged
    assert "application_name" not in env_merged

    # Explicit conn_kwargs win over both defaults and env vars, and invalid URIs don't crash.
    override = _connection.merge_conn_kwargs(
        "not a valid :// uri",
        {"connect_timeout": 2, "application_name": "from-kwarg"},
    )
    assert override["connect_timeout"] == 2
    assert override["application_name"] == "from-kwarg"
    assert override["autocommit"] is True


def test_merge_conn_kwargs_tcp_user_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from psycopg import pq

    from open_postgres_checkpointer import _connection

    def merged(conn_string: str, extra: dict[str, Any]) -> dict[str, Any]:
        return _connection.merge_conn_kwargs(conn_string, extra)

    monkeypatch.setattr(pq, "version", lambda: 120000)
    assert merged("host=h", {})["tcp_user_timeout"] == 60000
    # A value of the caller's is left alone, 0 (the system's own) included.
    assert "tcp_user_timeout" not in merged("host=h tcp_user_timeout=5000", {})
    assert "tcp_user_timeout" not in merged("postgresql://h/db?tcp_user_timeout=0", {})
    assert merged("host=h", {"tcp_user_timeout": 0})["tcp_user_timeout"] == 0
    # It goes with the keepalive defaults when keepalives are turned off.
    assert "tcp_user_timeout" not in merged("host=h keepalives=0", {})
    assert "tcp_user_timeout" not in merged("host=h", {"keepalives": 0})
    # libpq 11 fails a connection that names the option.
    monkeypatch.setattr(pq, "version", lambda: 110022)
    assert "tcp_user_timeout" not in merged("host=h", {})


async def test_open_pool_probe_uses_custom_connection_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from open_postgres_checkpointer import _connection, open_pool

    probe_calls: list[str] = []

    class _DummyPool:
        closed = False
        name = "dummy"

        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        async def __aenter__(self) -> _DummyPool:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            self.closed = True

    class _CustomConn:
        @classmethod
        async def connect(cls, conninfo: str, **_kwargs: Any) -> _CustomConn:
            probe_calls.append(conninfo)
            return cls()

        async def __aenter__(self) -> _CustomConn:
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            pass

    async def _fail_default_connect(*_args: Any, **_kwargs: Any) -> Any:
        msg = "default AsyncConnection.connect should not be called"
        raise AssertionError(msg)

    monkeypatch.setattr(_connection, "AsyncConnectionPool", _DummyPool)
    monkeypatch.setattr(
        _connection.AsyncConnection, "connect", staticmethod(_fail_default_connect)
    )

    async with open_pool(
        "postgresql://custom", pool_kwargs={"connection_class": _CustomConn}
    ):
        pass

    assert probe_calls == ["postgresql://custom"]


def test_constructor_refuses_sync_connection_and_sync_pool() -> None:
    from psycopg import Connection
    from psycopg_pool import ConnectionPool

    sync_pool: ConnectionPool[Connection[Any]] = ConnectionPool("", open=False)
    with pytest.raises(TypeError, match="AsyncConnectionPool"):
        AsyncOpenPostgresCheckpointer(sync_pool)  # pyright: ignore[reportArgumentType]

    sync_conn = object.__new__(Connection)
    with pytest.raises(TypeError, match="AsyncConnectionPool"):
        AsyncOpenPostgresCheckpointer(sync_conn)  # pyright: ignore[reportArgumentType]


def test_a_bare_connection_is_refused_at_construction() -> None:
    """Upstream's saver takes one; a swapped class name must not fail later, obscurely."""
    conn = object.__new__(AsyncConnection)
    with pytest.raises(TypeError, match="AsyncConnectionPool"):
        AsyncOpenPostgresCheckpointer(conn)  # pyright: ignore[reportArgumentType]


async def test_unclosed_saver_emits_resource_warning_and_clones_do_not() -> None:
    import gc

    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())

    # An owning saver dropped without closing emits ResourceWarning.
    def _drop_unclosed() -> None:
        saver = AsyncOpenPostgresCheckpointer(pool)
        del saver
        gc.collect()

    with pytest.warns(ResourceWarning, match="unclosed AsyncOpenPostgresCheckpointer"):
        _drop_unclosed()

    # A closed saver and its with_allowlist() clones emit no ResourceWarning.
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    async with AsyncOpenPostgresCheckpointer(pool, serde=strict) as owned:
        clone = owned.with_allowlist({(_Item.__module__, _Item.__qualname__)})
        assert clone is not owned
        del clone
        gc.collect()
    gc.collect()


@pytest.mark.parametrize("depth", [1, 2], ids=["clone", "clone-of-a-clone"])
async def test_a_clone_keeps_its_owner_until_both_are_gone(depth: int) -> None:
    import gc
    import warnings
    import weakref

    pool = cast("AsyncConnectionPool[AsyncConnection[Any]]", OpenPool())
    strict = JsonPlusSerializer(allowed_msgpack_modules=None)
    allow = [{(_Item.__module__, _Item.__qualname__)}, {("builtins", "complex")}]

    def only_the_clone() -> tuple[Any, weakref.ref[Any]]:
        owner = AsyncOpenPostgresCheckpointer(pool, serde=strict)
        clone: Any = owner
        for extra in allow[:depth]:
            previous, clone = clone, clone.with_allowlist(extra)
            assert clone is not previous
        return clone, weakref.ref(owner)

    with warnings.catch_warnings():
        warnings.simplefilter("error", ResourceWarning)
        clone, owner = only_the_clone()
        gc.collect()
        assert owner() is not None
        assert await clone._on_codec_thread(lambda: "ran") == "ran"

    # no reference cycle: the owner goes with the last clone, without the collector
    gc.disable()
    try:
        with pytest.warns(
            ResourceWarning, match="unclosed AsyncOpenPostgresCheckpointer"
        ):
            del clone
        assert owner() is None
    finally:
        gc.enable()
