"""Our saver against upstream's for the same calls.

Seeded random operation sequences (put, put_writes with special channels, delete_thread,
retries, forks, subgraph namespaces, delta-channel shapes, a message list that grows on
each thread) go through upstream's ``AsyncPostgresSaver`` and through ours, each on its own
database.

- **Full-copies mode**: after every sequence the three data tables are
  compared row for row as ``row_to_json(row)::text``: every column, ``bytea`` as exact hex,
  ``jsonb`` in its stored form, and any column a future migration adds; the migration
  ledger is compared once at the end.
- **Patches on**: the rows differ by design, so every checkpoint of every
  thread is compared as read back: ``alist`` and each checkpoint's delta-channel history.

One call differs by design in both (ADR-0074): a root put that relies on a deleted parent,
which upstream stores with values missing. Ours must refuse exactly those, so they go to
ours alone.

Upstream runs with its two statements for a repeated call corrected (ADR-0099), see
``_corrected``. Its delta-channel history stops at a parent newer than the checkpoint asked for
and ours does not, so ``test_delta_history.py`` checks those.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import random
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, LiteralString

import pytest
from langchain_core.messages import HumanMessage
from langgraph.checkpoint.base import WRITES_IDX_MAP
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.serde.types import (
    _DeltaSnapshot,  # private, but it is what a DeltaChannel hands the saver
)
from psycopg import AsyncConnection, sql

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    PatchError,
    ThreadConflictError,
    _patch,
    _sql,
)

# a context manager, not a fixture: this test needs two databases side by side
from .conftest import _new_database, without_token

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver, CheckpointTuple

pytestmark = pytest.mark.integration

_SEQUENCES = 200
_NAMESPACES = ("", "child:a1", "child:a1|grand:b2")
_CHANNELS = ("a", "b", "msgs", "flag", "delta")
_SPECIAL = tuple(WRITES_IDX_MAP)  # __error__, __scheduled__, __interrupt__, __resume__
_TABLES: dict[str, LiteralString] = {
    "checkpoints": "thread_id, checkpoint_ns, checkpoint_id",
    "checkpoint_blobs": "thread_id, checkpoint_ns, channel, version",
    "checkpoint_writes": "thread_id, checkpoint_ns, checkpoint_id, task_id, idx",
}


@dataclass(frozen=True)
class _Op:
    kind: Literal["put", "writes", "delete"]
    args: tuple[Any, ...]


def _item(i: int) -> str:
    return hashlib.sha256(str(i).encode()).hexdigest()


class _Sequence:
    """One seeded sequence of saver calls, and a tally of the shapes it reached."""

    def __init__(self, seed: int, threads: int = 3) -> None:
        self.rng = random.Random(seed)
        self.threads = [f"s{seed}-t{i}" for i in range(threads)]
        self.ids: dict[tuple[str, str], list[str]] = {}
        self.next_id = 0
        self.version = 0
        self.grown: dict[tuple[str, str], list[str]] = {}
        self.shapes: Counter[str] = Counter()

    def _value(self) -> Any:
        rng = self.rng
        kind = rng.randrange(9)
        if kind == 0:
            return None
        if kind == 1:
            return rng.randrange(-5, 1000)
        if kind == 2:
            return rng.random()
        if kind == 3:
            return f"s{rng.randrange(100)}"
        if kind == 4:
            return rng.random() < 0.5
        if kind == 5:
            return [f"m{i}" for i in range(rng.randrange(4))]
        if kind == 6:
            return {"k": rng.randrange(10), "nested": [1, "x", None]}
        if kind == 7:
            return HumanMessage(
                content=f"hello {rng.randrange(100)}", id=str(rng.randrange(10))
            )
        self.shapes["delta_snapshot"] += 1
        return _DeltaSnapshot([f"d{i}" for i in range(rng.randrange(3))])

    def _new_version(self) -> str | int:
        self.version += 1
        if self.rng.random() < 0.05:
            self.shapes["int_version"] += 1
            return self.version
        return f"{self.version:032}.{self.rng.random():016}"

    def _put(self) -> _Op:
        rng = self.rng
        thread, ns = rng.choice(self.threads), rng.choice(_NAMESPACES)
        if ns:
            self.shapes["subgraph_ns"] += 1
        existing = self.ids.setdefault((thread, ns), [])
        parent: str | None = None
        if existing and rng.random() < 0.9:
            parent = existing[-1]
            if len(existing) > 1 and rng.random() < 0.15:
                parent = rng.choice(existing[:-1])
                self.shapes["fork"] += 1
        if existing and rng.random() < 0.1:
            checkpoint_id = rng.choice(existing)
            self.shapes["overwrite"] += 1
            if rng.random() < 0.8:
                # under an older parent, under its own id (an edit) or under none; else
                # under a newer one, mostly
                older = [i for i in existing if i < checkpoint_id]
                parent = rng.choice([*older[-2:], checkpoint_id, None])
                self.shapes["overwrite_in_order"] += 1
        else:
            self.next_id += 1
            checkpoint_id = f"{self.next_id:06}"
            existing.append(checkpoint_id)
        values = {ch: self._value() for ch in _CHANNELS if rng.random() < 0.6}
        if "msgs" in values:
            # a list that grows by one item per put on its (thread, namespace): the value
            # patches exist for, ~2.5 KB and up, of items zstd cannot shrink to nothing
            # (else a one-item patch exceeds a quarter of its base)
            grown = self.grown.setdefault((thread, ns), [_item(i) for i in range(30)])
            grown.append(_item(len(grown)))
            values["msgs"] = list(grown)
            self.shapes["grown_value"] += 1
        versions = {ch: self._new_version() for ch in values}
        for ch in _CHANNELS:
            if ch not in versions and rng.random() < 0.3:
                versions[ch] = self._new_version()  # a DeltaChannel step: no value
                self.shapes["version_without_value"] += 1
        new_versions = {ch: v for ch, v in versions.items() if rng.random() < 0.7}
        checkpoint = {
            "v": 4,
            "id": checkpoint_id,
            "ts": f"2026-11-12T00:00:{self.next_id % 60:02}+00:00",
            "channel_values": values,
            "channel_versions": versions,
            "versions_seen": {
                "node": {ch: v for ch, v in versions.items() if rng.random() < 0.5}
            },
            "updated_channels": sorted(new_versions) if rng.random() < 0.5 else None,
        }
        metadata: dict[str, Any] = {
            "source": rng.choice(["input", "loop", "update", "fork"]),
            "step": rng.randrange(-1, 50),
            "parents": {"": parent} if ns and parent else {},
        }
        if rng.random() < 0.3:
            metadata["counters_since_delta_snapshot"] = {
                "delta": [rng.randrange(5), rng.randrange(9)]
            }
        if rng.random() < 0.2:
            metadata["writes"] = {"node": {"a": 1}}  # the normalizer drops it
        if rng.random() < 0.2:
            metadata["note"] = "nul\x00stripped"  # the normalizer strips the NUL
        if rng.random() < 0.3:
            metadata.update(score=rng.random(), done=rng.random() < 0.5, none=None)
        configurable: dict[str, Any] = {"thread_id": thread, "checkpoint_ns": ns}
        if parent is not None:
            configurable["checkpoint_id"] = parent
        config: dict[str, Any] = {"configurable": configurable}
        if rng.random() < 0.3:
            configurable["user_tag"] = "tag\x00"  # copied into metadata, NUL stripped
            config["metadata"] = {"run_id": f"run-{rng.randrange(3)}"}
        return _Op("put", (config, checkpoint, metadata, new_versions))

    def _writes(self) -> _Op:
        rng = self.rng
        thread, ns = rng.choice(self.threads), rng.choice(_NAMESPACES)
        existing = self.ids.get((thread, ns), [])
        if existing and rng.random() < 0.7:
            checkpoint_id = rng.choice(existing)
        else:  # LangGraph can write before the checkpoint's own put lands
            checkpoint_id = f"{self.next_id + 1:06}"
            self.shapes["write_before_checkpoint"] += 1
        if rng.random() < 0.25:
            channels = [rng.choice(_SPECIAL) for _ in range(rng.randrange(1, 4))]
            self.shapes["all_special"] += 1
        else:
            channels = [
                rng.choice(_CHANNELS + _SPECIAL) for _ in range(rng.randrange(1, 5))
            ]
        if len([c for c in channels if c in _SPECIAL]) > len(
            {c for c in channels if c in _SPECIAL}
        ):
            self.shapes["repeated_special"] += 1
        writes = [(c, self._value()) for c in channels]
        config = {
            "configurable": {
                "thread_id": thread,
                "checkpoint_ns": ns,
                "checkpoint_id": checkpoint_id,
            }
        }
        task_id = rng.choice(["task-1", "task-2", "task-3"])
        task_path = rng.choice(["", "~0", "~1", "~0|child:a1"])
        return _Op("writes", (config, writes, task_id, task_path))

    def _rewrite(self, op: _Op) -> _Op:
        """The same keys as ``op`` with values, and a task path, no earlier write held.

        An existing (checkpoint, task, idx) is overwritten when its channel is special and
        keeps its first value otherwise; a retry's identical bytes cannot tell the two apart.
        """
        config, writes, task_id, _ = op.args
        special = {c in _SPECIAL for c, _ in writes}
        kind = (
            "mixed"
            if len(special) == 2
            else "special"
            if True in special
            else "regular"
        )
        self.shapes[f"{kind}_rewrite"] += 1
        fresh = [(c, f"rewrite-{i}") for i, (c, _) in enumerate(writes)]
        return _Op("writes", (config, fresh, task_id, "~rewritten"))

    def ops(self) -> list[_Op]:
        out: list[_Op] = []
        for _ in range(self.rng.randrange(15, 31)):
            r = self.rng.random()
            if out and r < 0.08:
                out.append(out[-1])  # a retried call
                self.shapes["retry"] += 1
            elif r < 0.12:
                out.append(_Op("delete", (self.rng.choice(self.threads),)))
                self.shapes["delete_thread"] += 1
            elif r < 0.55:
                out.append(self._put())
            else:
                out.append(self._writes())
                # right after, so no delete_thread removes the keys in between
                if self.rng.random() < 0.25:
                    out.append(self._rewrite(out[-1]))
        return out


async def _apply(saver: BaseCheckpointSaver[Any], op: _Op) -> None:
    args = copy.deepcopy(op.args)  # neither saver may see what the other did to them
    if op.kind == "put":
        await saver.aput(args[0], args[1], args[2], args[3])
    elif op.kind == "writes":
        await saver.aput_writes(args[0], args[1], args[2], args[3])
    else:
        await saver.adelete_thread(args[0])


class _RootPuts:
    """The root checkpoints stored so far, to tell which puts ours must refuse."""

    def __init__(self) -> None:
        self.stored: dict[str, list[str]] = {}  # by thread, the head last

    def refuses(self, op: _Op) -> bool:
        """Whether ``op`` relies on a root parent that is gone; otherwise it is recorded."""
        if op.kind == "delete":
            self.stored.pop(op.args[0], None)
        if op.kind != "put" or op.args[0]["configurable"]["checkpoint_ns"]:
            return False
        config, checkpoint, _, new_versions = op.args
        parent = config["configurable"].get("checkpoint_id")
        ids = self.stored.setdefault(config["configurable"]["thread_id"], [])
        if (
            parent is not None
            and parent not in ids
            and ids[-1:] != [checkpoint["id"]]  # a retry of the put that made the head
            and not checkpoint["channel_versions"].keys() <= new_versions.keys()
        ):
            return True
        ids.append(checkpoint["id"])
        return False


def _corrected(theirs: AsyncPostgresSaver) -> AsyncPostgresSaver:
    """Upstream's saver, but a repeated call does as LangGraph's in-memory saver: a
    checkpoint takes its new parent (langchain-ai/langgraph#10078), unless the put edits a
    stored one under its own id or none; of a task's writes exactly those to special
    channels are replaced, with their task path (#10077, #10078)."""
    put = _sub(
        theirs.UPSERT_CHECKPOINTS_SQL,
        "metadata = EXCLUDED.metadata;",
        """metadata = EXCLUDED.metadata,
           parent_checkpoint_id = CASE
               WHEN EXCLUDED.parent_checkpoint_id <> EXCLUDED.checkpoint_id
               THEN EXCLUDED.parent_checkpoint_id
               ELSE checkpoints.parent_checkpoint_id END;""",
    )
    writes = _sub(
        theirs.INSERT_CHECKPOINT_WRITES_SQL,
        "DO NOTHING",
        """DO UPDATE SET task_path = EXCLUDED.task_path, channel = EXCLUDED.channel,
           type = EXCLUDED.type, blob = EXCLUDED.blob WHERE EXCLUDED.idx < 0""",
    )
    vars(theirs).update(
        UPSERT_CHECKPOINTS_SQL=put,
        UPSERT_CHECKPOINT_WRITES_SQL=writes,
        INSERT_CHECKPOINT_WRITES_SQL=writes,
    )
    return theirs


async def _apply_both(
    theirs: BaseCheckpointSaver[Any],
    ours: BaseCheckpointSaver[Any],
    sequence: _Sequence,
) -> None:
    """Every op of ``sequence`` to both savers, each op on both at once (two databases),
    but for the puts only ours refuses."""
    puts = _RootPuts()
    for op in sequence.ops():
        if puts.refuses(op):
            sequence.shapes["refused"] += 1
            with pytest.raises(ThreadConflictError):
                await _apply(ours, op)
        else:
            await asyncio.gather(_apply(theirs, op), _apply(ours, op))


async def _rows(conn: AsyncConnection[Any], prefix: str) -> dict[str, list[str]]:
    rows: dict[str, list[str]] = {}
    for table, key in _TABLES.items():
        cur = await conn.execute(
            sql.SQL(
                "SELECT row_to_json(t)::text FROM {} t WHERE thread_id LIKE %s ORDER BY {}"
            ).format(sql.Identifier(table), sql.SQL(key)),
            (f"{prefix}-%",),
        )
        rows[table] = [r[0] for r in await cur.fetchall()]
    return rows


@pytest.fixture
async def two_databases(postgres_uri: str) -> AsyncIterator[tuple[str, str]]:
    async with (
        _new_database(postgres_uri, "diff_upstream") as theirs,
        _new_database(postgres_uri, "diff_ours") as ours,
    ):
        yield theirs, ours


async def _compare(uris: tuple[str, str], sequences: int) -> Counter[str]:
    """Run ``sequences`` seeds through both savers; assert each seed's rows match.

    Ours runs in full-copies mode, whose rows are upstream's. Returns the shapes reached,
    and ``rows_compared``.
    """
    theirs_uri, ours_uri = uris
    shapes: Counter[str] = Counter()
    async with (
        AsyncPostgresSaver.from_conn_string(theirs_uri) as theirs,
        AsyncOpenPostgresCheckpointer.from_conn_string(
            ours_uri, full_copies_only=True
        ) as ours,
        await AsyncConnection.connect(theirs_uri, autocommit=True) as theirs_conn,
        await AsyncConnection.connect(ours_uri, autocommit=True) as ours_conn,
    ):
        await _corrected(theirs).setup()
        await ours.setup()
        for seed in range(sequences):
            sequence = _Sequence(seed)
            await _apply_both(theirs, ours, sequence)
            shapes.update(sequence.shapes)
            theirs_rows = await _rows(theirs_conn, f"s{seed}")
            assert await _rows(ours_conn, f"s{seed}") == theirs_rows, f"seed {seed}"
            shapes["rows_compared"] += sum(len(r) for r in theirs_rows.values())
        migrations = (
            "SELECT row_to_json(m)::text FROM checkpoint_migrations m ORDER BY v"
        )
        assert (
            await (await ours_conn.execute(migrations)).fetchall()
            == await (await theirs_conn.execute(migrations)).fetchall()
        )
    return shapes


def _out_of_order(target: CheckpointTuple, listed: list[CheckpointTuple]) -> str | None:
    """Why upstream's walk up the parent chain from ``target`` is no reference: the chain
    comes back to a checkpoint it already passed (``cyclic``), or reaches one newer than
    ``target``, where upstream's ends (``newer``).

    Skips more than it must: either walk ends before that when every channel is seeded.
    Never less: a walk that hangs upstream passes a loop.
    """
    conf = target.config.get("configurable", {})
    parent_of = {
        t.config.get("configurable", {})["checkpoint_id"]: (t.parent_config or {})
        .get("configurable", {})
        .get("checkpoint_id")
        for t in listed
        if t.config.get("configurable", {})["checkpoint_ns"] == conf["checkpoint_ns"]
    }
    seen: set[str] = set()
    current: str | None = conf["checkpoint_id"]
    while current is not None and current in parent_of:
        if current > conf["checkpoint_id"]:
            return "newer"
        if current in seen:
            return "cyclic"
        seen.add(current)
        current = parent_of[current]
    return None


async def _compare_values(uris: tuple[str, str], sequences: int) -> Counter[str]:
    """Run ``sequences`` seeds through both savers, ours with patches on; assert every
    checkpoint of each seed reads back as upstream's does.

    Returns the shapes reached, ``checkpoints_compared`` and ``patches`` (patch rows ours
    stored).
    """
    theirs_uri, ours_uri = uris
    shapes: Counter[str] = Counter()
    async with (
        AsyncPostgresSaver.from_conn_string(theirs_uri) as theirs,
        AsyncOpenPostgresCheckpointer.from_conn_string(ours_uri) as ours,
        await AsyncConnection.connect(ours_uri, autocommit=True) as ours_conn,
    ):
        await _corrected(theirs).setup()
        await ours.setup()
        for seed in range(sequences):
            # one thread: its namespaces then see several puts each, and so patches
            sequence = _Sequence(seed, threads=1)
            await _apply_both(theirs, ours, sequence)
            shapes.update(sequence.shapes)
            for thread in sequence.threads:
                config: RunnableConfig = {"configurable": {"thread_id": thread}}
                theirs_listed = [t async for t in theirs.alist(config)]
                assert [
                    without_token(t) async for t in ours.alist(config)
                ] == theirs_listed, f"seed {seed}"
                for t in theirs_listed:
                    if why := _out_of_order(t, theirs_listed):
                        shapes[f"{why}_walk_skipped"] += 1
                        continue
                    theirs_history = await theirs.aget_delta_channel_history(
                        config=t.config, channels=_CHANNELS
                    )
                    assert (
                        await ours.aget_delta_channel_history(
                            config=t.config, channels=_CHANNELS
                        )
                        == theirs_history
                    ), f"seed {seed}"
                    shapes["histories_compared"] += 1
                    shapes["history_writes"] += any(
                        h["writes"] for h in theirs_history.values()
                    )
                    shapes["history_seeds"] += any(
                        "seed" in h for h in theirs_history.values()
                    )
                shapes["checkpoints_compared"] += len(theirs_listed)
        cur = await ours_conn.execute(
            "SELECT count(*) FROM checkpoint_blobs WHERE type LIKE %s",
            (_patch.PATCH_PREFIX + "%",),
        )
        row = await cur.fetchone()
        shapes["patches"] = row[0] if row else 0
    return shapes


async def test_random_operation_sequences_write_the_same_rows_as_upstream(
    two_databases: tuple[str, str],
) -> None:
    shapes = await _compare(two_databases, _SEQUENCES)

    # the comparison is only as strong as the shapes it reached (wiki: guard tests must
    # be able to fail); each floor is well under what 200 seeds produce
    print(f"[differential] {dict(sorted(shapes.items()))}")  # noqa: T201
    reached = {
        shape: shapes[shape]
        for shape in (
            "fork",
            "overwrite",
            "subgraph_ns",
            "version_without_value",
            "delta_snapshot",
            "write_before_checkpoint",
            "all_special",
            "repeated_special",
            "special_rewrite",
            "mixed_rewrite",
            "regular_rewrite",
            "retry",
            "delete_thread",
            "int_version",
            "grown_value",
        )
    }
    assert min(reached.values()) >= 20, reached
    assert shapes["rows_compared"] >= 5_000  # 7,492 measured at 200 sequences
    assert shapes["refused"] >= 10, shapes  # 20 measured


async def test_random_operation_sequences_read_back_as_upstreams_with_patches_on(
    two_databases: tuple[str, str],
) -> None:
    shapes = await _compare_values(two_databases, _SEQUENCES)

    print(f"[differential, values] {dict(sorted(shapes.items()))}")  # noqa: T201
    # floors well under what 200 seeds produce: the comparison must have met patches
    assert shapes["patches"] >= 100, shapes  # 145 measured at 200 sequences
    assert shapes["checkpoints_compared"] >= 1_000, shapes
    # the history comparison met writes and seeds (298 / 607 measured) and skipped few
    # loops and newer parents
    assert min(shapes["history_writes"], shapes["history_seeds"]) >= 100, shapes
    skipped = shapes["cyclic_walk_skipped"] + shapes["newer_walk_skipped"]
    assert skipped <= shapes["histories_compared"] // 20, shapes


def _flipped(blob: str) -> str:
    """SQL for ``blob`` with the low bit of its first byte flipped (empty stays empty)."""
    return (
        f"CASE WHEN length({blob}) > 0"
        f" THEN set_byte({blob}, 0, get_byte({blob}, 0) # 1) ELSE {blob} END"
    )


_SPECIAL_ONLY = "WHERE EXCLUDED.idx < 0"


def _sub(statement: str, old: str, new: str) -> str:
    # the sabotage must land, or it proves nothing
    assert statement.count(old) == 1, old
    return statement.replace(old, new)


@pytest.mark.parametrize(
    "sabotage",
    [
        pytest.param(
            {"PUT_SQL": ("b.type, b.blob", f"b.type, {_flipped('b.blob')}")},
            id="flip-a-stored-blob-byte",
        ),
        pytest.param(
            {
                name: ("w.type, w.blob", f"w.type, {_flipped('w.blob')}")
                for name in ("UPSERT_WRITES_SQL", "INSERT_WRITES_SQL")
            },
            id="flip-a-write-blob-byte",
        ),
        pytest.param(
            {"UPSERT_WRITES_SQL": (_SPECIAL_ONLY, "WHERE FALSE")},
            id="special-writes-keep-the-first-value",
        ),
        pytest.param(
            {"UPSERT_WRITES_SQL": (_SPECIAL_ONLY, "")},
            id="regular-writes-beside-a-special-one-take-the-last-value",
        ),
        pytest.param(
            {"UPSERT_WRITES_SQL": (", task_path = EXCLUDED.task_path", "")},
            id="special-writes-keep-the-first-task-path",
        ),
        pytest.param(
            # the writes' own conflict clause, not the head row's
            {
                "INSERT_WRITES_SQL": (
                    "idx)\n    DO NOTHING",
                    "idx)\n    DO UPDATE SET type = EXCLUDED.type, blob = EXCLUDED.blob",
                )
            },
            id="regular-writes-take-the-last-value",
        ),
        pytest.param(
            {
                "PUT_SQL": (
                    "nullif(%(parent_checkpoint_id)s, %(checkpoint_id)s)",
                    "NULL",
                )
            },
            id="a-repeated-put-keeps-the-first-parent",
        ),
        pytest.param(
            {
                "PUT_SQL": (
                    "nullif(%(parent_checkpoint_id)s, %(checkpoint_id)s)",
                    "%(parent_checkpoint_id)s",
                )
            },
            id="an-edited-checkpoint-becomes-its-own-parent",
        ),
    ],
)
async def test_differential_reports_a_sabotaged_saver(
    two_databases: tuple[str, str],
    monkeypatch: pytest.MonkeyPatch,
    sabotage: dict[str, tuple[str, str]],
) -> None:
    for name, (old, new) in sabotage.items():
        monkeypatch.setattr(_sql, name, _sub(getattr(_sql, name), old, new))

    with pytest.raises(AssertionError, match=r"^seed \d+"):
        await _compare(two_databases, 40)


def _read_a_patch_as_its_base(monkeypatch: pytest.MonkeyPatch) -> None:
    """A silent wrong value: each patch reads back as the full copy it was made against."""
    real = _patch.Stored.raw

    def stale(self: _patch.Stored, key: _patch.Key) -> tuple[str, bytes]:
        return real(self, self.base_key(key))

    monkeypatch.setattr(_patch.Stored, "raw", stale)


def _write_no_side_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patches stored without the row that names their base."""
    old = "JOIN unnest((SELECT %(patch_channels)s::text[])"
    monkeypatch.setattr(
        _sql,
        "PUT_SQL",
        _sub(_sql.PUT_SQL, old, "JOIN unnest(ARRAY[]::text[]"),
    )


@pytest.mark.parametrize(
    "sabotage",
    [
        pytest.param(_read_a_patch_as_its_base, id="patch-reads-as-its-base"),
        pytest.param(_write_no_side_rows, id="no-side-rows"),
    ],
)
async def test_values_differential_reports_a_sabotaged_saver(
    two_databases: tuple[str, str],
    monkeypatch: pytest.MonkeyPatch,
    sabotage: Callable[[pytest.MonkeyPatch], None],
) -> None:
    sabotage(monkeypatch)

    # 40 sequences store ~30 patches; 10 can store none
    with pytest.raises((AssertionError, PatchError)):
        await _compare_values(two_databases, 40)
