"""Transcripts: the message lists of langgraph's beta ``TranscriptChannel`` (ADR-0067).

A ``TranscriptChannel`` hands ``put`` a ``_TranscriptWrite``: the entries this checkpoint
adds, and a pointer to the transcript they belong to. The saver stores each entry once and
keeps only the pointer, ``(transcript_id, head)``, as the channel's value. The rules are
upstream's, in the docstring of ``_TranscriptWrite``
(``langgraph/checkpoint/serde/types.py`` in ``langgraph-checkpoint`` 4.4.0).

Three tables of ours hold them; upstream never reads them:

- ``opc_transcript``: one row per transcript, with the fork point of one that is a fork;
- ``opc_transcript_entry``: one row per entry, serialized by the saver's serde and
  compressed as a pending write is;
- ``opc_transcript_ref``: one row per stored pointer, keyed as its row in
  ``checkpoint_blobs`` is. The pointer in ``checkpoint_blobs`` is serialized, so without
  this row no statement could tell which transcripts a checkpoint reads.

A put without a transcript runs none of this module's statements.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, LiteralString, NamedTuple, cast

from langgraph.checkpoint import base as _base
from langgraph.checkpoint.serde import types as _types
from psycopg import Rollback
from psycopg.rows import dict_row, tuple_row
from psycopg.types.numeric import Int4

from open_postgres_checkpointer import _connection, _patch, _sql
from open_postgres_checkpointer._errors import CheckpointerError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from langgraph.checkpoint.serde.base import SerializerProtocol
    from psycopg import AsyncConnection
    from psycopg.rows import DictRow


# ── upstream's types ────────────────────────────────────────────────────────────────────
# langgraph-checkpoint has them from 4.4.0 on, and this package also runs on 4.3. There,
# these stand in for them: no channel makes one, and the tests run the same rules on them.


class EntryShape(NamedTuple):
    seq: int
    message_id: str
    value: Any


class RefShape(NamedTuple):
    transcript_id: str
    head: int


class WriteShape(NamedTuple):
    transcript_id: str
    base: int
    head: int
    entries: Sequence[EntryShape] = ()
    parent_transcript_id: str | None = None
    fork_seq: int | None = None


class TranscriptShape(NamedTuple):
    transcript_id: str
    entries: list[EntryShape]
    has_later_entries: bool


class _ConflictError(Exception):
    pass


Entry: Final[type[EntryShape]] = getattr(_types, "_TranscriptEntry", EntryShape)
Ref: Final[type[RefShape]] = getattr(_types, "_TranscriptRef", RefShape)
Write: Final[type[WriteShape]] = getattr(_types, "_TranscriptWrite", WriteShape)
Transcript: Final[type[TranscriptShape]] = getattr(
    _types, "_Transcript", TranscriptShape
)
#: LangGraph catches this one and moves the run's messages to a fork.
TranscriptConflictError: Final[type[Exception]] = getattr(
    _base, "TranscriptConflictError", _ConflictError
)


# ── statements ──────────────────────────────────────────────────────────────────────────

# One transcript put at a time per thread and namespace, so what STATE_SQL reads still holds
# when INSERT_SQL writes. Two keys, as COPY_LOCK_SQL. ASCII "optr".
_LOCK_SQL: LiteralString = (
    "SELECT pg_advisory_xact_lock(1869640818,"
    " hashtext(%(thread_id)s::text || chr(1) || %(checkpoint_ns)s::text))"
)

# What the rules compare a put with, one row per fact, told apart by `kind`:
# - `stored`: the put's checkpoint is stored already, so the put is a replay;
# - `own` and `parent`: a pointer that checkpoint, or the put's parent, holds on one of
#   the written channels: channel, transcript, head;
# - `transcript`: a transcript the put names: its id, its parent, its fork point and its
#   last entry (a fork without one of its own ends at its fork point);
# - `entry`: an entry stored at a place this put writes: message id, transcript, seq.
_STATE_SQL: LiteralString = """
SELECT 'stored' AS kind, NULL::text AS name, NULL::text AS transcript, NULL::int AS seq,
       NULL::int AS last_seq
FROM checkpoints
WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
  AND checkpoint_id = %(checkpoint_id)s
UNION ALL
SELECT CASE WHEN c.checkpoint_id = %(checkpoint_id)s THEN 'own' ELSE 'parent' END,
       r.channel, r.transcript_id, r.head, NULL
FROM checkpoints c
CROSS JOIN unnest(%(channels)s::text[]) AS w(channel)
JOIN opc_transcript_ref r
  ON r.thread_id = c.thread_id AND r.checkpoint_ns = c.checkpoint_ns
 AND r.channel = w.channel
 AND r.version = c.checkpoint -> 'channel_versions' ->> w.channel
WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
  AND c.checkpoint_id IN (%(checkpoint_id)s, %(parent_checkpoint_id)s)
UNION ALL
SELECT 'transcript', t.transcript_id, t.parent_transcript_id, t.fork_seq,
       coalesce((SELECT max(e.seq) FROM opc_transcript_entry e
                 WHERE e.thread_id = t.thread_id AND e.checkpoint_ns = t.checkpoint_ns
                   AND e.transcript_id = t.transcript_id), t.fork_seq, 0)
FROM opc_transcript t
WHERE t.thread_id = %(thread_id)s AND t.checkpoint_ns = %(checkpoint_ns)s
  AND t.transcript_id = ANY (%(named)s::text[])
UNION ALL
SELECT 'entry', e.message_id, e.transcript_id, e.seq, NULL
FROM unnest(%(entry_transcripts)s::text[], %(entry_seqs)s::int[]) AS w(transcript_id, seq)
CROSS JOIN LATERAL (
    SELECT message_id, transcript_id, seq FROM opc_transcript_entry
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND transcript_id = w.transcript_id AND seq = w.seq
    LIMIT 1
) e
"""

# What one admitted put adds. The foreign keys are checked at the statement's end. They
# refuse an entry, a pointer or a fork whose transcript a prune deleted meanwhile.
_INSERT_SQL: LiteralString = """
WITH transcripts AS (
    INSERT INTO opc_transcript
        (thread_id, checkpoint_ns, transcript_id, parent_transcript_id, fork_seq)
    SELECT %(thread_id)s, %(checkpoint_ns)s, t.*
    FROM unnest(%(new)s::text[], %(new_parents)s::text[], %(new_fork_seqs)s::int[]) t
),
entries AS (
    INSERT INTO opc_transcript_entry
        (thread_id, checkpoint_ns, transcript_id, seq, message_id, type, blob)
    SELECT %(thread_id)s, %(checkpoint_ns)s, e.*
    FROM unnest(%(entry_transcripts)s::text[], %(entry_seqs)s::int[],
                %(message_ids)s::text[], %(types)s::text[], %(blobs)b::bytea[])
        AS e(transcript_id, seq, message_id, type, blob)
    WHERE e.transcript_id IS NOT NULL
)
INSERT INTO opc_transcript_ref
    (thread_id, checkpoint_ns, channel, version, transcript_id, head)
SELECT %(thread_id)s, %(checkpoint_ns)s, r.*
FROM unnest(%(ref_channels)s::text[], %(ref_versions)s::text[],
            %(ref_transcripts)s::text[], %(ref_heads)s::int[]) r
"""

# A transcript through `head`, its ancestors' shared entries included, in one snapshot. The
# last row, with no seq, says whether the transcript has entries of its own past `head`.
_LOAD_SQL: LiteralString = """
WITH RECURSIVE chain AS (
    SELECT transcript_id, parent_transcript_id, fork_seq, %(head)s::int AS head
    FROM opc_transcript
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND transcript_id = %(transcript_id)s
  UNION ALL
    SELECT p.transcript_id, p.parent_transcript_id, p.fork_seq, least(c.head, c.fork_seq)
    FROM chain c
    CROSS JOIN LATERAL (
        SELECT transcript_id, parent_transcript_id, fork_seq FROM opc_transcript
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND transcript_id = c.parent_transcript_id
        LIMIT 1
    ) p
)
SELECT e.seq, e.message_id, e.type, e.blob, NULL::boolean AS later
FROM chain c
CROSS JOIN LATERAL (  -- OFFSET 0: a key range per transcript, whatever the planner guesses
    SELECT seq, message_id, type, blob FROM opc_transcript_entry
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND transcript_id = c.transcript_id AND seq <= c.head
    OFFSET 0
) e
UNION ALL
SELECT NULL, NULL, NULL, NULL, EXISTS (
    SELECT 1 FROM opc_transcript_entry
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND transcript_id = %(transcript_id)s AND seq > %(head)s::int)
ORDER BY seq NULLS LAST
"""

# After a prune deleted stored values: the pointers whose value went, and then every
# transcript that no pointer reads any more, itself or through a fork. A transcript still
# read stays whole, entries past the last pointer included. Trimming those would race a
# put appending after them, and that race has no foreign key to stop it.
PRUNE_SQL: LiteralString = """
WITH RECURSIVE live AS MATERIALIZED (
    SELECT r.checkpoint_ns, r.channel, r.version, r.transcript_id
    FROM opc_transcript_ref r
    WHERE r.thread_id = %(thread_id)s
      AND EXISTS (SELECT 1 FROM checkpoint_blobs b
                  WHERE b.thread_id = r.thread_id AND b.checkpoint_ns = r.checkpoint_ns
                    AND b.channel = r.channel AND b.version = r.version)
),
kept(checkpoint_ns, transcript_id) AS (
    SELECT checkpoint_ns, transcript_id FROM live
  UNION
    SELECT t.checkpoint_ns, t.parent_transcript_id
    FROM kept k
    JOIN opc_transcript t
      ON t.thread_id = %(thread_id)s AND t.checkpoint_ns = k.checkpoint_ns
     AND t.transcript_id = k.transcript_id
    WHERE t.parent_transcript_id IS NOT NULL
),
refs AS (
    DELETE FROM opc_transcript_ref r
    WHERE r.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM live l
                      WHERE l.checkpoint_ns = r.checkpoint_ns AND l.channel = r.channel
                        AND l.version = r.version)
),
entries AS (
    DELETE FROM opc_transcript_entry e
    WHERE e.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM kept k
                      WHERE k.checkpoint_ns = e.checkpoint_ns
                        AND k.transcript_id = e.transcript_id)
)
DELETE FROM opc_transcript t
WHERE t.thread_id = %(thread_id)s
  AND NOT EXISTS (SELECT 1 FROM kept k
                  WHERE k.checkpoint_ns = t.checkpoint_ns
                    AND k.transcript_id = t.transcript_id)
"""

_HOLDS_SQL: LiteralString = (
    "SELECT EXISTS (SELECT 1 FROM opc_transcript WHERE thread_id = %(thread_id)s)"
)


# ── put ─────────────────────────────────────────────────────────────────────────────────


class _StoredEntry(NamedTuple):
    transcript_id: str
    seq: int
    message_id: str
    encoded: _patch.Encoded


@dataclass(frozen=True, slots=True)
class Pending:
    """One put's transcripts, serialized: a write per channel, and the entries they add."""

    writes: Mapping[str, WriteShape]
    versions: Mapping[str, str]
    """The new version of each written channel that has one; the others carry a pointer."""
    entries: Sequence[_StoredEntry]


def as_write(value: WriteShape | RefShape) -> WriteShape:
    """``value`` as a write; a bare pointer is a write with no entries."""
    if isinstance(value, Ref):
        return Write(value.transcript_id, value.head, value.head)
    return cast("WriteShape", value)


def serialize(
    writes: Mapping[str, WriteShape],
    versions: Mapping[str, str],
    serde: SerializerProtocol,
    config: _patch.PatchConfig,
) -> Pending:
    """Serialize and compress the entries of ``writes`` (call on the codec thread)."""
    entries: list[_StoredEntry] = []
    for w in writes.values():
        for e in w.entries:
            typ, raw = serde.dumps_typed(e.value)
            _patch.refuse_reserved_type(typ)
            encoded = _patch.encode(typ, raw, None, version="", config=config)
            entries.append(_StoredEntry(w.transcript_id, e.seq, e.message_id, encoded))
    return Pending(writes, versions, entries)


class _New(NamedTuple):
    """A transcript a put creates; the last two are None unless it is a fork."""

    transcript_id: str
    parent_transcript_id: str | None
    fork_seq: int | None


def _check(pending: Pending, rows: Sequence[DictRow]) -> list[_New] | None:
    """Hold a put to upstream's rules, given ``_STATE_SQL``'s rows.

    Returns the transcripts it creates, or None for a replay, which adds nothing. The
    checks and their order are those of ``InMemorySaver._put_transcripts``
    (``langgraph/checkpoint/memory/__init__.py`` in ``langgraph-checkpoint`` 4.4.0).
    """
    own = {r["name"]: (r["transcript"], r["seq"]) for r in rows if r["kind"] == "own"}
    parent_heads = {r["transcript"]: r["seq"] for r in rows if r["kind"] == "parent"}
    # transcript -> its fork point, or None, and its last entry's seq
    known = {
        r["name"]: (
            None if r["transcript"] is None else (r["transcript"], r["seq"]),
            r["last_seq"],
        )
        for r in rows
        if r["kind"] == "transcript"
    }
    held = {
        (r["transcript"], r["seq"]): r["name"] for r in rows if r["kind"] == "entry"
    }

    if any(r["kind"] == "stored" for r in rows):
        for channel, w in pending.writes.items():
            if own.get(channel) != (w.transcript_id, w.head):
                msg = f"a replay of this checkpoint changes the pointer on {channel!r}"
                raise ValueError(msg)
            for e in w.entries:
                if held.get((w.transcript_id, e.seq)) != e.message_id:
                    msg = (
                        f"a replay of this checkpoint changes entry {e.seq} of "
                        f"transcript {w.transcript_id}"
                    )
                    raise TranscriptConflictError(msg)
        return None

    created: list[_New] = []
    seen: set[str] = set()
    for channel, w in pending.writes.items():
        name = f"transcript {w.transcript_id}"
        versioned = channel in pending.versions
        if w.transcript_id in seen:
            msg = f"{name}: written twice in one put"
            raise ValueError(msg)
        seen.add(w.transcript_id)
        if w.entries and not versioned:
            msg = f"{name}: entries on unversioned channel {channel!r}"
            raise ValueError(msg)
        given: tuple[str, int] | None = None
        if w.parent_transcript_id is not None and w.fork_seq is not None:
            given = (w.parent_transcript_id, w.fork_seq)
        elif w.parent_transcript_id is not None or w.fork_seq is not None:
            msg = f"{name}: parent_transcript_id and fork_seq go together"
            raise ValueError(msg)

        if w.transcript_id in known:
            fork, last_seq = known[w.transcript_id]
            if given is not None and given != fork:
                msg = f"{name}: fork point {given} differs from its own, {fork}"
                raise ValueError(msg)
            if not versioned:
                if not (w.base == w.head and 0 <= w.head <= last_seq):
                    msg = (
                        f"{name}: a carried pointer must name stored entries, got head "
                        f"{w.head} of {last_seq}"
                    )
                    raise ValueError(msg)
                continue
            if w.transcript_id not in parent_heads:
                msg = f"{name}: the parent checkpoint does not point at it"
                raise ValueError(msg)
            if w.base != parent_heads[w.transcript_id]:
                msg = (
                    f"{name}: base {w.base} is not the parent checkpoint's head "
                    f"{parent_heads[w.transcript_id]}"
                )
                raise ValueError(msg)
        else:
            if not versioned:
                msg = f"{name}: a carried pointer must name a stored transcript"
                raise ValueError(msg)
            if given is not None:
                parent, fork_seq = given
                if parent not in known or not 0 <= fork_seq <= known[parent][1]:
                    msg = f"{name}: {parent} holds no entry at fork_seq {fork_seq}"
                    raise ValueError(msg)
                if parent_heads.get(parent, -1) < fork_seq:
                    msg = (
                        f"{name}: the parent checkpoint does not point at {parent} "
                        f"through fork_seq {fork_seq}"
                    )
                    raise ValueError(msg)
            if w.base != (given[1] if given else 0):
                msg = f"{name}: a new transcript starts at its fork_seq or 0, not {w.base}"
                raise ValueError(msg)
            created.append(_New(w.transcript_id, *(given or (None, None))))

        seqs = [e.seq for e in w.entries]
        if w.head < w.base or seqs != list(range(w.base + 1, w.head + 1)):
            msg = f"{name}: entries must be seqs {w.base + 1}..{w.head}, got {seqs}"
            raise ValueError(msg)
        if any((w.transcript_id, seq) in held for seq in seqs):
            msg = f"{name} already holds an entry in {w.base + 1}..{w.head}"
            raise TranscriptConflictError(msg)
    return created


async def put(
    conn: AsyncConnection[Any], pending: Pending, params: Mapping[str, Any]
) -> list[DictRow]:
    """``PUT_SQL`` with ``params`` and the put's transcripts in one transaction; returns
    ``PUT_SQL``'s rows. A put it refuses stores nothing, as one these rules refuse."""
    scope = {k: params[k] for k in ("thread_id", "checkpoint_ns")}
    for w in pending.writes.values():
        for e in w.entries:
            # typed str, but the value comes from the application's messages
            if not (isinstance(cast("object", e.message_id), str) and e.message_id):
                msg = f"transcript {w.transcript_id}: entry {e.seq} has no message_id"
                raise ValueError(msg)
    entries = {
        "entry_transcripts": [e.transcript_id for e in pending.entries],
        # Int4 keeps each statement one prepared plan, whatever the seqs' sizes
        "entry_seqs": [Int4(e.seq) for e in pending.entries],
    }
    named = {w.transcript_id for w in pending.writes.values()} | {
        w.parent_transcript_id
        for w in pending.writes.values()
        if w.parent_transcript_id is not None
    }
    stored: list[DictRow] = []
    async with (
        conn.transaction() as tx,
        conn.cursor(binary=True, row_factory=dict_row) as cur,
    ):
        # 1. Read what the rules need, and check them before anything is written.
        async with _connection.one_round_trip(conn):
            await conn.execute(_LOCK_SQL, scope)
            await cur.execute(
                _STATE_SQL,
                {
                    **scope,
                    **entries,
                    "checkpoint_id": params["checkpoint_id"],
                    "parent_checkpoint_id": params["parent_checkpoint_id"],
                    "channels": list(pending.writes),
                    "named": list(named),
                },
            )
        created = _check(pending, await cur.fetchall())
        # 2. The put itself, before the entries: it takes the thread's head row first, as
        # a delete and a sweep do, so none of them can deadlock with it.
        await cur.execute(_sql.PUT_SQL, params)
        stored = await cur.fetchall()
        if any(r["refusal"] is not None for r in stored):
            raise Rollback(tx)
        if created is None:
            return stored
        inserted = {(r["channel"], r["version"]) for r in stored}
        for channel, version in pending.versions.items():
            if (channel, version) not in inserted:
                msg = (
                    f"channel {channel!r} already holds a value at version {version}, so "
                    "its transcript pointer cannot be stored"
                )
                raise ValueError(msg)
        # 3. What the put adds.
        refs = [(k, v, pending.writes[k]) for k, v in pending.versions.items()]
        await cur.execute(
            _INSERT_SQL,
            {
                **scope,
                **entries,
                "new": [n.transcript_id for n in created],
                "new_parents": [n.parent_transcript_id for n in created],
                "new_fork_seqs": [
                    None if n.fork_seq is None else Int4(n.fork_seq) for n in created
                ],
                "message_ids": [e.message_id for e in pending.entries],
                "types": [e.encoded.typ for e in pending.entries],
                # never empty, as PUT_SQL's; the statement leaves the placeholder out
                "blobs": [e.encoded.blob for e in pending.entries] or [b""],
                "ref_channels": [k for k, _, _ in refs],
                "ref_versions": [v for _, v, _ in refs],
                "ref_transcripts": [w.transcript_id for _, _, w in refs],
                "ref_heads": [Int4(w.head) for _, _, w in refs],
            },
        )
    return stored


# ── read ────────────────────────────────────────────────────────────────────────────────


async def fetch(
    conn: AsyncConnection[Any], thread_id: str, checkpoint_ns: str, ref: RefShape
) -> list[DictRow]:
    """The rows ``load`` turns into the transcript ``ref`` points at."""
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(
            _LOAD_SQL,
            {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "transcript_id": ref.transcript_id,
                "head": Int4(ref.head),
            },
        )
        return await cur.fetchall()


def load(
    rows: Sequence[DictRow], ref: RefShape, serde: SerializerProtocol
) -> TranscriptShape:
    """Decode ``fetch``'s rows (call on the codec thread).

    Raises ``ValueError`` when fewer entries are stored than ``ref`` points at.
    """
    *stored, last = rows
    if len(stored) != ref.head:
        msg = (
            f"transcript {ref.transcript_id}: {len(stored)} entries are stored through "
            f"head {ref.head}"
        )
        raise ValueError(msg)
    entries = [
        Entry(
            r["seq"],
            r["message_id"],
            serde.loads_typed(
                _patch.decode(
                    r["type"],
                    r["blob"],
                    None,
                    f"entry {r['seq']} of transcript {ref.transcript_id}",
                )
            ),
        )
        for r in stored
    ]
    return Transcript(ref.transcript_id, entries, last["later"])


# ── what does not support transcripts yet ───────────────────────────────────────────────


async def refuse_export(conn: AsyncConnection[Any], thread_id: str) -> None:
    """Raise when ``thread_id`` holds a transcript: a bundle has no place for its entries."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_HOLDS_SQL, {"thread_id": thread_id})
        if await cur.fetchone() == (True,):
            msg = (
                f"thread {thread_id!r} holds a TranscriptChannel, whose messages an "
                "export does not carry yet; nothing was exported"
            )
            raise CheckpointerError(msg)


async def refuse_rehydrate(conn: AsyncConnection[Any]) -> None:
    """Raise when any thread holds a transcript: ``rehydrate`` cannot write one as a row
    upstream's saver reads."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            "SELECT count(DISTINCT thread_id), min(thread_id) FROM opc_transcript"
        )
        threads, first = cast("tuple[int, str | None]", await cur.fetchone())
    if threads:
        msg = (
            f"{threads} threads hold a TranscriptChannel (the first is {first!r}), whose "
            "messages rehydrate cannot yet rewrite as rows langgraph-checkpoint-postgres "
            "reads. Delete those threads with adelete_thread first, or stay on this saver"
        )
        raise CheckpointerError(msg)
