"""SQL statements for ``open_postgres_checkpointer.ext``."""

from __future__ import annotations

from typing import LiteralString

from langgraph.checkpoint.serde.types import ERROR, INTERRUPT, RESUME, TASKS

from open_postgres_checkpointer import _sql as _core_sql

# ── aget_latest_tuples ──────────────────────────────────────────────────────────────────

# Latest checkpoint per requested thread in one namespace.
_LATEST_OF_THREADS: LiteralString = """
    SELECT c.thread_id, c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id,
           c.checkpoint, c.metadata
    FROM unnest(%(thread_ids)s::text[]) AS t(thread_id)
    CROSS JOIN LATERAL (
        SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
               checkpoint, metadata
        FROM checkpoints x
        WHERE x.thread_id = t.thread_id AND x.checkpoint_ns = %(checkpoint_ns)s
        ORDER BY x.checkpoint_id DESC
        LIMIT 1
    ) c"""

# Decoded through core `_load_page`.
LATEST_TUPLES_SQL: LiteralString = _core_sql._read_sql(  # pyright: ignore[reportPrivateUsage]
    _LATEST_OF_THREADS
)


# ── aget_channel_values / aget_latest_channel_values ────────────────────────────────────


def _channel_columns(ch: LiteralString) -> LiteralString:
    """What checkpoint ``c`` says of the channel ``ch``: its version, a value kept inside the
    checkpoint, and whether LangGraph replays it as a ``DeltaChannel``."""
    return f"""c.checkpoint -> 'channel_versions' ->> {ch} AS version,
           c.checkpoint -> 'channel_values' -> {ch} AS inline,
           coalesce((c.checkpoint -> 'channel_values') ? {ch}, FALSE) AS has_inline,
           coalesce(
               jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'
               AND (c.metadata -> 'counters_since_delta_snapshot') ? {ch},
               FALSE
           ) AS is_delta"""


def _channel_values_sql(page: LiteralString) -> LiteralString:
    """Single-statement fetch of only the requested channels' inline values and blobs
    (plus any patch bases) for the checkpoints ``page`` selects, at most one per thread.

    Each thread has a ``c`` row per requested channel, and none when it has no checkpoint.
    A base that ``%(held_threads)s``/``%(held_channels)s``/``%(held_versions)s`` name comes
    back with a NULL ``blob``: the caller holds it in the base cache. Unlike core's
    ``_read_sql`` this sends a named value's own bytes, and no ``xmin``."""
    bases = _core_sql._with_bases(skip=True)  # pyright: ignore[reportPrivateUsage]
    return f"""
WITH cp AS MATERIALIZED ({page}
),
wanted_ch AS (
    SELECT ch FROM unnest(%(channels)s::text[]) AS u(ch)
),
vers AS MATERIALIZED (
    SELECT c.thread_id, c.checkpoint_ns, w.ch AS channel,
           {_channel_columns("w.ch")}
    FROM cp c
    CROSS JOIN wanted_ch w
),
keys AS (
    SELECT thread_id, checkpoint_ns, channel, version FROM vers WHERE version IS NOT NULL
),
{bases}
SELECT 'c'::text AS kind, v.thread_id, v.channel, v.version, v.inline, v.has_inline, v.is_delta,
       NULL::text AS type, NULL::bytea AS blob, NULL::text AS base_version
FROM vers v
UNION ALL
SELECT 'b'::text AS kind, k.thread_id, k.channel, bl.version, NULL::jsonb, FALSE, FALSE,
       bl.type,
       CASE WHEN k.is_base_only AND EXISTS (
           SELECT 1 FROM unnest(%(held_threads)s::text[], %(held_channels)s::text[],
                                %(held_versions)s::text[])
               AS h(thread_id, channel, version)
           WHERE h.thread_id = k.thread_id AND h.channel = k.channel
             AND h.version = k.version
       ) THEN NULL::bytea ELSE bl.blob END,
       k.base_version
FROM wanted k
CROSS JOIN LATERAL (
    SELECT version, type, blob FROM checkpoint_blobs
    WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel AND version = k.version
    LIMIT 1
) bl
"""  # noqa: S608 -- interpolates only fixed predicates


_ONE_THREAD: LiteralString = """
    SELECT thread_id, checkpoint_ns, checkpoint, metadata
    FROM checkpoints
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s"""
CHANNEL_VALUES_BY_ID_SQL: LiteralString = _channel_values_sql(
    _ONE_THREAD + " AND checkpoint_id = %(checkpoint_id)s"
)
CHANNEL_VALUES_LATEST_SQL: LiteralString = _channel_values_sql(
    _ONE_THREAD + " ORDER BY checkpoint_id DESC LIMIT 1"
)
CHANNEL_VALUES_LATEST_OF_THREADS_SQL: LiteralString = _channel_values_sql(
    _LATEST_OF_THREADS
)


# ── afork_thread ────────────────────────────────────────────────────────────────────────

_FORK_WRITES = _core_sql.copy_rows_sql(
    "selected_checkpoints",
    "selected_blobs",
    "selected_writes",
    "needed_patches",
    where="TRUE",
    head_id="%(checkpoint_id)s",
)

# What both forks start from: the refusals, and the ids of the fork point's lineage, in the
# root namespace (`root_ids`) and in the subgraphs' (`sub_ids`).
_FORK_LINEAGE: LiteralString = f"""state AS (
    SELECT {_core_sql.TARGET_OCCUPIED},
           NOT EXISTS (
               SELECT 1 FROM checkpoints
               WHERE thread_id = %(source)s AND checkpoint_ns = ''
                 AND checkpoint_id = %(checkpoint_id)s
           ) AS missing,
           EXISTS (SELECT 1 FROM opc_patching_off) AS patching_off
),
root_walk(depth, checkpoint_id, parent_checkpoint_id) AS (
    SELECT 0, c.checkpoint_id, c.parent_checkpoint_id
    FROM checkpoints c
    WHERE c.thread_id = %(source)s AND c.checkpoint_ns = ''
      AND c.checkpoint_id = %(checkpoint_id)s
      AND NOT (SELECT occupied FROM state)
  UNION ALL
    SELECT w.depth + 1, c.checkpoint_id, c.parent_checkpoint_id
    FROM root_walk w
    -- a primary-key probe per hop: a generic plan that guesses a thread at a few rows
    -- otherwise reads every root checkpoint up to the fork point at every hop
    CROSS JOIN LATERAL (
        SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(source)s AND checkpoint_ns = ''
          AND checkpoint_id = w.parent_checkpoint_id
          -- not a newer parent (`_OLDER_PARENTS`)
          AND checkpoint_id <= %(checkpoint_id)s
        LIMIT 1
    ) c
    WHERE w.parent_checkpoint_id IS NOT NULL
      AND (
          w.depth < 256
          OR w.depth < (
              SELECT count(*) FROM checkpoints
              WHERE thread_id = %(source)s AND checkpoint_ns = ''
          )
      )
),
root_ids AS MATERIALIZED (
    SELECT DISTINCT checkpoint_id FROM root_walk
),
sub_walk(checkpoint_ns, checkpoint_id, parent_checkpoint_id) AS (
    -- a subgraph checkpoint names the root checkpoint its task ran from; under
    -- durability="exit" that one is never stored, and the first stored root checkpoint
    -- at or after it is its run's
    SELECT c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id
    FROM checkpoints c
    WHERE %(include_subgraphs)s
      AND c.thread_id = %(source)s
      AND c.checkpoint_ns <> ''
      AND (
          SELECT r.checkpoint_id FROM checkpoints r
          WHERE r.thread_id = %(source)s AND r.checkpoint_ns = ''
            AND r.checkpoint_id >= c.metadata -> 'parents' ->> ''
          ORDER BY r.checkpoint_id
          LIMIT 1
      ) IN (SELECT checkpoint_id FROM root_ids)
  UNION
    -- and each one's own ancestors in its namespace: a DeltaChannel replays from them
    SELECT c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id
    FROM sub_walk w
    -- a primary-key probe per hop, as in `root_walk`
    CROSS JOIN LATERAL (
        SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(source)s AND checkpoint_ns = w.checkpoint_ns
          AND checkpoint_id = w.parent_checkpoint_id
        LIMIT 1
    ) c
),
sub_ids AS MATERIALIZED (
    SELECT checkpoint_ns, checkpoint_id FROM sub_walk
),"""  # noqa: S608 -- interpolates only this module's fixed fragments


def _fork_sql(
    lineage: LiteralString, checkpoints: LiteralString, writes: LiteralString
) -> LiteralString:
    """Copy the checkpoints and writes that the CTEs ``checkpoints`` and ``writes`` select,
    with every value those checkpoints name, into an unoccupied ``target`` thread in one
    snapshot statement. Carries patches as patches and sets a fresh head row at
    `checkpoint_id`."""
    return f"""
WITH RECURSIVE {lineage}
{checkpoints}
named_blobs AS (
    SELECT DISTINCT c.checkpoint_ns, v.key AS channel, v.value AS version
    FROM selected_checkpoints c
    CROSS JOIN LATERAL jsonb_each_text(c.checkpoint -> 'channel_versions') v
),
needed_patches AS MATERIALIZED (
    SELECT p.checkpoint_ns, p.channel, p.version, p.base_version
    FROM named_blobs n
    JOIN opc_blob_patch p
      ON p.thread_id = %(source)s AND p.checkpoint_ns = n.checkpoint_ns
     AND p.channel = n.channel AND p.version = n.version
),
needed_blobs AS MATERIALIZED (
    SELECT checkpoint_ns, channel, version FROM named_blobs
    UNION
    SELECT checkpoint_ns, channel, base_version FROM needed_patches
),
selected_blobs AS MATERIALIZED (
    SELECT b.checkpoint_ns, b.channel, b.version, b.type, b.blob
    FROM needed_blobs n
    JOIN checkpoint_blobs b
      ON b.thread_id = %(source)s AND b.checkpoint_ns = n.checkpoint_ns
     AND b.channel = n.channel AND b.version = n.version
),
{writes}
refusal AS (
    SELECT s.occupied,
           s.missing,
           s.patching_off AND (
               EXISTS (SELECT 1 FROM selected_blobs WHERE type LIKE 'opc:%%')
               OR EXISTS (SELECT 1 FROM selected_writes WHERE type LIKE 'opc:%%')
           ) AS refused
    FROM state s
),
go AS (SELECT NOT (occupied OR missing OR refused) AS go FROM refusal),
{_FORK_WRITES}
SELECT r.occupied, r.refused,
       (SELECT count(*) FROM copied_checkpoints) + (SELECT count(*) FROM copied_blobs)
       + (SELECT count(*) FROM copied_writes) AS copied,
       r.missing
FROM refusal r
"""  # noqa: S608 -- interpolates only core's and this module's fixed fragments


# A source thread's root parent chain up to `checkpoint_id` (plus, when
# `include_subgraphs` is true, the subgraph checkpoints whose run's root checkpoint is in
# that chain, with their ancestors in their namespace).
FORK_THREAD_SQL: LiteralString = _fork_sql(
    _FORK_LINEAGE,
    """selected_checkpoints AS MATERIALIZED (
    SELECT c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id, c.type,
           c.checkpoint, c.metadata
    FROM checkpoints c
    WHERE c.thread_id = %(source)s
      AND (
          (c.checkpoint_ns = '' AND c.checkpoint_id IN (SELECT checkpoint_id FROM root_ids))
          OR (c.checkpoint_ns, c.checkpoint_id)
             IN (SELECT checkpoint_ns, checkpoint_id FROM sub_ids)
      )
),""",
    """selected_writes AS MATERIALIZED (
    SELECT w.checkpoint_ns, w.checkpoint_id, w.task_id, w.task_path, w.idx,
           w.channel, w.type, w.blob
    FROM checkpoint_writes w
    WHERE w.thread_id = %(source)s
      AND (
          (w.checkpoint_ns = '' AND w.checkpoint_id IN (SELECT checkpoint_id FROM root_ids))
          OR (w.checkpoint_ns, w.checkpoint_id)
             IN (SELECT checkpoint_ns, checkpoint_id FROM sub_ids)
      )
),""",
)


# The fork point, and in each subgraph namespace of its lineage the newest checkpoint: one a
# run goes on from. A call's namespace has its task's id after a ":", and only the calls the
# fork point itself started can go on (as `aprune` keeps them).
_SHALLOW_STARTS: LiteralString = """starts AS MATERIALIZED (
    SELECT ''::text AS checkpoint_ns, checkpoint_id FROM root_walk WHERE depth = 0
  UNION ALL
    SELECT c.checkpoint_ns, c.checkpoint_id
    FROM (
        SELECT checkpoint_ns, max(checkpoint_id) AS checkpoint_id FROM sub_ids
        GROUP BY checkpoint_ns
    ) newest
    CROSS JOIN LATERAL (
        SELECT checkpoint_ns, checkpoint_id, metadata FROM checkpoints
        WHERE thread_id = %(source)s AND checkpoint_ns = newest.checkpoint_ns
          AND checkpoint_id = newest.checkpoint_id
        LIMIT 1
    ) c
    WHERE strpos(c.checkpoint_ns, ':') = 0
       OR c.metadata -> 'parents' ->> '' = %(checkpoint_id)s
)"""

# `walk_sql`'s `stop` for a walk that must not go on to a parent newer than its start, as a
# lagging clock leaves one. A thread's latest checkpoint is the one with the highest id: in a
# fork that would be this parent and not the fork point, and a rewind deletes it.
_OLDER_PARENTS: LiteralString = " AND w.parent_checkpoint_id <= w.target"

# The ancestors each start's DeltaChannel history walks through, for the channels core's
# RETAIN_CHAINS_SQL walks for, by the same rule, but for `_OLDER_PARENTS`. Core's walk names
# the source thread `%(thread_id)s`.
_SHALLOW_WALK: LiteralString = (
    _core_sql.walk_sql(
        """
    SELECT c.checkpoint_ns, 0, c.checkpoint_id, c.parent_checkpoint_id,
           ARRAY(SELECT ch
                 FROM jsonb_object_keys(c.metadata -> 'counters_since_delta_snapshot') ch
                 WHERE c.checkpoint -> 'channel_versions' ? ch),
           c.checkpoint_id
    FROM starts s
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = s.checkpoint_ns
     AND c.checkpoint_id = s.checkpoint_id
    WHERE jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'""",
        stop=_OLDER_PARENTS,
    )
    .strip()
    .removeprefix("WITH RECURSIVE ")
)

# The checkpoints a shallow fork copies (`kept`): `starts`, the ancestors their DeltaChannel
# history walks through, and before format v4 the parent holding a start's pending sends.
_SHALLOW_LINEAGE: LiteralString = f"""{_SHALLOW_WALK},
{_FORK_LINEAGE}
{_SHALLOW_STARTS},
kept AS MATERIALIZED (
    SELECT checkpoint_ns, checkpoint_id FROM starts
  UNION
    SELECT checkpoint_ns, checkpoint_id FROM walk
  UNION
    SELECT c.checkpoint_ns, c.parent_checkpoint_id
    FROM starts s
    JOIN checkpoints c
      ON c.thread_id = %(source)s AND c.checkpoint_ns = s.checkpoint_ns
     AND c.checkpoint_id = s.checkpoint_id
    WHERE (c.checkpoint ->> 'v')::int < 4 AND EXISTS (
        SELECT 1 FROM checkpoint_writes w
        WHERE w.thread_id = %(source)s AND w.checkpoint_ns = c.checkpoint_ns
          AND w.checkpoint_id = c.parent_checkpoint_id AND w.channel = '{TASKS}'
    )
),"""  # noqa: S608 -- interpolates only core's and this module's fixed fragments

# Only the fork point and what continuing from it reads. A copied checkpoint whose parent is
# not copied has none, as after `aprune`.
FORK_THREAD_SHALLOW_SQL: LiteralString = _fork_sql(
    _SHALLOW_LINEAGE,
    """selected_checkpoints AS MATERIALIZED (
    SELECT c.checkpoint_ns, c.checkpoint_id, p.checkpoint_id AS parent_checkpoint_id,
           c.type, c.checkpoint, c.metadata
    FROM kept k
    JOIN checkpoints c
      ON c.thread_id = %(source)s AND c.checkpoint_ns = k.checkpoint_ns
     AND c.checkpoint_id = k.checkpoint_id
    LEFT JOIN kept p
      ON p.checkpoint_ns = c.checkpoint_ns AND p.checkpoint_id = c.parent_checkpoint_id
),""",
    """selected_writes AS MATERIALIZED (
    SELECT w.checkpoint_ns, w.checkpoint_id, w.task_id, w.task_path, w.idx,
           w.channel, w.type, w.blob
    FROM kept k
    JOIN checkpoint_writes w
      ON w.thread_id = %(source)s AND w.checkpoint_ns = k.checkpoint_ns
     AND w.checkpoint_id = k.checkpoint_id
),""",
)


# ── arewind_thread ──────────────────────────────────────────────────────────────────────
# One READ COMMITTED transaction: give the thread a head row if it has none, lock it with
# core's DELETE_LOCK_SQL, then REWIND_HOLD_SQL, REWIND_DELETE_SQL and core's
# RETAIN_DELETE_SQL.

# Sent first. On a thread without a head row, a run's first put holds the checkpoint it goes
# on from while it adds the row (core's GENERATION_0_PUT_SQL). Adding the row first and deleting
# that checkpoint after would deadlock with it.
REWIND_ROOTS_SQL: LiteralString = """
SELECT 1 FROM checkpoints WHERE thread_id = %(thread_id)s AND checkpoint_ns = ''
    AND NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s)
FOR UPDATE
"""

# So a thread only upstream wrote has a row to lock, and to refuse stale runs with.
REWIND_HEAD_SQL: LiteralString = """
INSERT INTO opc_thread_head (thread_id, head_id, seq) VALUES (%(thread_id)s, NULL, 0)
ON CONFLICT (thread_id) DO NOTHING
"""

# Whether checkpoint `c` was saved after the target. By id, as LangGraph's replay picks the
# subgraph checkpoint to go back to (`_internal/_replay.py`). A subgraph's also when its task
# ran from the target or a newer root checkpoint: ids are ordered only within one process.
_SAVED_AFTER: LiteralString = """(c.checkpoint_id > %(checkpoint_id)s
        OR (c.checkpoint_ns <> ''
            AND coalesce(c.metadata -> 'parents' ->> '' >= %(checkpoint_id)s, FALSE)))"""

# The checkpoints the next run goes on from: the target, and the latest one left of each
# subgraph with a history of its own. A call's namespace has its task's id after a ":", and
# no later run enters it again.
_REWIND_TIPS: LiteralString = f"""
    SELECT DISTINCT ON (c.checkpoint_ns) c.checkpoint_ns, c.checkpoint_id,
           c.parent_checkpoint_id, c.checkpoint, c.metadata
    FROM checkpoints c
    WHERE c.thread_id = %(thread_id)s AND strpos(c.checkpoint_ns, ':') = 0
      AND NOT {_SAVED_AFTER}
    ORDER BY c.checkpoint_ns, c.checkpoint_id DESC"""  # noqa: S608 -- this module's fixed fragments

# The DeltaChannels a prune walks for from checkpoint `c`.
_COUNTED_CHANNELS: LiteralString = _core_sql._RETAIN_CHANNELS  # pyright: ignore[reportPrivateUsage]

# The ones whose value at `c` is replayed from its ancestors: not those `c` itself has a
# readable value for. A step that leaves a channel alone keeps the version stored whole
# before it, and still counts as a step since. The `true` a snapshot leaves inline is no
# value.
_REPLAYED_CHANNELS: LiteralString = f"""ARRAY(
               SELECT ch FROM unnest({_COUNTED_CHANNELS}) ch
               WHERE NOT EXISTS (
                   SELECT 1 FROM checkpoint_blobs b
                   WHERE b.thread_id = %(thread_id)s AND b.checkpoint_ns = c.checkpoint_ns
                     AND b.channel = ch AND b.type <> 'empty'
                     AND b.version = c.checkpoint -> 'channel_versions' ->> ch
                     AND (b.type NOT LIKE 'opc:zstd-patch:%%' OR EXISTS (
                         SELECT 1 FROM opc_blob_patch p
                         JOIN checkpoint_blobs base
                           ON base.thread_id = p.thread_id
                          AND base.checkpoint_ns = p.checkpoint_ns
                          AND base.channel = p.channel AND base.version = p.base_version
                         WHERE p.thread_id = b.thread_id
                           AND p.checkpoint_ns = b.checkpoint_ns
                           AND p.channel = b.channel AND p.version = b.version))
                   OFFSET 0))"""  # noqa: S608 -- core's and this module's fixed fragments

_REWIND_ANCHOR: LiteralString = f"""
    SELECT c.checkpoint_ns, 0, c.checkpoint_id, c.parent_checkpoint_id,
           {_REPLAYED_CHANNELS},
           c.checkpoint_id
    FROM ({_REWIND_TIPS}
    ) c"""  # noqa: S608 -- core's and this module's fixed fragments

# Rewrites the tips and the ancestors their DeltaChannel history walks through with what
# they hold. A prune takes no head lock, and one whose snapshot is older than this
# transaction keeps the newest checkpoints, which the rewind deletes, and deletes these; now
# it fails with a serialization error instead. A prune that got there first is waited for.
# Returns:
# - `found`: the target exists;
# - `changed`: such a prune deleted some of them, so fewer were rewritten than read;
# - `incomplete`: an earlier prune may have deleted what the next run would go on from.
#   Either a walk ends, with no value found, at a checkpoint that has a version of the
#   channel; or a checkpoint to delete, of a subgraph with a history of its own, has no
#   parent though it is not of that subgraph's first run. In a first run `__start__` gets
#   version 1 with the input and 2 when it is read; every later run gives it a higher one.
REWIND_HOLD_SQL: LiteralString = (
    _core_sql.walk_sql(_REWIND_ANCHOR, stop=_OLDER_PARENTS)  # noqa: S608 -- as above
    + f""", needed AS MATERIALIZED (
    SELECT DISTINCT checkpoint_ns, checkpoint_id FROM walk
),
held AS (
    UPDATE checkpoints c SET metadata = c.metadata
    FROM needed n
    WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = n.checkpoint_ns
      AND c.checkpoint_id = n.checkpoint_id
    RETURNING 1
)
SELECT EXISTS (SELECT 1 FROM needed
               WHERE checkpoint_ns = '' AND checkpoint_id = %(checkpoint_id)s) AS found,
       (SELECT count(*) FROM held) < (SELECT count(*) FROM needed) AS changed,
       EXISTS (
           SELECT 1
           FROM (SELECT DISTINCT ON (checkpoint_ns) checkpoint_ns, checkpoint_id, remaining
                 FROM walk ORDER BY checkpoint_ns, depth DESC) w
           JOIN checkpoints c
             ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = w.checkpoint_ns
            AND c.checkpoint_id = w.checkpoint_id
           WHERE EXISTS (SELECT 1 FROM unnest(w.remaining) ch
                         WHERE c.checkpoint -> 'channel_versions' ? ch)
       ) OR EXISTS (
           SELECT 1 FROM checkpoints c
           WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns <> ''
             AND strpos(c.checkpoint_ns, ':') = 0 AND {_SAVED_AFTER}
             AND c.parent_checkpoint_id IS NULL
             AND ltrim(split_part(c.checkpoint -> 'channel_versions' ->> '__start__', '.', 1),
                       '0') NOT IN ('1', '2')
       ) AS incomplete
"""  # noqa: S608 -- this module's fixed fragments
)

# Deletes the checkpoints saved after the target, and the writes that came after it: those of
# the deleted checkpoints, of ones never stored, of the target, and of another tip that a
# deleted checkpoint went on from. A tip's own children are all deleted, so none left reads
# its writes. Moves the head to the target under a new generation, claimed by an id no read
# is ever given: the forward arm of a replica older than ADR-0074 would otherwise admit a
# stale run whose parent is the target. A read from here on carries the new generation, which
# the other arms admit. The head moves with `touched_at`, as with a put. Returns every
# checkpoint the thread had, newest first per namespace, and whether it was deleted.
REWIND_DELETE_SQL: LiteralString = f"""
WITH tips AS MATERIALIZED ({_REWIND_TIPS}
),
gone AS (
    DELETE FROM checkpoints c
    WHERE c.thread_id = %(thread_id)s AND {_SAVED_AFTER}
    RETURNING c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id
),
writes AS (
    DELETE FROM checkpoint_writes w
    WHERE w.thread_id = %(thread_id)s
      AND (w.checkpoint_id > %(checkpoint_id)s
           OR EXISTS (SELECT 1 FROM gone g WHERE g.checkpoint_ns = w.checkpoint_ns
                                             AND g.checkpoint_id = w.checkpoint_id)
           OR EXISTS (SELECT 1 FROM tips t
                      WHERE t.checkpoint_ns = w.checkpoint_ns
                        AND t.checkpoint_id = w.checkpoint_id
                        AND (t.checkpoint_ns = ''
                             OR EXISTS (SELECT 1 FROM gone g
                                        WHERE g.checkpoint_ns = t.checkpoint_ns
                                          AND g.parent_checkpoint_id = t.checkpoint_id))))
),
next_seq AS MATERIALIZED (
    SELECT nextval('opc_head_seq') AS v
),
head AS (
    UPDATE opc_thread_head h
    SET head_id = %(checkpoint_id)s, seq = n.v, claim_id = 'rewind', claim_seq = n.v,
        touched_at = now()
    FROM next_seq n
    WHERE h.thread_id = %(thread_id)s
)
SELECT c.checkpoint_ns, c.checkpoint_id, {_SAVED_AFTER} AS deleted
FROM checkpoints c
WHERE c.thread_id = %(thread_id)s
ORDER BY c.checkpoint_ns, c.checkpoint_id DESC
"""  # noqa: S608 -- this module's fixed fragments


# ── aget_channel_history ────────────────────────────────────────────────────────────────


def _channel_history_sql(
    target: LiteralString, *, from_before: bool = False
) -> LiteralString:
    """Walk the parent chain from one checkpoint to root for a single channel.

    Returns three row kinds in one snapshot, all from the ``needed`` hops only:
    - ``c``: each checkpoint hop (``depth`` 0 at target, increasing toward root), and whether
      it is a wanted entry; ``is_delta`` is the whole chain's: whether any hop records
      ``counters_since_delta_snapshot`` for ``%(channel)s``;
    - ``b``: each distinct stored blob version for ``%(channel)s`` (plus its
      ``opc_blob_patch`` base, with a NULL ``blob`` when it is only a base and
      ``%(held_version)s`` names it: the caller holds it in the base cache);
    - ``w``: pending writes for ``%(channel)s`` (only on an ``is_delta`` chain), but not
      the newest hop's, which come after its value.

    ``needed`` holds what the wanted entries are read from: the hops from the newest of
    them back to the oldest, then on to the nearest hop that holds a value to replay from.
    The wanted entries are the first ``%(limit)s`` (all when NULL) that come after the
    checkpoint ``%(before)s`` in the walk (any when NULL). When the walk does not pass it, they
    start at the first checkpoint whose id is below it.

    ``from_before``: ``target`` starts the walk at ``%(before)s`` when that exists. In a loop of
    parents this brings a page to the entries of earlier pages again, so there only lower ids
    are wanted.
    """
    # Whether hop `s` holds a value a DeltaChannel can replay from. OFFSET 0: a primary-key
    # probe per hop, never a hash of the channel's blobs.
    has_value: LiteralString = """(
          coalesce(s.inline, 'null') <> 'null'
          OR EXISTS (
              SELECT 1 FROM checkpoint_blobs
              WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
                AND channel = %(channel)s AND version = s.version AND type <> 'empty'
              OFFSET 0
          )
      )"""
    end: LiteralString = (
        """      AND (s.checkpoint_id < %(before)s::text OR NOT EXISTS (
          SELECT 1 FROM chain first JOIN chain last
            ON last.parent_checkpoint_id = first.checkpoint_id
          WHERE first.depth = 0 AND first.checkpoint_id = %(before)s::text))
"""
        if from_before
        else ""
    )
    return f"""
WITH RECURSIVE walk(depth, checkpoint_id, parent_checkpoint_id, target) AS (
    SELECT 0, t.checkpoint_id, t.parent_checkpoint_id, t.checkpoint_id
    FROM (
        SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s{target}
    ) t
  UNION ALL
    SELECT w.depth + 1, c.checkpoint_id, c.parent_checkpoint_id, w.target
    FROM walk w
    -- a primary-key probe per hop, as in FORK_THREAD_SQL's `root_walk`
    CROSS JOIN LATERAL (
        SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND checkpoint_id = w.parent_checkpoint_id
          AND checkpoint_id <> w.target  -- a loop: the rest would only repeat
        LIMIT 1
    ) c
    WHERE w.parent_checkpoint_id IS NOT NULL
      AND (
          w.depth < 256
          OR w.depth < (
              SELECT count(*) FROM checkpoints
              WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          )
      )
),
hop AS MATERIALIZED (
    SELECT depth, checkpoint_id, parent_checkpoint_id
    FROM (
        SELECT w.*, row_number() OVER (PARTITION BY w.checkpoint_id ORDER BY w.depth) AS visit
        FROM walk w
    ) v
    WHERE visit = 1
),
chain AS MATERIALIZED (
    SELECT h.depth, c.checkpoint_id, c.parent_checkpoint_id,
           {_channel_columns("%(channel)s")},
           c.metadata,
           coalesce(c.checkpoint ->> 'ts', '') AS created_at
    FROM hop h
    -- a primary-key probe per hop, as in `walk`
    CROSS JOIN LATERAL (
        SELECT checkpoint_id, parent_checkpoint_id, checkpoint, metadata FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND checkpoint_id = h.checkpoint_id
        LIMIT 1
    ) c
),
has_delta AS (
    SELECT EXISTS (SELECT 1 FROM chain WHERE is_delta) AS need_writes
),
-- The wanted entries: where the version differs from the parent's. A plain channel that
-- was cleared there has no entry, so it must not count toward a limit. Here and in
-- `needed`, OFFSET 0 keeps the sort inside, so LIMIT stops probing for values at the last
-- hop it takes.
wanted AS MATERIALIZED (
    SELECT s.depth
    FROM (
        SELECT c.*, lag(version) OVER (ORDER BY depth DESC) AS parent_version
        FROM chain c
        ORDER BY depth
        OFFSET 0
    ) s
    WHERE s.version IS NOT NULL AND s.version IS DISTINCT FROM s.parent_version
      -- by place in the walk, which can pass a parent newer than its child
      AND (%(before)s::text IS NULL OR s.depth >= coalesce(
          (SELECT depth + 1 FROM chain WHERE checkpoint_id = %(before)s::text),
          (SELECT min(depth) FROM chain WHERE checkpoint_id < %(before)s::text)))
{end}      AND (%(limit)s::numeric IS NULL OR (SELECT need_writes FROM has_delta)
           OR s.has_inline OR {has_value})
    LIMIT least(%(limit)s::numeric, 9223372036854775807)::bigint  -- takes any int, or NULL
),
needed AS MATERIALIZED (
    SELECT * FROM chain
    WHERE depth >= (SELECT min(depth) FROM wanted)
      AND depth <= coalesce((
          SELECT s.depth
          FROM (
              SELECT * FROM chain
              WHERE depth >= (SELECT max(depth) FROM wanted)
              ORDER BY depth
              OFFSET 0
          ) s
          WHERE s.version IS NOT NULL AND {has_value}
          LIMIT 1
      ), (SELECT max(depth) FROM chain))
),
vers AS MATERIALIZED (
    SELECT DISTINCT version FROM needed WHERE version IS NOT NULL
),
blob_keys AS MATERIALIZED (
    SELECT v.version, p.base_version
    FROM vers v
    LEFT JOIN LATERAL (  -- one primary-key probe, written as core's `_with_bases` explains
        SELECT base_version FROM opc_blob_patch CROSS JOIN (VALUES (1), (1)) twice (n)
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND channel = %(channel)s AND version >= v.version AND version <= v.version
        ORDER BY version
        LIMIT 1
    ) p ON TRUE
),
fetch_keys AS (
    SELECT version, base_version FROM blob_keys
    UNION
    SELECT base_version, NULL FROM blob_keys WHERE base_version IS NOT NULL
)
SELECT 'c'::text AS kind, c.depth, c.checkpoint_id, c.parent_checkpoint_id,
       c.version, c.inline, c.has_inline, (SELECT need_writes FROM has_delta) AS is_delta,
       c.metadata, c.created_at, c.depth IN (SELECT depth FROM wanted) AS wanted,
       NULL::text AS type, NULL::bytea AS blob, NULL::text AS base_version,
       NULL::text AS task_id, NULL::text AS task_path, NULL::int AS idx
FROM needed c
UNION ALL
SELECT 'b'::text, NULL::int, NULL::text, NULL::text,
       bl.version, NULL::jsonb, FALSE, FALSE, NULL::jsonb, NULL::text, FALSE,
       bl.type,
       CASE WHEN bl.version = %(held_version)s::text
                 AND NOT EXISTS (SELECT 1 FROM vers v WHERE v.version = bl.version)
            THEN NULL::bytea ELSE bl.blob END,
       k.base_version, NULL::text, NULL::text, NULL::int
FROM fetch_keys k
CROSS JOIN LATERAL (
    SELECT version, type, blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND channel = %(channel)s AND version = k.version
    LIMIT 1
) bl
UNION ALL
SELECT 'w'::text, c.depth, c.checkpoint_id, NULL::text,
       NULL::text, NULL::jsonb, FALSE, FALSE, NULL::jsonb, NULL::text, FALSE,
       cw.type, cw.blob, NULL::text, cw.task_id, cw.task_path, cw.idx
FROM needed c
CROSS JOIN LATERAL (
    SELECT type, blob, task_id, task_path, idx FROM checkpoint_writes
    WHERE (SELECT need_writes FROM has_delta)
      AND thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND checkpoint_id = c.checkpoint_id AND channel = %(channel)s
    OFFSET 0
) cw
WHERE c.depth > (SELECT min(depth) FROM needed)
"""  # noqa: S608 -- interpolates only fixed predicates


CHANNEL_HISTORY_BY_ID_SQL: LiteralString = _channel_history_sql(
    " AND checkpoint_id = %(checkpoint_id)s"
)
# From `before` when that checkpoint exists: the latest one can have moved to another branch
# since the page `before` ends. Each subquery is one index probe.
CHANNEL_HISTORY_LATEST_SQL: LiteralString = _channel_history_sql(
    """ AND checkpoint_id = coalesce(
              (SELECT checkpoint_id FROM checkpoints
               WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
                 AND checkpoint_id = %(before)s::text),
              (SELECT checkpoint_id FROM checkpoints
               WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
               ORDER BY checkpoint_id DESC LIMIT 1)
          )""",
    from_before=True,
)


# ── aexport_thread / aimport_thread ─────────────────────────────────────────────────────

EXPORT_CHECKPOINTS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata
FROM checkpoints
WHERE thread_id = %(thread_id)s
ORDER BY checkpoint_ns, checkpoint_id
"""

EXPORT_BLOBS_SQL: LiteralString = """
SELECT b.checkpoint_ns, b.channel, b.version, b.type, b.blob, p.base_version
FROM checkpoint_blobs b
LEFT JOIN opc_blob_patch p
  ON p.thread_id = b.thread_id AND p.checkpoint_ns = b.checkpoint_ns
 AND p.channel = b.channel AND p.version = b.version
WHERE b.thread_id = %(thread_id)s
ORDER BY b.checkpoint_ns, b.channel, b.version
"""

EXPORT_WRITES_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, blob
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s
ORDER BY checkpoint_ns, checkpoint_id, task_id, idx
"""

# aexport_thread_stream reads each table twice in one snapshot: a server-side cursor over
# the rows' keys and sizes, in the bundle's order (the primary key's), then the rows
# themselves by key, as many as a batch's bytes allow.

# `stored` is what the row's JSON takes as text: jsonb is parsed whole when it is read.
STREAM_CHECKPOINT_KEYS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id,
       octet_length(checkpoint::text) + octet_length(metadata::text) AS stored
FROM checkpoints
WHERE thread_id = %(thread_id)s
ORDER BY checkpoint_ns, checkpoint_id
"""

# Successive versions of one channel follow each other, so the bundle's compressor finds
# each value in the one before it. The thread's patch rows are grouped in rather than
# probed for: with no statistics the planner prices `opc_blob_patch_base` like the primary
# key, and each probe then reads every patch of the channel. The base's size is a
# primary-key probe, whatever the estimates.
#
# A patch row can outlive its value, as a restore without our foreign keys and a later prune
# leave it. That is bookkeeping, and left out, unless a checkpoint still names the version:
# then the value is lost, and its key has no row to fetch. The checkpoints are read for
# that only when there is such a patch row, and joined as a set: with an `IN` the planner,
# which expects 100 channels in each checkpoint, compares each patch row with all of them.
STREAM_LOST_KEYS: LiteralString = " OR k.version IS NOT NULL"
STREAM_BLOB_KEYS_SQL: LiteralString = f"""
WITH r AS (
    SELECT checkpoint_ns, channel, version, max(stored) AS stored,
           max(base_version) AS base_version
    FROM (
        SELECT checkpoint_ns, channel, version,
               coalesce(octet_length(blob), 0) AS stored, NULL::text AS base_version
        FROM checkpoint_blobs WHERE thread_id = %(thread_id)s
        UNION ALL
        SELECT checkpoint_ns, channel, version, NULL, base_version
        FROM opc_blob_patch WHERE thread_id = %(thread_id)s
    ) u
    GROUP BY checkpoint_ns, channel, version
)
SELECT r.checkpoint_ns, r.channel, r.version, coalesce(r.stored, 0) AS stored,
       r.base_version, coalesce(octet_length(f.blob), 0) AS base_stored
FROM r
LEFT JOIN LATERAL (
    SELECT blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = r.checkpoint_ns
      AND channel = r.channel AND version = r.base_version
    LIMIT 1
) f ON TRUE
LEFT JOIN (
    SELECT DISTINCT c.checkpoint_ns, v.key AS channel, v.value AS version
    FROM checkpoints c
    CROSS JOIN LATERAL jsonb_each_text(c.checkpoint -> 'channel_versions') v
    WHERE c.thread_id = %(thread_id)s AND EXISTS (SELECT FROM r WHERE stored IS NULL)
) k ON k.checkpoint_ns = r.checkpoint_ns AND k.channel = r.channel
   AND k.version = r.version
WHERE r.stored IS NOT NULL{STREAM_LOST_KEYS}
ORDER BY r.checkpoint_ns, r.channel, r.version
"""  # noqa: S608 -- interpolates only the fragment above

STREAM_WRITE_KEYS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, task_id, idx, octet_length(blob) AS stored
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s
ORDER BY checkpoint_ns, checkpoint_id, task_id, idx
"""

STREAM_CHECKPOINTS_SQL: LiteralString = """
SELECT k.checkpoint_ns, k.checkpoint_id, c.parent_checkpoint_id, c.type, c.checkpoint,
       c.metadata
FROM unnest(%(checkpoint_ns)s::text[], %(checkpoint_id)s::text[])
    AS k(checkpoint_ns, checkpoint_id)
CROSS JOIN LATERAL (
    SELECT parent_checkpoint_id, type, checkpoint, metadata FROM checkpoints
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = k.checkpoint_ns
      AND checkpoint_id = k.checkpoint_id
    LIMIT 1
) c
"""

STREAM_BLOBS_SQL: LiteralString = """
SELECT k.checkpoint_ns, k.channel, k.version, b.type, b.blob
FROM unnest(%(checkpoint_ns)s::text[], %(channel)s::text[], %(version)s::text[])
    AS k(checkpoint_ns, channel, version)
CROSS JOIN LATERAL (
    SELECT type, blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel AND version = k.version
    LIMIT 1
) b
"""

STREAM_WRITES_SQL: LiteralString = """
SELECT k.checkpoint_ns, k.checkpoint_id, k.task_id, k.idx, w.task_path, w.channel, w.type,
       w.blob
FROM unnest(%(checkpoint_ns)s::text[], %(checkpoint_id)s::text[], %(task_id)s::text[],
            %(idx)s::int[]) AS k(checkpoint_ns, checkpoint_id, task_id, idx)
CROSS JOIN LATERAL (
    SELECT task_path, channel, type, blob FROM checkpoint_writes
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = k.checkpoint_ns
      AND checkpoint_id = k.checkpoint_id AND task_id = k.task_id AND idx = k.idx
    LIMIT 1
) w
"""

IMPORT_CHECKPOINTS_SQL: LiteralString = """
INSERT INTO checkpoints
    (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata)
SELECT %(target)s, r.checkpoint_ns, r.checkpoint_id, r.parent_checkpoint_id, r.type,
       r.checkpoint, r.metadata
FROM unnest(
    %(nss)s::text[], %(ids)s::text[], %(parents)s::text[], %(types)s::text[],
    %(checkpoints)s::jsonb[], %(metadatas)s::jsonb[]
) AS r(checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata)
"""

IMPORT_BLOBS_SQL: LiteralString = """
INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
SELECT %(target)s, r.checkpoint_ns, r.channel, r.version, r.type, r.blob
FROM unnest(
    %(nss)s::text[], %(channels)s::text[], %(versions)s::text[], %(types)s::text[],
    %(blobs)b::bytea[]
) AS r(checkpoint_ns, channel, version, type, blob)
"""

IMPORT_WRITES_SQL: LiteralString = """
INSERT INTO checkpoint_writes
    (thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, blob)
SELECT %(target)s, r.checkpoint_ns, r.checkpoint_id, r.task_id, r.task_path, r.idx,
       r.channel, r.type, r.blob
FROM unnest(
    %(nss)s::text[], %(ids)s::text[], %(task_ids)s::text[], %(task_paths)s::text[],
    %(idxs)s::int[], %(channels)s::text[], %(types)s::text[], %(blobs)b::bytea[]
) AS r(checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type, blob)
"""

# The head as COPY_THREAD_SQL picks it: max() in the database's collation, over the rows
# the statements before this one inserted. now() is when the transaction began, which can be
# long ago for a bundle that arrived slowly. A row upstream's delete left here can hold that
# thread's own expiry period.
IMPORT_HEAD_SQL: LiteralString = """
INSERT INTO opc_thread_head (thread_id, head_id, seq, touched_at)
SELECT %(target)s,
       (SELECT max(checkpoint_id) FROM checkpoints
        WHERE thread_id = %(target)s AND checkpoint_ns = ''),
       nextval('opc_head_seq'), clock_timestamp()
ON CONFLICT (thread_id) DO UPDATE
SET head_id = EXCLUDED.head_id, seq = EXCLUDED.seq, touched_at = EXCLUDED.touched_at,
    idle_for = NULL
"""


# ── aset_expiry ─────────────────────────────────────────────────────────────────────────

# Neither `seq` nor `touched_at`: setting a period is no write to the thread, so every token
# still matches and the thread is as idle as before. A put that waited for this row lock goes
# on from the new row version.
SET_EXPIRY_SQL: LiteralString = """
UPDATE opc_thread_head SET idle_for = %(idle_for)s
WHERE thread_id = %(thread_id)s
RETURNING thread_id
"""


# ── asweep_thin ─────────────────────────────────────────────────────────────────────────


# The idle threads with more than `keep_last` checkpoints in some namespace. By the call's
# `idle_for` alone: a thread's own period says when it is deleted. A latest root
# checkpoint newer than the head is upstream's, as in the core's `SWEEP_DELETE_SQL`. The
# CASE orders the work: outside one, Postgres counts first, reading the whole history of
# every idle thread and not only of the ones that match.
def _thin_candidates_sql(after: LiteralString) -> LiteralString:
    return f"""
SELECT h.thread_id
FROM opc_thread_head h
CROSS JOIN LATERAL (
    SELECT k.checkpoint_id, k.metadata FROM checkpoints k
    WHERE k.thread_id = h.thread_id AND k.checkpoint_ns = ''
    ORDER BY k.checkpoint_id DESC LIMIT 1
) latest
WHERE now() - nullif(h.touched_at, 'infinity') > %(idle_for)s AND {after}
  AND CASE WHEN latest.checkpoint_id <= coalesce(h.head_id, '')
                AND latest.metadata @> %(filter)s
           THEN EXISTS (SELECT 1 FROM checkpoints k WHERE k.thread_id = h.thread_id
                        GROUP BY k.checkpoint_ns HAVING count(*) > %(keep_last)s)
           ELSE FALSE END
ORDER BY h.thread_id
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only this module's fixed predicates


# The first call has no thread to start after: a thread id may be empty.
THIN_CANDIDATES_FIRST_SQL: LiteralString = _thin_candidates_sql("TRUE")
THIN_CANDIDATES_SQL: LiteralString = _thin_candidates_sql(
    "h.thread_id > %(after_thread)s"
)


# ── alist_checkpoints ───────────────────────────────────────────────────────────────────

# What an entry is made of: no row of values or writes. ``head_seq`` is for the fence's token, as in
# core's ``_read_sql``.
_TIMELINE_COLUMNS: LiteralString = """
    c.thread_id, c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id, c.metadata,
    c.checkpoint ->> 'ts' AS created_at,
    (SELECT h.seq FROM opc_thread_head h WHERE h.thread_id = c.thread_id) AS head_seq"""

# ``metadata @> filter``, written so that the planner takes nearly every row to match. It
# takes a bare ``@>`` with a parameter to match almost none: a page then looks as if it must
# read the whole thread anyway, and it reads and sorts the thread for every page.
TIMELINE_FILTER: LiteralString = (
    "CASE WHEN metadata @> %(filter)s THEN 1 ELSE 0 END <> 0"
)


def timeline_sql(where: LiteralString) -> LiteralString:
    """The entries of the first ``%(limit)s`` checkpoints meeting ``where`` (a fixed
    predicate on ``checkpoints``), in core's ``ORDER``. With the thread and namespace fixed,
    the primary key read backwards serves the order and stops once the page is full. When a
    page takes nearly the whole thread, Postgres may read all of it and sort instead."""
    return f"""
SELECT {_TIMELINE_COLUMNS}
FROM checkpoints c
WHERE {where}
ORDER BY {_core_sql.ORDER}
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates this module's columns, core's ORDER and fixed predicates


# The entries of the checkpoints keyed by the three arrays, one primary-key probe each, as
# core's ``SELECT_BY_KEYS_SQL`` finds them.
TIMELINE_BY_KEYS_SQL: LiteralString = f"""
SELECT {_TIMELINE_COLUMNS}
FROM unnest(%(threads)s::text[], %(nss)s::text[], %(ids)s::text[])
     AS k(thread_id, checkpoint_ns, checkpoint_id)
CROSS JOIN LATERAL (
    SELECT * FROM checkpoints x
    WHERE x.thread_id = k.thread_id AND x.checkpoint_ns = k.checkpoint_ns
      AND x.checkpoint_id = k.checkpoint_id
    LIMIT 1
) c
ORDER BY {_core_sql.ORDER}
"""  # noqa: S608 -- interpolates this module's columns and core's ORDER


# ── averify ─────────────────────────────────────────────────────────────────────────────


def _threads_walk(name: LiteralString, table: LiteralString) -> LiteralString:
    """A recursive CTE of ``table``'s thread ids where ``{after}``, in order: one
    primary-key probe per thread, however many rows each has. It runs only as far as the
    select that reads it asks. ``table`` may be a subquery, which needs its alias before
    PostgreSQL 16."""
    return f"""{name}(thread_id) AS (
    (SELECT thread_id FROM {table} t WHERE {{after}}
     ORDER BY thread_id LIMIT 1)
    UNION ALL
    SELECT n.thread_id FROM {name} CROSS JOIN LATERAL (
        SELECT t.thread_id FROM {table} t WHERE t.thread_id > {name}.thread_id
        ORDER BY t.thread_id LIMIT 1
    ) n
)"""  # noqa: S608 -- interpolates only the fixed names below


def _threads_sql(*walks: tuple[LiteralString, LiteralString]) -> LiteralString:
    """The first ``%(limit)s`` threads of the ``_threads_walk`` of each name and table."""
    ctes = ",\n".join(_threads_walk(name, table) for name, table in walks)
    pages = "\n    UNION ".join(
        f"(SELECT thread_id FROM {name} LIMIT %(limit)s)"  # noqa: S608 -- the fixed names below
        for name, _ in walks
    )
    return f"""
WITH RECURSIVE {ctes}
SELECT thread_id FROM (
    {pages}
) t
ORDER BY thread_id LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only the fixed walks above


# The next threads with a stored value, a pending write or a side row: `{after}` is TRUE at
# first (a thread id may be empty), then `VERIFY_THREADS_AFTER`. `{patches}`, here
# and in VERIFY_BLOB_KEYS_SQL, is `opc_blob_patch`, or `VERIFY_NO_PATCHES` in a database
# without that table.
VERIFY_THREADS_SQL: LiteralString = _threads_sql(
    ("b", "checkpoint_blobs"), ("w", "checkpoint_writes"), ("p", "{patches}")
)
# Asked of the table, not of our ledger: a restore can lose either one alone.
VERIFY_HAS_PATCHES_SQL: LiteralString = (
    "SELECT to_regclass('opc_blob_patch') IS NOT NULL"
)
VERIFY_THREADS_AFTER: LiteralString = "thread_id > %(after_thread)s"
VERIFY_NO_PATCHES: LiteralString = """(
    SELECT NULL::text AS thread_id, NULL::text AS checkpoint_ns, NULL::text AS channel,
           NULL::text AS version, NULL::text AS base_version
    WHERE false
)"""

VERIFY_SNAPSHOT_SQL: LiteralString = (
    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
)

# One thread's values in our encoding, and every side row, whether or not its value and its
# base exist: `copies`, the key's rows, is 0 and `type` NULL for a side row without a value.
# Side rows are grouped in, and bases probed for, as in STREAM_BLOB_KEYS_SQL.
VERIFY_BLOB_KEYS_SQL: LiteralString = """
SELECT b.checkpoint_ns, b.channel, b.version, b.type, b.copies, b.stored, b.base_version,
       coalesce(octet_length(f.blob), 0) AS base_stored
FROM (
    SELECT checkpoint_ns, channel, version, max(type) AS type, count(type) AS copies,
           max(stored) AS stored, max(base_version) AS base_version
    FROM (
        SELECT checkpoint_ns, channel, version, type,
               coalesce(octet_length(blob), 0) AS stored, NULL::text AS base_version
        FROM checkpoint_blobs WHERE thread_id = %(thread_id)s
        UNION ALL
        SELECT checkpoint_ns, channel, version, NULL, 0, base_version
        FROM {patches} s WHERE thread_id = %(thread_id)s
    ) r
    GROUP BY checkpoint_ns, channel, version
    HAVING max(type) LIKE 'opc:%%' OR max(base_version) IS NOT NULL
) b
LEFT JOIN LATERAL (
    SELECT blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = b.checkpoint_ns
      AND channel = b.channel AND version = b.base_version
    LIMIT 1
) f ON TRUE
ORDER BY b.checkpoint_ns, b.channel, b.version
"""

VERIFY_WRITE_KEYS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, task_id, idx, max(channel) AS channel,
       count(*) AS copies, max(octet_length(blob)) AS stored
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s AND type LIKE 'opc:%%'
GROUP BY checkpoint_ns, checkpoint_id, task_id, idx
ORDER BY checkpoint_ns, checkpoint_id, task_id, idx
"""


# ── opc digest ──────────────────────────────────────────────────────────────────────────

# VERIFY_THREADS_SQL for the tables a digest covers: it leaves out ``checkpoints``, and a
# thread can have rows there alone, when its values are all kept inside the checkpoint.
DIGEST_THREADS_SQL: LiteralString = _threads_sql(
    ("c", "checkpoints"), ("b", "checkpoint_blobs"), ("w", "checkpoint_writes")
)


# ── aget_checkpoint_at ──────────────────────────────────────────────────────────────────

# The first checkpoint at or before the time, walking the primary key backwards from the
# newest. No bound on ``checkpoint_id`` can stand in for ``ts`` (ADR-0064). ``head_seq`` is
# for the fence's token, as in core's ``_read_sql``.
CHECKPOINT_AT_SQL: LiteralString = """
SELECT c.checkpoint_id,
       (SELECT h.seq FROM opc_thread_head h WHERE h.thread_id = c.thread_id) AS head_seq
FROM checkpoints c
WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
  AND (c.checkpoint ->> 'ts')::timestamptz <= %(at)s
ORDER BY c.checkpoint_id DESC
LIMIT 1
"""


# ── aarchive_expired ────────────────────────────────────────────────────────────────────
# `xmin` is the transaction that wrote a row version: an insert or update gives the row a
# transaction no earlier read could see, whoever wrote it. So when the rows deleted carry
# the `xmin`s read before the export, each is a row version the export read.

# The `xmin` of each row of the thread, in a fixed order; NULL when it has none.
ARCHIVE_ROWS_SQL: LiteralString = """
SELECT string_agg(r.x, ',' ORDER BY r.x) FROM (
    SELECT xmin::text AS x FROM checkpoints WHERE thread_id = %(thread_id)s
    UNION ALL
    SELECT xmin::text FROM checkpoint_blobs WHERE thread_id = %(thread_id)s
    UNION ALL
    SELECT xmin::text FROM checkpoint_writes WHERE thread_id = %(thread_id)s
) r
"""

# The core's `SWEEP_DELETE_SQL`, after the same lock and with the same rule for a newer root
# checkpoint, that also returns what it deleted as `ARCHIVE_ROWS_SQL` does, for the caller
# to compare and roll back. A check before the delete would not do: upstream's saver does
# not take the head row's lock, so it can commit between the two, and a delete that waited
# on its update deletes the updated row. RETURNING reports the version really deleted.
ARCHIVE_DELETE_SQL: LiteralString = f"""
WITH {_core_sql.SWEEP_DECISION},
del_checkpoints AS (
    DELETE FROM checkpoints WHERE thread_id IN (SELECT thread_id FROM gone)
    RETURNING xmin::text AS x
),
del_blobs AS (
    DELETE FROM checkpoint_blobs WHERE thread_id IN (SELECT thread_id FROM gone)
    RETURNING xmin::text AS x
),
del_writes AS (
    DELETE FROM checkpoint_writes WHERE thread_id IN (SELECT thread_id FROM gone)
    RETURNING xmin::text AS x
)
SELECT EXISTS (SELECT 1 FROM gone),
       (SELECT string_agg(r.x, ',' ORDER BY r.x) FROM (
            SELECT x FROM del_checkpoints
            UNION ALL SELECT x FROM del_blobs
            UNION ALL SELECT x FROM del_writes) r)
"""  # noqa: S608 -- interpolates only the core's fixed CTEs


# ── alist_interrupted_threads / aget_thread_statuses ────────────────────────────────────

# What the pending writes of checkpoint ``c`` say about its tasks, one row per checkpoint.
# LangGraph's own rule (langgraph 1.2.25, langgraph/pregel/_task_status.py): a task is
# finished if and only if it has a write to a channel other than these four, and its
# interrupt waits for an answer only until then. A `__resume__` write does not end the wait:
# it can answer an earlier question of the same task. Not by ``idx``: LangGraph stores
# `__error_source_node__` under a non-negative one, as it does a task's output.
# Only the graph's own tasks count, as in `aget_state`. A task that another one called
# (`@task`) has a path that starts with its caller's, where a `Send` task's has a number. Its
# caller stores the question again while it waits for it, and the error unless it catches it.
# The window over ``task_id`` wants key order, which only the primary key returns presorted.
_TASKS_OF_CHECKPOINT: LiteralString = f"""
    SELECT coalesce(bool_or(t.channel = '{INTERRUPT}' AND NOT t.finished), FALSE)
               AS interrupted,
           coalesce(bool_or(t.channel = '{ERROR}'), FALSE) AS errored,
           array_agg(array[convert_to(t.type, 'UTF8'), t.blob])
               FILTER (WHERE t.channel = '{INTERRUPT}' AND NOT t.finished) AS interrupts
    FROM (
        SELECT w.channel, w.type, w.blob,
               bool_or(w.channel NOT IN ('{ERROR}', '__error_source_node__',
                                         '{INTERRUPT}', '{RESUME}'))
                   OVER (PARTITION BY w.task_id) AS finished
        FROM checkpoint_writes w
        WHERE w.thread_id = c.thread_id AND w.checkpoint_ns = c.checkpoint_ns
          AND w.checkpoint_id = c.checkpoint_id
          AND NOT starts_with(w.task_path, '~__pregel_push, ~')
    ) t"""  # noqa: S608 -- interpolates only upstream's constant channel names


def interrupted_threads_sql(where: LiteralString) -> LiteralString:
    """One page of `_core_sql.list_threads_sql`'s listing, only the threads waiting on an
    interrupt, with the stored interrupts. Pending writes are read for each thread's latest
    root checkpoint only.

    The OFFSET 0 keeps the search for a newer checkpoint one primary-key probe per row. On
    tables without statistics the planner otherwise compares every root checkpoint with
    every other."""
    return f"""
SELECT c.thread_id, c.checkpoint_id, c.metadata, c.checkpoint ->> 'ts' AS created_at,
       w.interrupts
FROM checkpoints c
CROSS JOIN LATERAL ({_TASKS_OF_CHECKPOINT}
) w
WHERE c.checkpoint_ns = '' AND {where}
  AND NOT EXISTS (SELECT 1 FROM checkpoints n
                  WHERE n.thread_id = c.thread_id AND n.checkpoint_ns = ''
                    AND n.checkpoint_id > c.checkpoint_id
                  OFFSET 0)
  AND w.interrupted
ORDER BY c.checkpoint_id DESC, c.thread_id DESC
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only fixed predicates


THREAD_STATUSES_SQL: LiteralString = f"""
SELECT c.thread_id, c.checkpoint_id, c.metadata, c.checkpoint ->> 'ts' AS created_at,
       w.interrupted, w.errored
FROM ({_LATEST_OF_THREADS}
) c
CROSS JOIN LATERAL ({_TASKS_OF_CHECKPOINT}
) w
"""  # noqa: S608 -- interpolates only this module's fixed fragments


# ── aprune_older_than ───────────────────────────────────────────────────────────────────

# The checkpoints of a thread whose ``ts`` is older than the age, on the database's clock. One
# without a ``ts`` is not listed, so it is kept. ``now() - ts`` is elapsed time; ``now() - age``
# would count calendar days in the session's time zone, an hour off across a clock change.
OLD_CHECKPOINTS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id FROM checkpoints
WHERE thread_id = %(thread_id)s
  AND now() - (checkpoint ->> 'ts')::timestamptz > %(age)s
"""

# One page of the threads with a head row, matched as THIN_CANDIDATES_SQL matches them. It
# does not say which have old checkpoints: a ``ts`` it cannot read would fail the whole page.
# ``>=`` and the inequality are ``>`` for a cursor, and let the primary key start at it; with
# none, ``''`` sorts before every id and is one itself. The CASE keeps the planner from taking
# the filter to match almost nothing, as in TIMELINE_FILTER.
AGE_SWEEP_THREADS_SQL: LiteralString = """
SELECT h.thread_id
FROM opc_thread_head h
CROSS JOIN LATERAL (
    SELECT k.metadata FROM checkpoints k
    WHERE k.thread_id = h.thread_id AND k.checkpoint_ns = ''
    ORDER BY k.checkpoint_id DESC LIMIT 1
) latest
WHERE h.thread_id >= coalesce(%(after_thread)s::text, '')
  AND h.thread_id IS DISTINCT FROM %(after_thread)s::text
  AND CASE WHEN latest.metadata @> %(filter)s THEN 1 ELSE 0 END <> 0
ORDER BY h.thread_id
LIMIT %(limit)s
"""

# ── adelete_threads_matching ────────────────────────────────────────────────────────────

# The threads any of whose checkpoints, in any namespace, has metadata containing the
# filter. No index serves `@>`, so a page reads `checkpoints` once: whole, or in key order
# until it is full. A NULL `after_thread` starts before every id, "" included.
MATCHING_THREADS_SQL: LiteralString = """
SELECT DISTINCT thread_id FROM checkpoints
WHERE metadata @> %(filter)s
  AND (%(after_thread)s::text IS NULL OR thread_id > %(after_thread)s::text)
ORDER BY thread_id
LIMIT %(limit)s
"""
