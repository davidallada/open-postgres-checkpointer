"""SQL statements for ``open_postgres_checkpointer.ext``."""

from __future__ import annotations

from typing import LiteralString

from open_postgres_checkpointer import _sql as _core_sql

# ── aget_latest_tuples ──────────────────────────────────────────────────────────────────

# Latest checkpoint per requested thread in one namespace, decoded through core `_load_page`.
LATEST_TUPLES_SQL: LiteralString = _core_sql._read_sql(  # pyright: ignore[reportPrivateUsage]
    """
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
)


# ── aget_channel_values ─────────────────────────────────────────────────────────────────


def _channel_values_sql(target: LiteralString) -> LiteralString:
    """Single-statement fetch of only the requested channels' inline values and blobs
    (plus any patch bases) for one checkpoint."""
    bases = _core_sql._with_bases(skip=False)  # pyright: ignore[reportPrivateUsage]
    return f"""
WITH cp AS MATERIALIZED (
    SELECT thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata
    FROM checkpoints
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s{target}
),
wanted_ch AS (
    SELECT ch FROM unnest(%(channels)s::text[]) AS u(ch)
),
vers AS MATERIALIZED (
    SELECT c.thread_id, c.checkpoint_ns, w.ch AS channel,
           c.checkpoint -> 'channel_versions' ->> w.ch AS version,
           c.checkpoint -> 'channel_values' -> w.ch AS inline,
           coalesce((c.checkpoint -> 'channel_values') ? w.ch, FALSE) AS has_inline,
           coalesce(
               jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'
               AND (c.metadata -> 'counters_since_delta_snapshot') ? w.ch,
               FALSE
           ) AS is_delta
    FROM cp c
    CROSS JOIN wanted_ch w
),
keys AS (
    SELECT thread_id, checkpoint_ns, channel, version FROM vers WHERE version IS NOT NULL
),
{bases}
SELECT 'c'::text AS kind, v.channel, v.version, v.inline, v.has_inline, v.is_delta,
       NULL::text AS type, NULL::bytea AS blob, NULL::text AS base_version
FROM vers v
UNION ALL
SELECT 'b'::text AS kind, k.channel, bl.version, NULL::jsonb, FALSE, FALSE,
       bl.type, bl.blob, k.base_version
FROM wanted k
CROSS JOIN LATERAL (
    SELECT version, type, blob FROM checkpoint_blobs
    WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel AND version = k.version
    LIMIT 1
) bl
"""  # noqa: S608 -- interpolates only fixed predicates


CHANNEL_VALUES_BY_ID_SQL: LiteralString = _channel_values_sql(
    " AND checkpoint_id = %(checkpoint_id)s"
)
CHANNEL_VALUES_LATEST_SQL: LiteralString = _channel_values_sql(
    " ORDER BY checkpoint_id DESC LIMIT 1"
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

# Copy a source thread's root parent chain up to `checkpoint_id` (plus, when
# `include_subgraphs` is true, the subgraph checkpoints whose run's root checkpoint is in
# that chain, with their ancestors in their namespace) into an unoccupied `target` thread
# in one snapshot statement. Carries patches as patches and sets a fresh head row at
# `checkpoint_id`.
FORK_THREAD_SQL: LiteralString = f"""
WITH RECURSIVE state AS (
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
          -- base's lineage rule: an overwritten checkpoint can name a newer one as its
          -- parent, which upstream's walk, paging downwards from the target, never reaches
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
),
selected_checkpoints AS MATERIALIZED (
    SELECT c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id, c.type,
           c.checkpoint, c.metadata
    FROM checkpoints c
    WHERE c.thread_id = %(source)s
      AND (
          (c.checkpoint_ns = '' AND c.checkpoint_id IN (SELECT checkpoint_id FROM root_ids))
          OR (c.checkpoint_ns, c.checkpoint_id)
             IN (SELECT checkpoint_ns, checkpoint_id FROM sub_ids)
      )
),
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
selected_writes AS MATERIALIZED (
    SELECT w.checkpoint_ns, w.checkpoint_id, w.task_id, w.task_path, w.idx,
           w.channel, w.type, w.blob
    FROM checkpoint_writes w
    WHERE w.thread_id = %(source)s
      AND (
          (w.checkpoint_ns = '' AND w.checkpoint_id IN (SELECT checkpoint_id FROM root_ids))
          OR (w.checkpoint_ns, w.checkpoint_id)
             IN (SELECT checkpoint_ns, checkpoint_id FROM sub_ids)
      )
),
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
"""  # noqa: S608 -- interpolates only core's fixed fragments


# ── aget_channel_history ────────────────────────────────────────────────────────────────


def _channel_history_sql(target: LiteralString) -> LiteralString:
    """Walk the parent chain from one checkpoint to root for a single channel.

    Returns three row kinds in one snapshot:
    - ``c``: each checkpoint hop on the chain (``depth`` 0 at target, increasing toward root);
    - ``b``: each distinct stored blob version for ``%(channel)s`` on the chain (plus its
      ``opc_blob_patch`` base);
    - ``w``: pending writes for ``%(channel)s`` on those hops (populated only when at least
      one hop records ``counters_since_delta_snapshot`` for ``%(channel)s``).
    """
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
          -- as the base lineage walk (`_sql.py`): upstream never reaches an ancestor
          -- newer than the target, which an overwritten checkpoint can name as its parent
          AND checkpoint_id <= w.target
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
           c.checkpoint -> 'channel_versions' ->> %(channel)s AS version,
           c.checkpoint -> 'channel_values' -> %(channel)s AS inline,
           coalesce((c.checkpoint -> 'channel_values') ? %(channel)s, FALSE) AS has_inline,
           coalesce(
               jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'
               AND (c.metadata -> 'counters_since_delta_snapshot') ? %(channel)s,
               FALSE
           ) AS is_delta,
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
vers AS MATERIALIZED (
    SELECT DISTINCT version FROM chain WHERE version IS NOT NULL
),
blob_keys AS MATERIALIZED (
    SELECT v.version, p.base_version
    FROM vers v
    LEFT JOIN LATERAL (
        SELECT base_version FROM opc_blob_patch
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND channel = %(channel)s AND version = v.version
        LIMIT 1
    ) p ON TRUE
),
fetch_keys AS (
    SELECT version, base_version FROM blob_keys
    UNION
    SELECT base_version, NULL FROM blob_keys WHERE base_version IS NOT NULL
),
has_delta AS (
    SELECT EXISTS (SELECT 1 FROM chain WHERE is_delta) AS need_writes
)
SELECT 'c'::text AS kind, c.depth, c.checkpoint_id, c.parent_checkpoint_id,
       c.version, c.inline, c.has_inline, c.is_delta, c.metadata, c.created_at,
       NULL::text AS type, NULL::bytea AS blob, NULL::text AS base_version,
       NULL::text AS task_id, NULL::text AS task_path, NULL::int AS idx
FROM chain c
UNION ALL
SELECT 'b'::text, NULL::int, NULL::text, NULL::text,
       bl.version, NULL::jsonb, FALSE, FALSE, NULL::jsonb, NULL::text,
       bl.type, bl.blob, k.base_version, NULL::text, NULL::text, NULL::int
FROM fetch_keys k
CROSS JOIN LATERAL (
    SELECT version, type, blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND channel = %(channel)s AND version = k.version
    LIMIT 1
) bl
UNION ALL
SELECT 'w'::text, c.depth, c.checkpoint_id, NULL::text,
       NULL::text, NULL::jsonb, FALSE, FALSE, NULL::jsonb, NULL::text,
       cw.type, cw.blob, NULL::text, cw.task_id, cw.task_path, cw.idx
FROM chain c
CROSS JOIN LATERAL (
    SELECT type, blob, task_id, task_path, idx FROM checkpoint_writes
    WHERE (SELECT need_writes FROM has_delta)
      AND thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND checkpoint_id = c.checkpoint_id AND channel = %(channel)s
    OFFSET 0
) cw
"""  # noqa: S608 -- interpolates only fixed predicates


CHANNEL_HISTORY_BY_ID_SQL: LiteralString = _channel_history_sql(
    " AND checkpoint_id = %(checkpoint_id)s"
)
CHANNEL_HISTORY_LATEST_SQL: LiteralString = _channel_history_sql(
    " ORDER BY checkpoint_id DESC LIMIT 1"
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
STREAM_BLOB_KEYS_SQL: LiteralString = """
SELECT b.checkpoint_ns, b.channel, b.version, b.stored, b.base_version,
       coalesce(octet_length(f.blob), 0) AS base_stored
FROM (
    SELECT checkpoint_ns, channel, version, max(stored) AS stored,
           max(base_version) AS base_version
    FROM (
        SELECT checkpoint_ns, channel, version,
               coalesce(octet_length(blob), 0) AS stored, NULL::text AS base_version
        FROM checkpoint_blobs WHERE thread_id = %(thread_id)s
        UNION ALL
        SELECT checkpoint_ns, channel, version, 0, base_version
        FROM opc_blob_patch WHERE thread_id = %(thread_id)s
    ) r
    GROUP BY checkpoint_ns, channel, version
) b
LEFT JOIN LATERAL (
    SELECT blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = b.checkpoint_ns
      AND channel = b.channel AND version = b.base_version
    LIMIT 1
) f ON TRUE
ORDER BY b.checkpoint_ns, b.channel, b.version
"""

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
# the statements before this one inserted.
IMPORT_HEAD_SQL: LiteralString = """
INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT %(target)s,
       (SELECT max(checkpoint_id) FROM checkpoints
        WHERE thread_id = %(target)s AND checkpoint_ns = ''),
       nextval('opc_head_seq')
ON CONFLICT (thread_id) DO UPDATE
SET head_id = EXCLUDED.head_id, seq = EXCLUDED.seq, touched_at = now()
"""
