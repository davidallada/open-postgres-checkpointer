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
blob_keys AS MATERIALIZED (
    SELECT v.thread_id, v.checkpoint_ns, v.channel, v.version, p.base_version
    FROM vers v
    LEFT JOIN LATERAL (
        SELECT base_version FROM opc_blob_patch
        WHERE thread_id = v.thread_id AND checkpoint_ns = v.checkpoint_ns
          AND channel = v.channel AND version = v.version
        LIMIT 1
    ) p ON TRUE
    WHERE v.version IS NOT NULL
),
fetch_keys AS (
    SELECT thread_id, checkpoint_ns, channel, version, base_version FROM blob_keys
    UNION
    SELECT thread_id, checkpoint_ns, channel, base_version, NULL FROM blob_keys
    WHERE base_version IS NOT NULL
)
SELECT 'c'::text AS kind, v.channel, v.version, v.inline, v.has_inline, v.is_delta,
       NULL::text AS type, NULL::bytea AS blob, NULL::text AS base_version
FROM vers v
UNION ALL
SELECT 'b'::text AS kind, k.channel, bl.version, NULL::jsonb, FALSE, FALSE,
       bl.type, bl.blob, k.base_version
FROM fetch_keys k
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

# Copy a source thread's root parent chain up to `checkpoint_id` (plus matching subgraph
# namespaces when `include_subgraphs` is true) into an unoccupied `target` thread in one
# snapshot statement. Carries patches as patches and sets a fresh head row at `checkpoint_id`.
FORK_THREAD_SQL: LiteralString = """
WITH RECURSIVE state AS (
    SELECT EXISTS (SELECT 1 FROM checkpoints WHERE thread_id = %(target)s)
           OR EXISTS (SELECT 1 FROM checkpoint_blobs WHERE thread_id = %(target)s)
           OR EXISTS (SELECT 1 FROM checkpoint_writes WHERE thread_id = %(target)s)
               AS occupied,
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
    JOIN checkpoints c
      ON c.thread_id = %(source)s AND c.checkpoint_ns = ''
     AND c.checkpoint_id = w.parent_checkpoint_id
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
sub_nss AS MATERIALIZED (
    SELECT DISTINCT c.checkpoint_ns
    FROM checkpoints c
    WHERE %(include_subgraphs)s
      AND c.thread_id = %(source)s
      AND c.checkpoint_ns <> ''
      AND (c.metadata -> 'parents' ->> '') IN (SELECT checkpoint_id FROM root_ids)
),
selected_checkpoints AS MATERIALIZED (
    SELECT c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id, c.type,
           c.checkpoint, c.metadata
    FROM checkpoints c
    WHERE c.thread_id = %(source)s
      AND (
          (c.checkpoint_ns = '' AND c.checkpoint_id IN (SELECT checkpoint_id FROM root_ids))
          OR c.checkpoint_ns IN (SELECT checkpoint_ns FROM sub_nss)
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
          OR w.checkpoint_ns IN (SELECT checkpoint_ns FROM sub_nss)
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
copied_checkpoints AS (
    INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
                             type, checkpoint, metadata)
    SELECT %(target)s, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type,
           checkpoint, metadata
    FROM selected_checkpoints WHERE (SELECT go FROM go)
    RETURNING 1
),
copied_blobs AS (
    INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
    SELECT %(target)s, checkpoint_ns, channel, version, type, blob
    FROM selected_blobs WHERE (SELECT go FROM go)
    RETURNING 1
),
copied_writes AS (
    INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id,
                                   task_path, idx, channel, type, blob)
    SELECT %(target)s, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel,
           type, blob
    FROM selected_writes WHERE (SELECT go FROM go)
    RETURNING 1
),
copied_patches AS (
    INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
    SELECT %(target)s, checkpoint_ns, channel, version, base_version
    FROM needed_patches WHERE (SELECT go FROM go)
),
copied_head AS (
    INSERT INTO opc_thread_head (thread_id, head_id, seq)
    SELECT %(target)s, %(checkpoint_id)s, nextval('opc_head_seq')
    WHERE (SELECT go FROM go)
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = EXCLUDED.head_id, seq = EXCLUDED.seq, touched_at = now()
)
SELECT r.occupied, r.missing, r.refused,
       (SELECT count(*) FROM copied_checkpoints)
       + (SELECT count(*) FROM copied_blobs)
       + (SELECT count(*) FROM copied_writes) AS copied
FROM refusal r
"""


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
WITH RECURSIVE walk(depth, checkpoint_id, parent_checkpoint_id) AS (
    SELECT 0, t.checkpoint_id, t.parent_checkpoint_id
    FROM (
        SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s{target}
    ) t
  UNION ALL
    SELECT w.depth + 1, c.checkpoint_id, c.parent_checkpoint_id
    FROM walk w
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
     AND c.checkpoint_id = w.parent_checkpoint_id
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
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
     AND c.checkpoint_id = h.checkpoint_id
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
