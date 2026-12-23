"""The SQL statements of the saver, thread listing, ``rehydrate``, ``calibrate`` and
``compact``, built from fixed fragments.

Migrations live in ``_migrations.py``, and the statements of ``ext`` in ``ext/_sql.py``,
which builds on fragments of this module. A rule about ``opc_thread_head`` must hold there
too: a fork and an import write that table as well.
"""

from __future__ import annotations

from typing import LiteralString

from langgraph.checkpoint.serde.types import TASKS


def _ensure_head(cond: LiteralString) -> LiteralString:
    """The ``held`` and ``head`` CTEs, which give the thread a head row if it has none.

    They act only when the fixed predicate ``cond`` holds and the statement's ``refused``
    CTE, which must come first, is false. A new row has generation 0 and no head
    checkpoint. An existing row is never refreshed.

    ``held`` locks an existing row FOR KEY SHARE until the statement's transaction ends.
    A put's head move does not wait on that lock, but the sweep's FOR UPDATE SKIP LOCKED
    skips the row. Without the lock, the sweep could delete the thread while this
    statement's rows are still uncommitted: the delete would not see them, and they would
    be left with no head row. When the sweep deleted the row first, ``held`` finds no row,
    so ``head`` inserts a new one.

    One race is left open. When two of these statements start at once on a thread with no
    head row, one inserts it; the other's ``head`` waits for that commit, then does nothing,
    so it holds no lock on the row. A delete that runs after the first commit and before the
    second does not wait for the second statement, whose rows are then left with no head
    row: no sweep finds them until the next put or write to the thread gives it a new one.
    Locking the row there (``DO UPDATE``) would close it, by a change to the SQL every
    subgraph put runs.
    """
    return f"""held AS (
    SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s AND {cond} FOR KEY SHARE
),
head AS (
    INSERT INTO opc_thread_head (thread_id, head_id, seq)
    SELECT %(thread_id)s, NULL, 0
    WHERE {cond} AND NOT (SELECT refused FROM refused) AND NOT EXISTS (SELECT 1 FROM held)
    ON CONFLICT (thread_id) DO NOTHING
)"""  # noqa: S608 -- interpolates only callers' fixed predicates


# One put. Upstream's two statements (blobs, then the checkpoint) as one, plus each patch's
# side row and the thread's head row. One statement is one round trip and one transaction,
# so a put retried after a lost reply is idempotent: it stores the same rows again and
# keeps the head's generation. Conflict rules are upstream's.
#
# Returns one row per stored value this statement inserted (none for a put with no stored
# value). A refused put writes nothing and returns one row whose `refusal` says why:
# - `patching_off`: `rehydrate` has turned patching off and the put holds a row of ours
#   (`ours`). The switch is read in the snapshot the inserts use, so a put either sees it
#   or started before it was set (rehydrate waits those out).
# - `fenced`: the head row refused the put.
#
# The fence. A read's token is `token_seq`, the head
# row's generation when it read (0 when it found no row; an adopted thread's backfilled row
# is generation 0 too), `token_at`, the checkpoint it returned, and (from `aget_tuple`,
# ADR-0047) `read_id`, a per-read claim id shared across all writes and puts of one run.
# A root-namespace put carrying a token is admitted by one of four arms:
# - retry: the head is already this checkpoint;
# - forward: the head is the put's parent, with no conflicting active claim
#   (`claim_id IS NULL OR abs(claim_seq) <> seq OR claim_id = read_id`);
# - from-the-read: the head's generation is still the token's — or this run claimed it
#   with `aput_writes` before its first `aput` (`claim_id = read_id AND claim_seq = -seq`) —
#   and the put's parent is `token_at` (time travel, a fork);
# - token-0: the thread has no head row (`created`), the token's generation is 0, and the
#   put's parent is `token_at`.
# All but retry also need the parent checkpoint to exist (`parent`). A put without a token
# is admitted. Admitting moves the head to this checkpoint under a new generation and
# records `(claim_id = read_id, claim_seq = +new_seq)` (or NULLs when `read_id` is NULL;
# positive `claim_seq` marks a head moved by `aput`, negative marks a pre-`aput` claim by
# `aput_writes`, and `abs(claim_seq) <> seq` ignores stale claims after an older replica
# moves `seq`).
# A second writer waits on the first's row lock, then re-checks against the committed row;
# so does an insert that meets a row committed after the statement's snapshot.
#
# `%(blobs)b`, not `%(blobs)s`: psycopg sends a `%s` list of bytes as a text array,
# hex-escaped at twice the blob's size, which the client spends CPU encoding and the
# server spends time parsing.
PUT_SQL: LiteralString = f"""
WITH refused AS (
    SELECT %(ours)s AND EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
-- One sequence draw shared by `seq` and `claim_seq` so both always match when a claim is
-- active (and diverge if an older replica moves `seq` without knowing `claim_seq`).
next_seq AS MATERIALIZED (
    SELECT nextval('opc_head_seq') AS v
    WHERE %(checkpoint_ns)s = '' AND NOT (SELECT refused FROM refused)
),
-- A head row cannot tell a thread from one deleted under it (upstream's delete_thread
-- leaves the row; generation 0 is also every adopted thread's); the put's parent still
-- being there can. The forward and from-the-read arms build on the parent, so both need it.
parent AS (
    SELECT EXISTS (SELECT 1 FROM checkpoints
                   WHERE thread_id = %(thread_id)s AND checkpoint_ns = ''
                     AND checkpoint_id = %(parent_checkpoint_id)s) AS parent_exists
),
moved AS (
    UPDATE opc_thread_head h
    SET head_id = %(checkpoint_id)s,
        -- a retry of the put that made this the head leaves the head as it is
        seq = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.seq
                   ELSE (SELECT v FROM next_seq) END,
        claim_id = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.claim_id
                        ELSE %(read_id)s::text END,
        claim_seq = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.claim_seq
                         WHEN %(read_id)s::text IS NULL THEN NULL
                         ELSE (SELECT v FROM next_seq) END,
        touched_at = now()
    WHERE h.thread_id = %(thread_id)s AND %(checkpoint_ns)s = ''
      AND NOT (SELECT refused FROM refused)
      AND (%(token_seq)s::bigint IS NULL
           OR h.head_id = %(checkpoint_id)s
           OR (((h.head_id = %(parent_checkpoint_id)s
                 AND (h.claim_id IS NULL OR abs(h.claim_seq) <> h.seq
                      OR h.claim_id = %(read_id)s::text))
                OR ((h.seq = %(token_seq)s
                     OR (h.claim_id = %(read_id)s::text AND h.claim_seq = -h.seq))
                    AND %(parent_checkpoint_id)s = %(token_at)s))
               AND (SELECT parent_exists FROM parent)))
    RETURNING 1
),
created AS (
    INSERT INTO opc_thread_head AS h (thread_id, head_id, seq, claim_id, claim_seq)
    SELECT %(thread_id)s, %(checkpoint_id)s, (SELECT v FROM next_seq),
           %(read_id)s::text,
           CASE WHEN %(read_id)s::text IS NULL THEN NULL ELSE (SELECT v FROM next_seq) END
    WHERE %(checkpoint_ns)s = '' AND NOT (SELECT refused FROM refused)
      AND (%(token_seq)s::bigint IS NULL
           OR (%(token_seq)s = 0 AND %(parent_checkpoint_id)s = %(token_at)s
               AND (SELECT parent_exists FROM parent)))
      AND (NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s)
           -- moved admits every tokenless put, so moving nothing means the row this
           -- snapshot shows was deleted under it (a sweep): the thread needs a new one
           OR (%(token_seq)s::bigint IS NULL AND NOT EXISTS (SELECT 1 FROM moved)))
    -- A row committed after this statement's snapshot (`moved` cannot see it): the run's
    -- own writes made it, or a racing put. `moved`'s rule, on its newest version
    -- under its row lock; the WHERE above already holds the token-0 arm's other terms.
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = EXCLUDED.head_id,
        seq = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.seq ELSE EXCLUDED.seq END,
        claim_id = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.claim_id
                        ELSE EXCLUDED.claim_id END,
        claim_seq = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.claim_seq
                         ELSE EXCLUDED.claim_seq END,
        touched_at = now()
    WHERE %(token_seq)s::bigint IS NULL
       OR h.head_id = %(checkpoint_id)s
       OR (h.head_id = %(parent_checkpoint_id)s
           AND (h.claim_id IS NULL OR abs(h.claim_seq) <> h.seq
                OR h.claim_id = %(read_id)s::text))
       OR (h.claim_id = %(read_id)s::text AND h.claim_seq = -h.seq
           AND %(parent_checkpoint_id)s = %(token_at)s)
       OR h.seq = 0
    RETURNING 1
),
-- A subgraph put is not fenced, but gives its thread a head row as a write does
-- (_put_writes_sql), or a run swept under leaves its subgraph's checkpoints with no row.
{_ensure_head("%(checkpoint_ns)s <> ''")},
gate AS (
    SELECT refused,
           NOT refused AND (%(checkpoint_ns)s <> '' OR %(token_seq)s IS NULL
                            OR EXISTS (SELECT 1 FROM moved)
                            OR EXISTS (SELECT 1 FROM created)) AS go
    FROM refused
),
blobs AS (
    INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
    SELECT %(thread_id)s, %(checkpoint_ns)s, b.channel, b.version, b.type, b.blob
    FROM unnest(%(channels)s::text[], %(versions)s::text[], %(types)s::text[],
                %(blobs)b::bytea[]) AS b(channel, version, type, blob)
    WHERE (SELECT go FROM gate) AND b.channel IS NOT NULL
    ON CONFLICT (thread_id, checkpoint_ns, channel, version) DO NOTHING
    RETURNING channel, version
),
-- only for a patch row inserted above: a retry finds its blob row and inserts neither
patches AS (
    INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
    SELECT %(thread_id)s, %(checkpoint_ns)s, b.channel, b.version, p.base_version
    FROM blobs b
    JOIN unnest(%(patch_channels)s::text[], %(base_versions)s::text[])
        AS p(channel, base_version) ON p.channel = b.channel
),
checkpoint AS (
    INSERT INTO checkpoints
        (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata)
    SELECT %(thread_id)s, %(checkpoint_ns)s, %(checkpoint_id)s, %(parent_checkpoint_id)s,
           %(checkpoint)s, %(metadata)s
    WHERE (SELECT go FROM gate)
    ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id)
    DO UPDATE SET checkpoint = EXCLUDED.checkpoint, metadata = EXCLUDED.metadata
)
SELECT channel, version, NULL AS refusal FROM blobs
UNION ALL
SELECT NULL, NULL, CASE WHEN refused THEN 'patching_off' ELSE 'fenced' END
FROM gate WHERE NOT go
"""  # noqa: S608 -- interpolates only this module's fixed fragments

# The thread's head as committed now, for a fenced put's error message: the put's own
# statement read it in a snapshot older than the writer that won.
HEAD_SQL: LiteralString = (
    "SELECT head_id FROM opc_thread_head WHERE thread_id = %(thread_id)s"
)

# The full copy each named channel's value rests on in one checkpoint: the value itself, or
# a patch's base. A writer that does not hold a base fetches it here; a channel the
# checkpoint holds no stored value for (the run's input) gets none, and neither does one
# whose base is stored larger than the writer could use (``limits``).
BASES_SQL: LiteralString = """
SELECT w.channel, f.version, f.type, f.blob
FROM checkpoints c
CROSS JOIN unnest(%(channels)s::text[], %(limits)s::bigint[]) AS w(channel, max_len)
CROSS JOIN LATERAL (
    SELECT c.checkpoint -> 'channel_versions' ->> w.channel AS version
) v
CROSS JOIN LATERAL (
    SELECT coalesce(
        (SELECT base_version FROM opc_blob_patch
         WHERE thread_id = c.thread_id AND checkpoint_ns = c.checkpoint_ns
           AND channel = w.channel AND version = v.version),
        v.version) AS version
) b
CROSS JOIN LATERAL (
    SELECT version, type, blob FROM checkpoint_blobs
    WHERE thread_id = c.thread_id AND checkpoint_ns = c.checkpoint_ns
      AND channel = w.channel AND version = b.version AND type <> 'empty'
      AND octet_length(blob) <= w.max_len
    LIMIT 1
) f
WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
  AND c.checkpoint_id = %(checkpoint_id)s
  AND v.version IS NOT NULL
"""

# ── copy_thread ─────────────────────────────────────────────────────────────────────────

# Taken first in copy_thread's transaction, so concurrent copies to one destination run one
# at a time and the later one's statement sees the earlier one's rows. Two keys: the
# two-int keyspace never meets setup()'s one-key lock. ASCII "opct".
COPY_LOCK_SQL: LiteralString = (
    "SELECT pg_advisory_xact_lock(1869636468, hashtext(%(target)s))"
)


def copy_rows_sql(
    checkpoints: LiteralString,
    blobs: LiteralString,
    writes: LiteralString,
    patches: LiteralString,
    *,
    where: LiteralString,
    head_id: LiteralString,
) -> LiteralString:
    """The CTEs that write a copy: ``copied_checkpoints``, ``copied_blobs``,
    ``copied_writes``, ``copied_patches``, ``copied_head`` and the transcripts the copied
    pointers read. The statement must be ``WITH RECURSIVE``.

    Each of the first four arguments names a table or CTE with the columns of the table
    it fills. Its rows matching ``where`` go in under ``%(target)s`` when the statement's
    ``go`` CTE, which must come first, is true. When anything was copied the target gets a
    head row at ``head_id``, a fixed expression.
    """
    return f"""copied_checkpoints AS (
    INSERT INTO checkpoints (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id,
                             type, checkpoint, metadata)
    SELECT %(target)s, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type,
           checkpoint, metadata
    FROM {checkpoints} WHERE {where} AND (SELECT go FROM go)
    RETURNING 1
),
copied_blobs AS (
    INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
    SELECT %(target)s, checkpoint_ns, channel, version, type, blob
    FROM {blobs} WHERE {where} AND (SELECT go FROM go)
    RETURNING 1
),
copied_writes AS (
    INSERT INTO checkpoint_writes (thread_id, checkpoint_ns, checkpoint_id, task_id,
                                   task_path, idx, channel, type, blob)
    SELECT %(target)s, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel,
           type, blob
    FROM {writes} WHERE {where} AND (SELECT go FROM go)
    RETURNING 1
),
-- the patch rows' keys reference the blob rows above; checked at the statement's end
copied_patches AS (
    INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
    SELECT %(target)s, checkpoint_ns, channel, version, base_version
    FROM {patches} WHERE {where} AND (SELECT go FROM go)
),
-- a new generation, so no token read from an earlier thread of this id matches; replaces
-- a row upstream's delete_thread left behind
copied_head AS (
    INSERT INTO opc_thread_head (thread_id, head_id, seq)
    SELECT %(target)s,
           {head_id},
           nextval('opc_head_seq')
    WHERE EXISTS (SELECT 1 FROM copied_checkpoints) OR EXISTS (SELECT 1 FROM copied_blobs)
       OR EXISTS (SELECT 1 FROM copied_writes)
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = EXCLUDED.head_id, seq = EXCLUDED.seq,
        claim_id = NULL, claim_seq = NULL, touched_at = now()
){copy_transcripts_sql(blobs, where)}"""  # noqa: S608 -- interpolates only callers' fixed fragments


def read_transcripts_sql(thread: LiteralString) -> LiteralString:
    """The recursive CTE ``read_transcripts``: each transcript of ``thread`` that the rows of
    the CTE ``pointers`` read, and how far. One read in several ways can have a row for each,
    so the highest ``head`` counts."""
    return f"""read_transcripts(checkpoint_ns, transcript_id, head) AS (
    SELECT checkpoint_ns, transcript_id, max(head) FROM pointers
    GROUP BY checkpoint_ns, transcript_id
  UNION
    -- a fork reads its parent up to its fork point
    SELECT t.checkpoint_ns, t.parent_transcript_id, least(r.head, t.fork_seq)
    FROM read_transcripts r
    JOIN opc_transcript t
      ON t.thread_id = {thread} AND t.checkpoint_ns = r.checkpoint_ns
     AND t.transcript_id = r.transcript_id
    WHERE t.parent_transcript_id IS NOT NULL
)"""  # noqa: S608 -- interpolates only callers' fixed fragments


def copy_transcripts_sql(blobs: LiteralString, where: LiteralString) -> LiteralString:
    """The last CTEs of :func:`copy_rows_sql`, with its ``blobs`` and ``where``: the
    pointers among the copied values, and the transcripts they read (ADR-0067)."""
    return f""",
pointers AS MATERIALIZED (
    SELECT r.checkpoint_ns, r.channel, r.version, r.transcript_id, r.head
    FROM opc_transcript_ref r
    WHERE r.thread_id = %(source)s
      AND EXISTS (SELECT 1 FROM (SELECT * FROM {blobs} WHERE {where}) b
                  WHERE b.checkpoint_ns = r.checkpoint_ns AND b.channel = r.channel
                    AND b.version = r.version)
),
{read_transcripts_sql("%(source)s")},
needed_transcripts AS MATERIALIZED (
    SELECT checkpoint_ns, transcript_id, max(head) AS head FROM read_transcripts
    WHERE (SELECT go FROM go)
    GROUP BY checkpoint_ns, transcript_id
),
copied_transcripts AS (
    INSERT INTO opc_transcript
        (thread_id, checkpoint_ns, transcript_id, parent_transcript_id, fork_seq)
    SELECT %(target)s, t.checkpoint_ns, t.transcript_id, t.parent_transcript_id, t.fork_seq
    FROM needed_transcripts n
    JOIN opc_transcript t
      ON t.thread_id = %(source)s AND t.checkpoint_ns = n.checkpoint_ns
     AND t.transcript_id = n.transcript_id
),
copied_entries AS (
    INSERT INTO opc_transcript_entry
        (thread_id, checkpoint_ns, transcript_id, seq, message_id, type, blob)
    SELECT %(target)s, e.checkpoint_ns, e.transcript_id, e.seq, e.message_id, e.type, e.blob
    FROM needed_transcripts n
    JOIN opc_transcript_entry e
      ON e.thread_id = %(source)s AND e.checkpoint_ns = n.checkpoint_ns
     AND e.transcript_id = n.transcript_id AND e.seq <= n.head
),
copied_pointers AS (
    INSERT INTO opc_transcript_ref
        (thread_id, checkpoint_ns, channel, version, transcript_id, head)
    SELECT %(target)s, checkpoint_ns, channel, version, transcript_id, head
    FROM pointers WHERE (SELECT go FROM go)
)"""  # noqa: S608 -- interpolates only callers' fixed fragments


# Whether the copy's target thread already has rows; COPY_TARGET_ROWS_SQL counts the same
# three tables.
TARGET_OCCUPIED: LiteralString = """EXISTS (SELECT 1 FROM checkpoints WHERE thread_id = %(target)s)
           OR EXISTS (SELECT 1 FROM checkpoint_blobs WHERE thread_id = %(target)s)
           OR EXISTS (SELECT 1 FROM checkpoint_writes WHERE thread_id = %(target)s)
               AS occupied"""

_COPY_WRITES = copy_rows_sql(
    "checkpoints",
    "checkpoint_blobs",
    "checkpoint_writes",
    "opc_blob_patch",
    where="thread_id = %(source)s",
    head_id="""(SELECT max(checkpoint_id) FROM checkpoints
            WHERE thread_id = %(source)s AND checkpoint_ns = '')""",
)

# Every row of the source thread under the target's id, in one statement and so one
# snapshot, unless the target holds any row or `rehydrate`'s switch is on while the source
# holds rows of ours (a copy is SQL only and never decodes; a finished rehydrate leaves
# none, so this refuses only a copy during one). Returns whether each refusal applied, and
# the total of checkpoint, blob and write rows it copied (compared with
# COPY_TARGET_ROWS_SQL's total).
COPY_THREAD_SQL: LiteralString = f"""
WITH RECURSIVE state AS (
    SELECT {TARGET_OCCUPIED},
           EXISTS (SELECT 1 FROM opc_patching_off)
           AND (EXISTS (SELECT 1 FROM checkpoint_blobs
                        WHERE thread_id = %(source)s AND type LIKE 'opc:%%')
                OR EXISTS (SELECT 1 FROM checkpoint_writes
                           WHERE thread_id = %(source)s AND type LIKE 'opc:%%'))
               AS refused
),
go AS (SELECT NOT (occupied OR refused) AS go FROM state),
{_COPY_WRITES}
SELECT occupied, refused,
       (SELECT count(*) FROM copied_checkpoints) + (SELECT count(*) FROM copied_blobs)
       + (SELECT count(*) FROM copied_writes) AS copied
FROM state
"""  # noqa: S608 -- interpolates only this module's fixed fragments

# The destination's rows, in copy_thread's transaction after COPY_THREAD_SQL and so in a
# newer snapshot: a put to the destination that the copy's statement waited on (its head
# row) has committed, and its rows show here beside the copied ones.
COPY_TARGET_ROWS_SQL: LiteralString = """
SELECT (SELECT count(*) FROM checkpoints WHERE thread_id = %(target)s)
       + (SELECT count(*) FROM checkpoint_blobs WHERE thread_id = %(target)s)
       + (SELECT count(*) FROM checkpoint_writes WHERE thread_id = %(target)s)
"""


# Pending writes (ADR-0047). Root-namespace writes carrying a 4-element read token
# (`token_seq`, `token_at`, `read_id`) are fenced via a per-read claim on `opc_thread_head`:
# - first write of the run (`h.seq = token_seq`, or `token_seq = 0` with no head row yet)
#   advances `seq` and sets `(claim_id = read_id, claim_seq = -new_seq)` when `token_at`
#   still exists (negative `claim_seq` lets the run's first `aput` still use the
#   from-the-read arm for time-travel or adopted threads);
# - subsequent writes of the same run (`h.claim_id = read_id AND abs(h.claim_seq) = h.seq`)
#   stay admitted without bumping `seq` again (covers parallel Send tasks, `__interrupt__`
#   after `__resume__`, and post-`aput` steps).
# Subgraph writes and tokenless / legacy 3-element writes are unfenced and keep
# `_ensure_head` so a thread whose only rows are writes still expires.
# Returns `refusal`: 'patching_off', 'fenced', or NULL.
def _put_writes_sql(on_conflict: LiteralString) -> LiteralString:
    return f"""-- checkpoint_writes
WITH refused AS (
    SELECT %(ours)s AND EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
next_seq AS MATERIALIZED (
    SELECT nextval('opc_head_seq') AS v
    WHERE %(checkpoint_ns)s = '' AND %(read_id)s::text IS NOT NULL
      AND NOT (SELECT refused FROM refused)
),
parent AS (
    SELECT EXISTS (SELECT 1 FROM checkpoints
                   WHERE thread_id = %(thread_id)s AND checkpoint_ns = ''
                     AND checkpoint_id = %(token_at)s) AS parent_exists
),
claimed AS (
    UPDATE opc_thread_head h
    SET seq = CASE
            WHEN h.claim_id = %(read_id)s::text AND abs(h.claim_seq) = h.seq THEN h.seq
            ELSE (SELECT v FROM next_seq)
        END,
        claim_id = %(read_id)s::text,
        claim_seq = CASE
            WHEN h.claim_id = %(read_id)s::text AND abs(h.claim_seq) = h.seq
                THEN h.claim_seq
            ELSE -(SELECT v FROM next_seq)
        END,
        touched_at = now()
    WHERE h.thread_id = %(thread_id)s
      AND %(checkpoint_ns)s = ''
      AND %(read_id)s::text IS NOT NULL
      AND NOT (SELECT refused FROM refused)
      AND (
          (h.claim_id = %(read_id)s::text AND abs(h.claim_seq) = h.seq)
          OR (h.seq = %(token_seq)s::bigint AND (SELECT parent_exists FROM parent))
      )
    RETURNING 1
),
created AS (
    INSERT INTO opc_thread_head AS h (thread_id, head_id, seq, claim_id, claim_seq)
    SELECT %(thread_id)s, %(token_at)s, (SELECT v FROM next_seq),
           %(read_id)s::text, -(SELECT v FROM next_seq)
    WHERE %(checkpoint_ns)s = ''
      AND %(read_id)s::text IS NOT NULL
      AND NOT (SELECT refused FROM refused)
      AND %(token_seq)s::bigint = 0
      AND (SELECT parent_exists FROM parent)
      AND NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s)
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = COALESCE(h.head_id, EXCLUDED.head_id),
        seq = CASE
            WHEN h.claim_id = EXCLUDED.claim_id AND abs(h.claim_seq) = h.seq THEN h.seq
            ELSE EXCLUDED.seq
        END,
        claim_id = EXCLUDED.claim_id,
        claim_seq = CASE
            WHEN h.claim_id = EXCLUDED.claim_id AND abs(h.claim_seq) = h.seq
                THEN h.claim_seq
            ELSE EXCLUDED.claim_seq
        END,
        touched_at = now()
    WHERE h.seq = 0
       OR (h.claim_id = EXCLUDED.claim_id AND abs(h.claim_seq) = h.seq)
    RETURNING 1
),
{_ensure_head("(%(checkpoint_ns)s <> '' OR %(read_id)s::text IS NULL)")},
gate AS (
    SELECT refused,
           NOT refused AND (%(checkpoint_ns)s <> '' OR %(read_id)s::text IS NULL
                            OR EXISTS (SELECT 1 FROM claimed)
                            OR EXISTS (SELECT 1 FROM created)) AS go
    FROM refused
),
written AS (
    INSERT INTO checkpoint_writes
        (thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, idx, channel, type,
         blob)
    SELECT %(thread_id)s, %(checkpoint_ns)s, %(checkpoint_id)s, %(task_id)s, %(task_path)s,
           w.idx, w.channel, w.type, w.blob
    FROM unnest(%(idx)s::int[], %(channels)s::text[], %(types)s::text[],
                %(blobs)b::bytea[]) AS w(idx, channel, type, blob)
    WHERE (SELECT go FROM gate)
    ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
    {on_conflict}
)
SELECT CASE WHEN refused THEN 'patching_off' WHEN NOT go THEN 'fenced' END AS refusal
FROM gate
"""  # noqa: S608 -- interpolates only this module's fixed fragments


# Upstream overwrites only when every write is a special channel (langgraph-checkpoint-postgres
# 3.2.0, langgraph/checkpoint/postgres/aio.py:328-332).
UPSERT_WRITES_SQL: LiteralString = _put_writes_sql(
    "DO UPDATE SET channel = EXCLUDED.channel, type = EXCLUDED.type, blob = EXCLUDED.blob"
)
INSERT_WRITES_SQL: LiteralString = _put_writes_sql("DO NOTHING")

# The order every checkpoint read returns: newest checkpoint first. Thread and namespace
# break ties, so the order is total and `AFTER` can continue from any row.
ORDER: LiteralString = "checkpoint_id DESC, thread_id DESC, checkpoint_ns DESC"


def select_sql(where: LiteralString) -> LiteralString:
    """One page of checkpoints with their writes, and each distinct stored value once.

    The page is the first ``%(limit)s`` checkpoints that meet ``where`` (a fixed predicate
    on ``checkpoints``), in ``ORDER``. The result has two kinds of row:

    - a checkpoint row: ``n`` (its place in the page) and the checkpoint's columns set;
    - a stored-value row: ``n`` NULL and ``channel``/``version``/``type``/``blob`` set.

    One statement, so the values come from the same snapshot as the checkpoints that name
    them.
    """
    return _read_sql(_page_sql(where, "%(limit)s"))


def _page_sql(where: LiteralString, limit: LiteralString) -> LiteralString:
    return f"""
    SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint,
           metadata
    FROM checkpoints
    WHERE {where}
    ORDER BY {ORDER}
    LIMIT {limit}"""  # noqa: S608 -- interpolates this module's ORDER and callers' fixed predicates


def _with_bases(*, skip: bool) -> LiteralString:
    """The CTEs ``vals`` and ``wanted``: every value a ``keys`` CTE names, which the caller
    defines first with ``thread_id``, ``checkpoint_ns``, ``channel`` and ``version``, plus
    each patch's base; a base is a full copy, so one step finds them all. ``skip`` is
    `_read_sql`'s, and adds the ``is_base_only`` column it needs.
    """
    # With one checkpoint each channel is in `vals` once, so a patch's base is never also
    # a named value of that channel: UNION ALL loses nothing and keeps the flag exact.
    union: LiteralString = "UNION ALL" if skip else "UNION"
    named: LiteralString = ", FALSE AS is_base_only" if skip else ""
    base_only: LiteralString = ", TRUE AS is_base_only" if skip else ""
    return f"""-- each named value with its base's version when it is a patch (NULL for a full copy).
-- LIMIT 1 for the reason the blobs lateral below gives.
vals AS MATERIALIZED (
    SELECT k.thread_id, k.checkpoint_ns, k.channel, k.version, s.base_version
    FROM keys k
    LEFT JOIN LATERAL (
        SELECT base_version FROM opc_blob_patch
        WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
          AND channel = k.channel AND version = k.version
        LIMIT 1
    ) s ON TRUE
),
-- every value to fetch: the named values and their bases, each once. A base is a full
-- copy, so it names no base of its own: one step finds them all.
wanted AS (
    SELECT thread_id, checkpoint_ns, channel, version, base_version{named} FROM vals
    {union}
    SELECT thread_id, checkpoint_ns, channel, base_version, NULL{base_only} FROM vals
    WHERE base_version IS NOT NULL
)"""  # noqa: S608 -- interpolates only this function's fixed fragments


def _read_sql(page: LiteralString, *, skip: bool = False) -> LiteralString:
    """The statement `select_sql` describes, over the checkpoint rows ``page`` selects.

    ``page`` is a SELECT that returns ``thread_id``, ``checkpoint_ns``, ``checkpoint_id``,
    ``parent_checkpoint_id``, ``checkpoint`` and ``metadata``. Besides those columns, each
    checkpoint row carries its head generation, its channel versions, its pending writes
    and (before format v4) its pending sends. Text goes into the writes' ``bytea`` arrays
    through ``convert_to``: a ``::bytea`` cast would read backslashes in it as escapes.

    ``skip`` is for a ``page`` of one checkpoint: a base fetched only as a patch's base
    comes back with a NULL ``blob`` when ``%(skip_channels)s``/``%(skip_versions)s`` name
    it (the caller holds it in ``BaseCache``), which saves detoasting and sending it while
    still checking that the row exists and reading its type.
    """
    skip_cte: LiteralString = (
        """,
skip AS MATERIALIZED (
    SELECT * FROM unnest(%(skip_channels)s::text[], %(skip_versions)s::text[])
        AS s(channel, version)
)"""
        if skip
        else ""
    )
    blob: LiteralString = (
        """CASE WHEN k.is_base_only AND EXISTS (
        SELECT 1 FROM skip s WHERE s.channel = k.channel AND s.version = k.version
    ) THEN NULL::bytea ELSE bl.blob END"""
        if skip
        else "bl.blob"
    )
    return f"""
WITH page AS MATERIALIZED ({page}
),
keys AS (
    SELECT DISTINCT p.thread_id, p.checkpoint_ns, v.key AS channel, v.value AS version
    FROM page p CROSS JOIN LATERAL jsonb_each_text(p.checkpoint -> 'channel_versions') v
),
{_with_bases(skip=skip)}{skip_cte}
-- 1. one row per checkpoint of the page. Numbered here, not in `page`: a window there
-- would run before LIMIT, over every matching row
SELECT row_number() OVER (ORDER BY {ORDER}) AS n,
    p.thread_id, p.checkpoint_ns, p.checkpoint_id, p.parent_checkpoint_id,
    p.checkpoint, p.metadata,
    -- the thread's head generation, for the fence's token; NULL when it has no head row
    (SELECT h.seq FROM opc_thread_head h WHERE h.thread_id = p.thread_id) AS head_seq,
    -- the versions as text the way `keys` matched them: str() of a non-string version
    -- (a float, say) need not equal Postgres's rendering
    (SELECT array_agg(array[v.key, v.value])
     FROM jsonb_each_text(p.checkpoint -> 'channel_versions') v) AS versions,
    -- each writes subquery is in key order, which only the primary key returns presorted:
    -- a key probe even in a plan cached while the tables were tiny and never analysed (#94)
    (SELECT array_agg(array[convert_to(w.task_id, 'UTF8'), convert_to(w.channel, 'UTF8'),
                            convert_to(w.type, 'UTF8'), w.blob,
                            convert_to(w.task_path, 'UTF8'), convert_to(w.idx::text, 'UTF8')])
     FROM (SELECT * FROM checkpoint_writes w
           WHERE w.thread_id = p.thread_id AND w.checkpoint_ns = p.checkpoint_ns
             AND w.checkpoint_id = p.checkpoint_id
           ORDER BY w.task_id, w.idx) w) AS pending_writes,
    -- a checkpoint before format v4 kept its pending sends as its parent's writes
    (SELECT array_agg(array[convert_to(w.type, 'UTF8'), w.blob]
                      ORDER BY w.task_path, w.task_id, w.idx)
     FROM (SELECT * FROM checkpoint_writes w
           WHERE (p.checkpoint ->> 'v')::int < 4
             AND w.thread_id = p.thread_id AND w.checkpoint_ns = p.checkpoint_ns
             AND w.checkpoint_id = p.parent_checkpoint_id AND w.channel = '{TASKS}'
           ORDER BY w.task_id, w.idx) w) AS pending_sends,
    NULL::text AS channel, NULL::text AS version, NULL::text AS type, NULL::bytea AS blob,
    NULL::text AS base_version
FROM page p
UNION ALL
-- 2. one row per wanted value, with n NULL
SELECT NULL, k.thread_id, k.checkpoint_ns, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
    bl.channel, bl.version, bl.type, {blob}, k.base_version
FROM wanted k
-- a primary-key probe per key whatever the estimates: jsonb_each_text is guessed at 100
-- rows a checkpoint, which can otherwise plan a scan of the whole table
CROSS JOIN LATERAL (
    SELECT channel, version, type, blob FROM checkpoint_blobs
    WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel AND version = k.version
    LIMIT 1
) bl
"""  # noqa: S608 -- interpolates upstream's TASKS, this module's ORDER and callers' fixed predicates


def list_keys_sql(where: LiteralString) -> LiteralString:
    """The keys of the first ``%(limit)s`` checkpoints meeting ``where``, in ``ORDER``.

    A listing with no namespace reads these first, then loads them a page at a time with
    ``SELECT_BY_KEYS_SQL``: no index orders checkpoints across namespaces, so a keyset page
    would read every row below its cursor.
    """
    return f"""
SELECT thread_id, checkpoint_ns, checkpoint_id FROM checkpoints
WHERE {where}
ORDER BY {ORDER}
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates this module's ORDER and callers' fixed predicates


# `select_sql`'s statement for the checkpoints keyed by the three arrays. Each key is one
# primary-key probe: without the LIMIT 1 the planner flattens the lateral and may
# hash-join a scan of the table.
SELECT_BY_KEYS_SQL = _read_sql("""
    SELECT c.thread_id, c.checkpoint_ns, c.checkpoint_id, c.parent_checkpoint_id,
           c.checkpoint, c.metadata
    FROM unnest(%(threads)s::text[], %(nss)s::text[], %(ids)s::text[])
         AS k(thread_id, checkpoint_ns, checkpoint_id)
    CROSS JOIN LATERAL (
        SELECT * FROM checkpoints x
        WHERE x.thread_id = k.thread_id AND x.checkpoint_ns = k.checkpoint_ns
          AND x.checkpoint_id = k.checkpoint_id
        LIMIT 1
    ) c""")

_LATEST: LiteralString = (
    "thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s"
)
_BY_ID: LiteralString = _LATEST + " AND checkpoint_id = %(checkpoint_id)s"
# A literal LIMIT 1: a parameter there is guessed at a tenth of the thread, which prices the
# generic plan so far above the custom one that every read is planned again (#88).
GET_LATEST_SQL = _read_sql(_page_sql(_LATEST, "1"))
GET_BY_ID_SQL = select_sql(_BY_ID)
GET_LATEST_SKIP_SQL = _read_sql(_page_sql(_LATEST, "1"), skip=True)
GET_BY_ID_SKIP_SQL = _read_sql(_page_sql(_BY_ID, "%(limit)s"), skip=True)
# The keyset cursor: the rows after (`after_id`, `after_thread`, `after_ns`) in `ORDER`.
# The plain bound lets an index range scan stop at the cursor; the row comparison breaks
# ties between threads and namespaces that share a checkpoint id.
AFTER: LiteralString = (
    "checkpoint_id <= %(after_id)s AND (checkpoint_id, thread_id, checkpoint_ns)"
    + " < (%(after_id)s, %(after_thread)s, %(after_ns)s)"
)
# Two-column keyset cursor matching `opc_checkpoints_root_latest (checkpoint_id DESC,
# thread_id DESC) WHERE checkpoint_ns = ''` so Postgres pushes the comparison directly
# into the index condition.
LIST_THREADS_AFTER: LiteralString = (
    "(checkpoint_id, thread_id) < (%(after_id)s, %(after_thread)s)"
)


def list_threads_sql(where: LiteralString) -> LiteralString:
    """One page of thread listing: each thread's latest root checkpoint, newest first.

    A thread is listed only if that latest checkpoint's row also meets ``where``. The
    statement walks root checkpoints newest first (``opc_checkpoints_root_latest`` serves
    the order and stops the scan at the cursor). It keeps a checkpoint only if no newer
    root checkpoint of its thread exists, which costs one primary-key probe. It reads
    metadata only, no value.

    That check is a lateral with OFFSET 0, so the planner cannot turn it into a join. On a
    table without statistics it expects a few dozen root checkpoints, and compared every one
    with every other. OFFSET 0 inside a plain NOT EXISTS stops that too, but halves the
    expected rows, and more pages then read and sort every root checkpoint.
    """
    return f"""
SELECT c.thread_id, c.checkpoint_id, c.metadata, c.checkpoint ->> 'ts' AS created_at
FROM checkpoints c
CROSS JOIN LATERAL (
    SELECT WHERE NOT EXISTS (SELECT 1 FROM checkpoints n
                             WHERE n.thread_id = c.thread_id AND n.checkpoint_ns = ''
                               AND n.checkpoint_id > c.checkpoint_id)
    OFFSET 0
) newest
WHERE c.checkpoint_ns = '' AND {where}
ORDER BY c.checkpoint_id DESC, c.thread_id DESC
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only fixed predicates


def walk_sql(
    anchor: LiteralString,
    *,
    count_scope: LiteralString = "",
    stop: LiteralString = "",
) -> LiteralString:
    """The ``walk`` CTE: from each ``anchor`` row up its real parent chain, until every
    channel it looks for is seeded. One primary-key probe per hop.

    ``anchor`` yields one row per starting checkpoint of ``%(thread_id)s``, with the
    ``walk`` columns: ``checkpoint_ns``; ``depth`` 0; ``checkpoint_id``;
    ``parent_checkpoint_id``; ``active`` ``'{}'``; ``remaining``, the channels to look
    for; and ``target``, the start's ``checkpoint_id``.

    Each hop to a parent carries two channel lists:

    - ``remaining``: the channels still with no seed, after this checkpoint;
    - ``active``: the channels whose writes at this checkpoint count, which is the child's
      ``remaining``. The start's is empty, so its own writes do not count.

    A channel is seeded at the first ancestor holding a value for it (the start itself is
    never checked), by upstream 3.2.0's rule
    (``langgraph/checkpoint/postgres/base.py:616-678``): a stored value that is not
    ``empty``, else a non-null value inline in the checkpoint.

    The walk stops when every channel is seeded, the chain ends, or the next ancestor is
    newer than the start (upstream pages downwards from the target and never reaches it).
    A chain that loops back (only reused checkpoint ids make one; upstream's walk never
    returns there) ends at a depth of 256 or the thread's checkpoint count, whichever is
    larger: the count is only taken once a walk passes 256 hops, so a normal walk never
    scans the thread's checkpoints. A chain that does not loop visits each checkpoint at
    most once, so it never passes the count. From its
    first repeated checkpoint, a looping walk's rows only repeat earlier ones, so a reader
    keeps each checkpoint's first row.

    Delta history (`delta_history_sql`) reads the walk; lifecycle (``RETAIN_CHAINS_SQL``)
    keeps every checkpoint it visits, and adds ``stop``, a further condition on the row
    ``w`` a hop starts from.
    """
    # True when checkpoint `c` holds a value for channel `ch`: the seed rule above. OFFSET 0
    # keeps it a key probe per hop: without it the planner may hash the thread's every blob
    # at each hop (LIMIT 1 does not stop that: EXISTS drops it).
    seeded: LiteralString = """(
        EXISTS (SELECT 1 FROM checkpoint_blobs b
                WHERE b.thread_id = %(thread_id)s AND b.checkpoint_ns = c.checkpoint_ns
                  AND b.channel = ch AND b.type <> 'empty'
                  AND b.version = c.checkpoint -> 'channel_versions' ->> ch
                OFFSET 0)
        OR coalesce(c.checkpoint -> 'channel_values' -> ch, 'null') <> 'null')"""
    return f"""
WITH RECURSIVE walk(checkpoint_ns, depth, checkpoint_id, parent_checkpoint_id, active,
                    remaining, target) AS (
    {anchor}
  UNION ALL
    SELECT w.checkpoint_ns, w.depth + 1, c.checkpoint_id, c.parent_checkpoint_id,
           w.remaining, ARRAY(SELECT ch FROM unnest(w.remaining) ch WHERE NOT {seeded}),
           w.target
    FROM walk w
    -- a primary-key probe per hop: a generic plan that guesses a thread at a few rows
    -- otherwise materializes the whole thread once and join-filters it at every hop
    CROSS JOIN LATERAL (
        SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint
        FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = w.checkpoint_ns
          AND checkpoint_id = w.parent_checkpoint_id
          -- upstream's walk pages downwards from the target, so it never reaches a newer
          -- ancestor (an overwritten checkpoint can name one as its parent)
          AND checkpoint_id <= w.target
        LIMIT 1
    ) c
    WHERE cardinality(w.remaining) > 0
      -- ends a looping chain without scanning the thread's checkpoints on normal walks
      -- (default DeltaChannel snapshot frequency is 100); uncorrelated, so evaluated at
      -- most once per statement when depth reaches 256. Not CYCLE: its path array grows
      -- every hop, which made a long walk several times slower.
      AND (
          w.depth < 256
          OR w.depth < (
              SELECT count(*) FROM checkpoints
              WHERE thread_id = %(thread_id)s{count_scope}
          )
      ){stop}
)
"""  # noqa: S608 -- interpolates only this module's fixed fragments


def delta_history_sql(target: LiteralString) -> LiteralString:
    """The target checkpoint's DeltaChannel history, read along `walk_sql`'s walk.

    ``target`` is a fixed SQL tail added to the WHERE that picks the one start checkpoint
    of ``%(thread_id)s`` and ``%(checkpoint_ns)s``: by id, or the newest. The walk looks
    for ``%(channels)s``. Each result row is one of two kinds:

    - ``w``: one pending write, at hop ``depth``, to a channel that no checkpoint nearer
      the start seeds;
    - ``s``: a channel's seed, at the hop that seeds it: the stored value (with its base,
      when it is a patch) or, when it has no stored value, the inline value.
    """
    anchor: LiteralString = f"""
    SELECT %(checkpoint_ns)s::text, 0, t.checkpoint_id, t.parent_checkpoint_id,
           '{{}}'::text[], %(channels)s::text[], t.checkpoint_id
    FROM (
        SELECT checkpoint_id, parent_checkpoint_id FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s{target}
    ) t"""  # noqa: S608 -- interpolates only a fixed predicate
    return (
        walk_sql(anchor, count_scope=" AND checkpoint_ns = %(checkpoint_ns)s")  # noqa: S608 -- this module's fixed fragments
        + """, hop AS (  -- each checkpoint's first row: a looping walk repeats earlier ones
    SELECT * FROM (
        SELECT w.*, row_number() OVER (PARTITION BY w.checkpoint_id ORDER BY w.depth) AS visit
        FROM walk w
    ) v
    WHERE visit = 1
)
-- every lookup below is a correlated probe that cannot be flattened into a join (LIMIT,
-- or OFFSET 0 where several rows match), so it stays an index lookup per hop whatever
-- the planner estimates for `walk`
SELECT 'w' AS kind, w.depth, cw.channel, cw.type, cw.blob, cw.task_id, cw.task_path,
       cw.idx, NULL::jsonb AS inline, NULL::text AS version, NULL::text AS base_version,
       NULL::text AS base_type, NULL::bytea AS base_blob
FROM hop w
CROSS JOIN LATERAL (
    SELECT channel, type, blob, task_id, task_path, idx FROM checkpoint_writes
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND checkpoint_id = w.checkpoint_id AND channel = ANY (w.active)
    OFFSET 0
) cw
UNION ALL
SELECT 's', w.depth, s.ch, bl.type, bl.blob, NULL, NULL, NULL,
       c.checkpoint -> 'channel_values' -> s.ch, bl.version, bl.base_version,
       base.type, base.blob
FROM hop w
CROSS JOIN LATERAL (
    SELECT ch FROM unnest(w.active) AS ch WHERE ch <> ALL (w.remaining)
) s
CROSS JOIN LATERAL (
    SELECT checkpoint FROM checkpoints
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND checkpoint_id = w.checkpoint_id
    LIMIT 1
) c
LEFT JOIN LATERAL (
    SELECT b.version, b.type, b.blob, p.base_version FROM checkpoint_blobs b
    LEFT JOIN opc_blob_patch p
      ON p.thread_id = b.thread_id AND p.checkpoint_ns = b.checkpoint_ns
     AND p.channel = b.channel AND p.version = b.version
    WHERE b.thread_id = %(thread_id)s AND b.checkpoint_ns = %(checkpoint_ns)s
      AND b.channel = s.ch AND b.type <> 'empty'
      AND b.version = c.checkpoint -> 'channel_versions' ->> s.ch
    LIMIT 1
) bl ON TRUE
LEFT JOIN LATERAL (  -- a patched seed's base
    SELECT type, blob FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND channel = s.ch AND version = bl.base_version
    LIMIT 1
) base ON TRUE
WHERE cardinality(w.active) > cardinality(w.remaining)  -- only hops that seed something
  -- upstream's walk stops at an inline value with no version but returns no seed
  -- (base.py:671, 756); unreachable from a graph, which versions every value it keeps
  AND c.checkpoint -> 'channel_versions' ->> s.ch IS NOT NULL
"""
    )


DELTA_HISTORY_BY_ID_SQL = delta_history_sql(" AND checkpoint_id = %(checkpoint_id)s")
DELTA_HISTORY_LATEST_SQL = delta_history_sql(" ORDER BY checkpoint_id DESC LIMIT 1")


# ── delete_thread, prune "delete" ───────────────────────────────────────────────────────
# One READ COMMITTED transaction: lock the threads' head rows, then delete.

# Waits out every writer holding a head row (a put's head move, a write's FOR KEY SHARE),
# taking the rows in one order so two deletes never deadlock.
DELETE_LOCK_SQL: LiteralString = """
SELECT 1 FROM opc_thread_head WHERE thread_id = ANY (%(thread_ids)s)
ORDER BY thread_id FOR UPDATE
"""

# One statement, so a thread is never left half-deleted. Its snapshot, taken after the
# lock, holds what those writers committed; a statement that waited on them itself would
# miss their rows and leave them with no head row, where no sweep finds them. A writer
# arriving later finds the row gone: a fenced put is refused, and a write or a tokenless
# put creates a new row, which expires. The head row goes too, so a run still holding a
# token is refused at its next put.
DELETE_THREADS_SQL: LiteralString = """
WITH c AS (DELETE FROM checkpoints WHERE thread_id = ANY (%(thread_ids)s)),
     b AS (DELETE FROM checkpoint_blobs WHERE thread_id = ANY (%(thread_ids)s)),
     h AS (DELETE FROM opc_thread_head WHERE thread_id = ANY (%(thread_ids)s)),
     entries AS (DELETE FROM opc_transcript_entry WHERE thread_id = ANY (%(thread_ids)s)),
     refs AS (DELETE FROM opc_transcript_ref WHERE thread_id = ANY (%(thread_ids)s)),
     transcripts AS (DELETE FROM opc_transcript WHERE thread_id = ANY (%(thread_ids)s))
DELETE FROM checkpoint_writes WHERE thread_id = ANY (%(thread_ids)s)
"""

# ── asweep_expired ──────────────────────────────────────────────────────────────────────
# One READ COMMITTED transaction per thread: lock its head row, then decide and delete.


def one_more(max_threads: int) -> int:
    """The LIMIT that also tells whether more than ``max_threads`` wait, within a bigint."""
    return min(max_threads, 2**63 - 2) + 1


# The time elapsed is compared, as `now() - idle_for` counts a day as a calendar day of the
# session's time zone, which has 23 or 25 hours when its clocks change. A thread pinned by
# hand at `infinity` is never idle; without the nullif, Postgres 16 cannot subtract it.
# `left_alone`: threads an earlier pass of the same run could not delete, so none is tried
# twice. Empty from `asweep_expired`.
_IDLE_THREADS: LiteralString = """SELECT thread_id, seq, head_id, touched_at FROM opc_thread_head
    WHERE now() - nullif(touched_at, 'infinity') > %(idle_for)s
      AND thread_id <> ALL (%(left_alone)s::text[])
    ORDER BY touched_at"""


def _sweep_candidates_sql(idle: LiteralString) -> LiteralString:
    """The threads no root put or fenced root write of ours touched for `idle_for`, oldest
    first, one more than a pass takes so the caller learns whether more are waiting.

    `has_newer_root` is computed only when `%(dry_run)s` is true (CASE guarantees
    short-circuiting so real sweeps pay no extra `checkpoints` probes and still decide in
    `SWEEP_DELETE_SQL`'s post-lock snapshot), and outside the LIMIT so dry runs probe once
    per candidate, not once per idle thread.
    """
    return f"""
SELECT h.thread_id, h.seq, h.touched_at,
       CASE WHEN %(dry_run)s THEN EXISTS (
           SELECT 1 FROM checkpoints k
           WHERE k.thread_id = h.thread_id AND k.checkpoint_ns = ''
             AND k.checkpoint_id > coalesce(h.head_id, '')
       ) ELSE FALSE END AS has_newer_root
FROM (
    {idle}
    LIMIT %(limit)s
) h
ORDER BY h.touched_at
"""  # noqa: S608 -- interpolates only the fixed selects here


SWEEP_CANDIDATES_SQL = _sweep_candidates_sql(_IDLE_THREADS)

# Only threads whose latest root checkpoint's metadata contains the filter, as thread
# listing matches it. Matched outside the sorted select, so the primary-key probes stop once
# the call has its threads. The lock need not match again: it skips a thread any put of
# ours wrote since, and the delete skips one upstream wrote. If adelete_for_runs meanwhile
# deletes the checkpoint that matched, the thread goes as if swept just before that call.
SWEEP_CANDIDATES_MATCHING_SQL = _sweep_candidates_sql(f"""SELECT i.* FROM (
    {_IDLE_THREADS}) i
    WHERE (SELECT k.metadata FROM checkpoints k
           WHERE k.thread_id = i.thread_id AND k.checkpoint_ns = ''
           ORDER BY k.checkpoint_id DESC LIMIT 1) @> %(filter)s
    ORDER BY i.touched_at""")  # noqa: S608 -- interpolates only the fixed select above

# One candidate's head row, locked only if unlocked (a put holding it is skipped, not
# waited for), still at the generation and the touch time the candidate query saw, and
# still idle. The generation alone is not enough: writes give a thread with no head row
# generation 0, as the backfill gave every adopted thread, so a thread deleted and
# re-created by writes can come back at the candidate's generation. Its new row's touch
# time is never the old one's. Returns a row if it locked one. Every writer of ours
# needs this row (a put's head move, a write's or subgraph put's FOR KEY SHARE), so none
# commits until the transaction ends.
SWEEP_LOCK_SQL: LiteralString = """
SELECT 1 FROM opc_thread_head
WHERE thread_id = %(thread_id)s AND seq = %(seq)s AND touched_at = %(touched_at)s
  AND now() - touched_at > %(idle_for)s
FOR UPDATE SKIP LOCKED
"""

# The locked candidate, deleted whole unless a root checkpoint newer than its head
# exists. Its snapshot, taken after the lock, holds every write of ours that committed
# before it: one that committed after the lock statement's snapshot left no lock to skip
# and no row version to re-check, and a delete in that snapshot would miss its rows and
# leave them with no head row, where no sweep finds them. A newer root checkpoint is
# upstream's (its delete_thread leaves our row; it re-created the thread, or wrote it
# during a rolling deploy) or a put of ours that moved the head back (tokenless puts
# committing out of id order, a run on a lagging clock). Patch side rows cascade.
# Returns whether it was deleted.
SWEEP_DELETE_SQL: LiteralString = """
WITH candidate AS (
    SELECT h.thread_id,
           (SELECT max(k.checkpoint_id) FROM checkpoints k
            WHERE k.thread_id = h.thread_id AND k.checkpoint_ns = ''
              AND k.checkpoint_id > coalesce(h.head_id, '')) AS newer_root
    FROM opc_thread_head h
    WHERE h.thread_id = %(thread_id)s
),
-- a newer root checkpoint is activity: refresh the clock, or the thread is picked first
-- on every pass and enough of them starve the other candidates; and move the head to it,
-- or every later pass finds it again and the thread never expires. The generation stays,
-- so a token read before still matches.
refreshed AS (
    UPDATE opc_thread_head h
    SET touched_at = now(), head_id = c.newer_root, claim_id = NULL, claim_seq = NULL
    FROM candidate c WHERE h.thread_id = c.thread_id AND c.newer_root IS NOT NULL
),
gone AS (
    DELETE FROM opc_thread_head h USING candidate c
    WHERE h.thread_id = c.thread_id AND c.newer_root IS NULL
    RETURNING h.thread_id
),
del_checkpoints AS (
    DELETE FROM checkpoints WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_blobs AS (
    DELETE FROM checkpoint_blobs WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_writes AS (
    DELETE FROM checkpoint_writes WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_entries AS (
    DELETE FROM opc_transcript_entry WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_refs AS (
    DELETE FROM opc_transcript_ref WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_transcripts AS (
    DELETE FROM opc_transcript WHERE thread_id IN (SELECT thread_id FROM gone)
)
SELECT EXISTS (SELECT 1 FROM gone) AS swept
"""

# ── prune, thinning, delete_for_runs (aio.py `_retain`) ─────────────────────────────────
# Each runs per thread in one REPEATABLE READ transaction, so every statement reads the
# same snapshot: what a run saves meanwhile is neither seen nor deleted. Lifecycle never
# rewrites a stored value; it keeps every row a kept checkpoint reads.

SNAPSHOT_SQL: LiteralString = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"

# delete_for_runs: the threads holding a checkpoint of any of the runs. No index serves it,
# so it reads every checkpoint: an index on the run id slowed `put` on a DeltaChannel graph
# and delete_for_runs is rare, so it was not added (ADR-0016).
RUN_THREADS_SQL: LiteralString = """
SELECT DISTINCT thread_id FROM checkpoints WHERE metadata ->> 'run_id' = ANY (%(run_ids)s)
"""

# Every checkpoint of a thread, newest first per namespace, with what a retention policy
# and upstream's rules need: its run, the root checkpoint a subgraph call started from,
# and, before format v4, the parent holding its pending sends (as upstream's prune reads
# it, `langgraph/checkpoint/postgres/base.py:210-235`).
RETAIN_CHECKPOINTS_SQL: LiteralString = f"""
SELECT c.checkpoint_ns, c.checkpoint_id, c.metadata ->> 'run_id' AS run_id,
       c.metadata -> 'parents' ->> '' AS root,
       jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object' AS has_delta,
       CASE WHEN (c.checkpoint ->> 'v')::int < 4 AND EXISTS (
           SELECT 1 FROM checkpoint_writes w
           WHERE w.thread_id = c.thread_id AND w.checkpoint_ns = c.checkpoint_ns
             AND w.checkpoint_id = c.parent_checkpoint_id AND w.channel = '{TASKS}'
       ) THEN c.parent_checkpoint_id END AS sends_parent
FROM checkpoints c
WHERE c.thread_id = %(thread_id)s
ORDER BY c.checkpoint_ns, c.checkpoint_id DESC
"""  # noqa: S608 -- interpolates only upstream's constant channel name

# The ancestors each kept checkpoint's DeltaChannel history walks through, by the walk
# delta history itself runs. Only for the channels LangGraph replays there: the ones its
# metadata counts updates for since their last snapshot (a snapshotted channel drops out of
# the counters, pregel/_loop.py). Walking every versioned channel would follow `__start__`
# and `branch:to:*`, which are never seeded, to the root.
# None when the counters are not an object, whose keys jsonb_object_keys refuses to list.
_RETAIN_CHANNELS: LiteralString = """ARRAY(
               SELECT ch
               FROM jsonb_object_keys(
                   CASE WHEN jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'
                        THEN c.metadata -> 'counters_since_delta_snapshot' END) ch
               WHERE c.checkpoint -> 'channel_versions' ? ch)"""
_RETAIN_ANCHOR: LiteralString = f"""
    SELECT c.checkpoint_ns, 0, c.checkpoint_id, c.parent_checkpoint_id, '{{}}'::text[],
           {_RETAIN_CHANNELS},
           c.checkpoint_id
    FROM unnest(%(kept_ns)s::text[], %(kept_ids)s::text[]) AS k(checkpoint_ns, checkpoint_id)
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = k.checkpoint_ns
     AND c.checkpoint_id = k.checkpoint_id
    WHERE jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'"""  # noqa: S608 -- this module's fixed fragments

# Kept checkpoints share history, so a walk ends at another one that looks for every
# channel it still needs: that one's walk covers the rest. Not in a namespace where some
# parent is not older than its child: the older walk stops at an ancestor newer than its
# start, so it can fall short of the newer one's. The kept keys are one jsonb object and
# those namespaces one array, each built once; a hashed subquery would be scanned at every
# hop when it outgrew work_mem.
_RETAIN_MERGE: LiteralString = f"""
      AND NOT (
          w.depth > 0
          AND (SELECT jsonb_object_agg(jsonb_build_array(ns, id)::text, true)
               FROM unnest(%(kept_ns)s::text[], %(kept_ids)s::text[]) AS k(ns, id))
              ? jsonb_build_array(w.checkpoint_ns, w.checkpoint_id)::text
          AND w.checkpoint_ns <> ALL (ARRAY(
              SELECT DISTINCT checkpoint_ns FROM checkpoints
              WHERE thread_id = %(thread_id)s AND parent_checkpoint_id >= checkpoint_id))
          AND EXISTS (
              SELECT 1 FROM checkpoints c
              WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = w.checkpoint_ns
                AND c.checkpoint_id = w.checkpoint_id
                AND w.remaining <@ {_RETAIN_CHANNELS}
              OFFSET 0)
      )"""  # noqa: S608 -- this module's fixed fragments
RETAIN_CHAINS_SQL = (
    walk_sql(_RETAIN_ANCHOR, stop=_RETAIN_MERGE)  # noqa: S608 -- this module's fixed fragments
    + "SELECT DISTINCT checkpoint_ns, checkpoint_id FROM walk"
)

# Everything of a thread but the kept checkpoints and the rows they read: their writes,
# every stored value they name and each named patch's base (a base is always a full copy,
# never a patch (`_patch.encode`), so one step closes the set), and likewise the values of
# each namespace's newest checkpoint even when it goes. A kept checkpoint whose parent goes
# loses its parent, as in upstream's prune; a dropped subgraph call's namespace loses its
# writes too, as upstream's does. Returns the checkpoints deleted.
RETAIN_DELETE_SQL: LiteralString = """
WITH RECURSIVE kept AS MATERIALIZED (
    SELECT * FROM unnest(%(kept_ns)s::text[], %(kept_ids)s::text[])
        AS k(checkpoint_ns, checkpoint_id)
),
gone AS (
    DELETE FROM checkpoints c
    WHERE c.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM kept k WHERE k.checkpoint_ns = c.checkpoint_ns
                                             AND k.checkpoint_id = c.checkpoint_id)
    RETURNING c.checkpoint_ns, c.checkpoint_id
),
writes AS (
    DELETE FROM checkpoint_writes w
    WHERE w.thread_id = %(thread_id)s
      AND (w.checkpoint_ns = ANY (%(calls)s::text[])
           OR EXISTS (SELECT 1 FROM gone g WHERE g.checkpoint_ns = w.checkpoint_ns
                                             AND g.checkpoint_id = w.checkpoint_id))
),
severed AS (
    UPDATE checkpoints c SET parent_checkpoint_id = NULL
    FROM kept k
    WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = k.checkpoint_ns
      AND c.checkpoint_id = k.checkpoint_id AND c.parent_checkpoint_id IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM kept p WHERE p.checkpoint_ns = c.checkpoint_ns
                                             AND p.checkpoint_id = c.parent_checkpoint_id)
),
named AS (
    SELECT DISTINCT c.checkpoint_ns, v.key AS channel, v.value AS version
    FROM (
        SELECT checkpoint_ns, checkpoint_id FROM kept
        UNION
        -- each namespace's newest checkpoint, even a deleted one: a run going on from it
        -- after this snapshot names its unchanged channels' values without writing them
        (SELECT DISTINCT ON (checkpoint_ns) checkpoint_ns, checkpoint_id FROM checkpoints
         WHERE thread_id = %(thread_id)s AND checkpoint_ns <> ALL (%(calls)s::text[])
         ORDER BY checkpoint_ns, checkpoint_id DESC)
    ) k
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = k.checkpoint_ns
     AND c.checkpoint_id = k.checkpoint_id
    CROSS JOIN LATERAL jsonb_each_text(c.checkpoint -> 'channel_versions') v
),
needed AS (
    SELECT checkpoint_ns, channel, version FROM named
    UNION
    SELECT p.checkpoint_ns, p.channel, p.base_version FROM named n
    JOIN opc_blob_patch p
      ON p.thread_id = %(thread_id)s AND p.checkpoint_ns = n.checkpoint_ns
     AND p.channel = n.channel AND p.version = n.version
),
blobs AS (
    DELETE FROM checkpoint_blobs b
    WHERE b.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM needed n
                      WHERE n.checkpoint_ns = b.checkpoint_ns AND n.channel = b.channel
                        AND n.version = b.version)
),
-- Transcripts (ADR-0067): the pointers whose value goes, and then every transcript that no
-- pointer left reads, itself or through a fork. One still read stays whole, entries past its
-- last pointer included: a prune takes no lock that a put appending after them would wait for.
read_transcripts(checkpoint_ns, transcript_id) AS (
    SELECT r.checkpoint_ns, r.transcript_id
    FROM opc_transcript_ref r
    JOIN needed n ON n.checkpoint_ns = r.checkpoint_ns AND n.channel = r.channel
                 AND n.version = r.version
    WHERE r.thread_id = %(thread_id)s
    UNION
    SELECT t.checkpoint_ns, t.parent_transcript_id
    FROM read_transcripts r
    JOIN opc_transcript t
      ON t.thread_id = %(thread_id)s AND t.checkpoint_ns = r.checkpoint_ns
     AND t.transcript_id = r.transcript_id
    WHERE t.parent_transcript_id IS NOT NULL
),
transcript_refs AS (
    DELETE FROM opc_transcript_ref r
    WHERE r.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM needed n
                      WHERE n.checkpoint_ns = r.checkpoint_ns AND n.channel = r.channel
                        AND n.version = r.version)
),
transcript_entries AS (
    DELETE FROM opc_transcript_entry e
    WHERE e.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM read_transcripts r
                      WHERE r.checkpoint_ns = e.checkpoint_ns
                        AND r.transcript_id = e.transcript_id)
),
transcripts AS (
    DELETE FROM opc_transcript t
    WHERE t.thread_id = %(thread_id)s
      AND NOT EXISTS (SELECT 1 FROM read_transcripts r
                      WHERE r.checkpoint_ns = t.checkpoint_ns
                        AND r.transcript_id = t.transcript_id)
)
SELECT count(*) AS deleted FROM gone
"""


# ── rehydrate (rehydrate.py) ────────────────────────────────────────────────────────────


# Patches in key order, with the first 18 bytes (the largest zstd frame header) and the
# stored size of each patch and of its base. A frame's header records its decoded size,
# which rehydrate budgets a batch by. `{after}` is TRUE for the first scan, else
# `REHYDRATE_AFTER`. A rewritten patch loses its side row, so a rerun starts over without
# repeating work.
REHYDRATE_PATCHES_SQL: LiteralString = """
SELECT p.thread_id, p.checkpoint_ns, p.channel, p.version, p.base_version,
       substring(b.blob FROM 1 FOR 18) AS head, octet_length(b.blob) AS stored,
       f.type AS base_type, substring(f.blob FROM 1 FOR 18) AS base_head,
       octet_length(f.blob) AS base_stored
FROM opc_blob_patch p
-- a primary-key probe per patch for it and its base: a generic plan that guesses a thread
-- at a few rows otherwise reads the thread's every stored value for each patch
CROSS JOIN LATERAL (
    SELECT blob FROM checkpoint_blobs
    WHERE thread_id = p.thread_id AND checkpoint_ns = p.checkpoint_ns
      AND channel = p.channel AND version = p.version
    LIMIT 1
) b
CROSS JOIN LATERAL (
    SELECT type, blob FROM checkpoint_blobs
    WHERE thread_id = p.thread_id AND checkpoint_ns = p.checkpoint_ns
      AND channel = p.channel AND version = p.base_version
    LIMIT 1
) f
WHERE {after}
ORDER BY p.thread_id, p.checkpoint_ns, p.channel, p.version
LIMIT %s
"""

# Full copies the saver compressed, in key order, with the patch scan's first columns
# (`base_version` NULL: a full copy has no base).
REHYDRATE_FULL_COPIES_SQL: LiteralString = """
SELECT thread_id, checkpoint_ns, channel, version, NULL AS base_version,
       substring(blob FROM 1 FOR 18) AS head, octet_length(blob) AS stored
FROM checkpoint_blobs p
WHERE {after} AND type LIKE 'opc:zstd:%%'
ORDER BY thread_id, checkpoint_ns, channel, version
LIMIT %s
"""
# Continues a scan of stored values past its last key. Both scans name their table `p`,
# so one predicate serves both.
REHYDRATE_AFTER: LiteralString = (
    "(p.thread_id, p.checkpoint_ns, p.channel, p.version) > (%s, %s, %s, %s)"
)

# The stored values at the keys in the four arrays: a batch's rows and their bases. A key
# deleted since the scan returns no row.
REHYDRATE_FETCH_SQL: LiteralString = """
SELECT b.thread_id, b.checkpoint_ns, b.channel, b.version, b.type, b.blob
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[]) AS k(t, ns, ch, v)
JOIN checkpoint_blobs b
  ON b.thread_id = k.t AND b.checkpoint_ns = k.ns AND b.channel = k.ch AND b.version = k.v
"""

# One batch as one statement: each row only if it still holds what was decoded (a put or a
# delete may have changed it since), and each rewritten patch's side row with it.
REHYDRATE_REWRITE_SQL: LiteralString = """
WITH new AS (
    SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::text[],
                         %s::text[], %b::bytea[])
        AS n(thread_id, checkpoint_ns, channel, version, old_type, type, blob)
),
rewritten AS (
    UPDATE checkpoint_blobs b SET type = n.type, blob = n.blob
    FROM new n
    WHERE b.thread_id = n.thread_id AND b.checkpoint_ns = n.checkpoint_ns
      AND b.channel = n.channel AND b.version = n.version AND b.type = n.old_type
    RETURNING b.thread_id, b.checkpoint_ns, b.channel, b.version
)
DELETE FROM opc_blob_patch p USING rewritten r
WHERE p.thread_id = r.thread_id AND p.checkpoint_ns = r.checkpoint_ns
  AND p.channel = r.channel AND p.version = r.version
"""

# What is still in this saver's format at the end: the patch side rows, and the stored
# values and pending writes whose type is ours (`opc:`). rehydrate fails unless both are 0.
REHYDRATE_LEFT_SQL: LiteralString = """
SELECT (SELECT count(*) FROM opc_blob_patch),
       (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
       + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')
"""

# Pending writes the saver compressed, in key order; the same shape as the stored values'
# scan, with the write's five-column key.
REHYDRATE_WRITES_SQL: LiteralString = """
SELECT thread_id, checkpoint_ns, checkpoint_id, task_id, idx, NULL AS base_version,
       substring(blob FROM 1 FOR 18) AS head, octet_length(blob) AS stored
FROM checkpoint_writes p
WHERE {after} AND type LIKE 'opc:zstd:%%'
ORDER BY thread_id, checkpoint_ns, checkpoint_id, task_id, idx
LIMIT %s
"""
# Continues the scan of pending writes past its last key.
REHYDRATE_WRITES_AFTER: LiteralString = (
    "(p.thread_id, p.checkpoint_ns, p.checkpoint_id, p.task_id, p.idx)"
    " > (%s, %s, %s, %s, %s)"
)

# The pending writes at the keys in the five arrays. A key deleted since the scan returns
# no row.
REHYDRATE_FETCH_WRITES_SQL: LiteralString = """
SELECT w.thread_id, w.checkpoint_ns, w.checkpoint_id, w.task_id, w.idx, w.type, w.blob
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::int[])
    AS k(t, ns, c, task, i)
JOIN checkpoint_writes w
  ON w.thread_id = k.t AND w.checkpoint_ns = k.ns AND w.checkpoint_id = k.c
 AND w.task_id = k.task AND w.idx = k.i
"""

# One batch of writes as one statement, each only if it still holds what was decoded.
REHYDRATE_REWRITE_WRITES_SQL: LiteralString = """
UPDATE checkpoint_writes w SET type = n.type, blob = n.blob
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::int[], %s::text[],
            %s::text[], %b::bytea[])
    AS n(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, old_type, type, blob)
WHERE w.thread_id = n.thread_id AND w.checkpoint_ns = n.checkpoint_ns
  AND w.checkpoint_id = n.checkpoint_id AND w.task_id = n.task_id AND w.idx = n.idx
  AND w.type = n.old_type
"""

# Held while rehydrate looks for a transcript and sets its switch. It waits for every put
# storing one and every copy, delete and prune under way, which hold ROW EXCLUSIVE. A
# transcript put starts by taking that (`_transcripts.py`), so a later one waits here before
# its snapshot, and then sees the switch.
TRANSCRIPTS_LOCK_SQL: LiteralString = "LOCK TABLE opc_transcript IN SHARE MODE"

# rehydrate's switch: from its commit on, every put writes only upstream's rows
PATCHING_OFF_SQL: LiteralString = (
    "INSERT INTO opc_patching_off DEFAULT VALUES ON CONFLICT DO NOTHING"
)

# The virtual id, pid and application name of each of this database's client
# transactions running now, or of those among `older` still running: what rehydrate
# waits out after setting its switch. A role without pg_read_all_stats sees another
# role's backend_type as NULL, but its usesysid, which autovacuum and other unowned
# backends lack.
OLDER_TRANSACTIONS_SQL: LiteralString = """
SELECT l.virtualxid, a.pid, a.application_name FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE l.locktype = 'virtualxid' AND l.pid <> pg_backend_pid()
  AND a.datname = current_database()
  AND (a.backend_type = 'client backend'
       OR (a.backend_type IS NULL AND a.usesysid IS NOT NULL))
  AND (%(older)s::text[] IS NULL OR l.virtualxid = ANY (%(older)s::text[]))
"""

# ── calibrate ───────────────────────────────────────────────────────────────────────────

# Sample up to %(limit)s distinct thread_ids using a backward scan on checkpoints' thread
# index (returns newest threads for UUIDv7/ULID keys and a deterministic sample for UUIDv4,
# without a full-table scan). Callers request max_threads + 1 to detect whether more exist.
CALIBRATE_SAMPLE_THREADS_SQL: LiteralString = """
SELECT DISTINCT thread_id
FROM checkpoints
ORDER BY thread_id DESC
LIMIT %(limit)s
"""

# Fallback thread sample when checkpoints has no rows (e.g. a corpus of orphaned blobs).
CALIBRATE_SAMPLE_BLOB_THREADS_SQL: LiteralString = """
SELECT DISTINCT thread_id
FROM checkpoint_blobs
WHERE type <> 'empty' AND blob IS NOT NULL
ORDER BY thread_id DESC
LIMIT %(limit)s
"""

# Checkpoints of one thread in chronological write order per namespace, with each step's
# channel_versions map so calibration replays channel transitions faithfully.
CALIBRATE_THREAD_CHECKPOINTS_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id,
       checkpoint -> 'channel_versions' AS channel_versions
FROM checkpoints
WHERE thread_id = %(thread_id)s
ORDER BY checkpoint_ns, checkpoint_id ASC
"""

# The blob and pending-write reads leave out every payload after `budget` stored bytes, so
# a batch of rows cannot overshoot the cap; the reader stops there (stored <= decoded).

# Non-empty blobs of one thread on an upstream database (no opc_blob_patch table).
CALIBRATE_THREAD_BLOBS_UPSTREAM_SQL: LiteralString = """
SELECT checkpoint_ns, channel, version, type,
       CASE WHEN sum(octet_length(blob)) OVER (ORDER BY version, checkpoint_ns, channel) - octet_length(blob)
                 < %(budget)s THEN blob END AS blob,
       NULL::text AS base_version
FROM checkpoint_blobs
WHERE thread_id = %(thread_id)s AND type <> 'empty' AND blob IS NOT NULL
ORDER BY version, checkpoint_ns, channel
"""

# Non-empty blobs of one thread on an OPC database, joined with opc_blob_patch so existing
# patches can be decoded back to raw serde bytes before re-simulating thresholds.
CALIBRATE_THREAD_BLOBS_OPC_SQL: LiteralString = """
SELECT b.checkpoint_ns, b.channel, b.version, b.type,
       CASE WHEN sum(octet_length(b.blob)) OVER (ORDER BY b.version, b.checkpoint_ns, b.channel) - octet_length(b.blob)
                 < %(budget)s THEN b.blob END AS blob,
       p.base_version
FROM checkpoint_blobs b
LEFT JOIN opc_blob_patch p
  ON p.thread_id = b.thread_id
 AND p.checkpoint_ns = b.checkpoint_ns
 AND p.channel = b.channel
 AND p.version = b.version
WHERE b.thread_id = %(thread_id)s AND b.type <> 'empty' AND b.blob IS NOT NULL
ORDER BY b.version, b.checkpoint_ns, b.channel
"""

# The (namespace, channel) pairs of one thread that hold a non-empty blob, by key only:
# after a blob cut, they tell a namespace whose blobs all lie past the cut apart from one
# whose channels are all inline.
CALIBRATE_THREAD_BLOB_CHANNELS_SQL: LiteralString = """
SELECT DISTINCT checkpoint_ns, channel
FROM checkpoint_blobs
WHERE thread_id = %(thread_id)s AND type <> 'empty' AND blob IS NOT NULL
"""

# Pending writes of one thread; calibration decodes any opc:zstd:* writes back to raw
# serde bytes before evaluating min_compress_bytes.
CALIBRATE_THREAD_WRITES_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, task_id, idx, channel, type,
       CASE WHEN sum(octet_length(blob)) OVER (ORDER BY checkpoint_id, checkpoint_ns, task_id, idx) - octet_length(blob)
                 < %(budget)s THEN blob END AS blob
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s AND type IS NOT NULL AND blob IS NOT NULL
ORDER BY checkpoint_id, checkpoint_ns, task_id, idx
"""

# ── compact (compact.py) ────────────────────────────────────────────────────────────────

# Whether rehydrate's patching-off switch is set; compact refuses whenever it holds a row.
COMPACT_PATCHING_OFF_SQL: LiteralString = (
    "SELECT EXISTS (SELECT 1 FROM opc_patching_off)"
)

# Candidate threads holding at least one plain, non-internal blob or pending write large
# enough to attempt compression, walked via loose index scans on checkpoint_blobs_pkey and
# checkpoint_writes_pkey and merged inside PostgreSQL so ordering and deduplication follow
# the database's own collation (e.g. en_US.utf8) in one round trip. `{after}` is TRUE on
# the first page, else `COMPACT_CANDIDATE_THREADS_AFTER`.
COMPACT_CANDIDATE_THREADS_SQL: LiteralString = """
WITH RECURSIVE blob_t(thread_id) AS (
    (
        SELECT thread_id
        FROM checkpoint_blobs
        WHERE {after}
          AND type <> 'empty'
          AND type NOT LIKE 'opc:%%'
          AND blob IS NOT NULL
          AND left(channel, 2) <> '__'
          AND octet_length(blob) >= %(min_compress_bytes)s
        ORDER BY thread_id ASC
        LIMIT 1
    )
    UNION ALL
    SELECT n.thread_id
    FROM blob_t
    CROSS JOIN LATERAL (
        SELECT b.thread_id
        FROM checkpoint_blobs b
        WHERE b.thread_id > blob_t.thread_id
          AND b.type <> 'empty'
          AND b.type NOT LIKE 'opc:%%'
          AND b.blob IS NOT NULL
          AND left(b.channel, 2) <> '__'
          AND octet_length(b.blob) >= %(min_compress_bytes)s
        ORDER BY b.thread_id ASC
        LIMIT 1
    ) n
),
write_t(thread_id) AS (
    (
        SELECT thread_id
        FROM checkpoint_writes
        WHERE {after}
          AND type IS NOT NULL
          AND type NOT LIKE 'opc:%%'
          AND blob IS NOT NULL
          AND left(channel, 2) <> '__'
          AND octet_length(blob) >= %(min_compress_bytes)s
        ORDER BY thread_id ASC
        LIMIT 1
    )
    UNION ALL
    SELECT n.thread_id
    FROM write_t
    CROSS JOIN LATERAL (
        SELECT w.thread_id
        FROM checkpoint_writes w
        WHERE w.thread_id > write_t.thread_id
          AND w.type IS NOT NULL
          AND w.type NOT LIKE 'opc:%%'
          AND w.blob IS NOT NULL
          AND left(w.channel, 2) <> '__'
          AND octet_length(w.blob) >= %(min_compress_bytes)s
        ORDER BY w.thread_id ASC
        LIMIT 1
    ) n
)
SELECT thread_id
FROM (
    (SELECT thread_id FROM blob_t LIMIT %(limit)s)
    UNION
    (SELECT thread_id FROM write_t LIMIT %(limit)s)
) t
ORDER BY thread_id ASC
LIMIT %(limit)s
"""
COMPACT_CANDIDATE_THREADS_AFTER: LiteralString = "thread_id > %(after_thread)s"

# Lock an existing thread head row without waiting so busy threads are skipped cleanly.
# Compaction only takes the lock: it never changes seq or the claim, so a running saver's
# fence and claims are undisturbed.
COMPACT_LOCK_HEAD_SQL: LiteralString = """
SELECT 1
FROM opc_thread_head
WHERE thread_id = %(thread_id)s
FOR UPDATE SKIP LOCKED
"""

# Distinguish a locked head row from an upstream-only thread that has no head row yet.
COMPACT_HEAD_EXISTS_SQL: LiteralString = (
    "SELECT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s)"
)

# Seed a head row for an upstream-only thread created after setup() (matching migration 6
# and ADR-0020: head_id = max root checkpoint_id, seq = 0), only if the thread still has
# blob or write rows. RETURNING 1 indicates this transaction inserted and owns the row lock.
COMPACT_SEED_HEAD_SQL: LiteralString = """
INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT %(thread_id)s,
       (SELECT max(c.checkpoint_id) FROM checkpoints c
        WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = ''),
       0
WHERE EXISTS (SELECT 1 FROM checkpoint_blobs WHERE thread_id = %(thread_id)s)
   OR EXISTS (SELECT 1 FROM checkpoint_writes WHERE thread_id = %(thread_id)s)
ON CONFLICT (thread_id) DO NOTHING
RETURNING 1
"""

# Scan plain, non-internal blob metadata for one thread in primary-key order without
# transferring payload bytes.
COMPACT_SCAN_BLOBS_SQL: LiteralString = """
SELECT checkpoint_ns, channel, version, octet_length(blob) AS stored_len
FROM checkpoint_blobs
WHERE thread_id = %(thread_id)s
  AND type <> 'empty'
  AND type NOT LIKE 'opc:%%'
  AND blob IS NOT NULL
  AND left(channel, 2) <> '__'
  AND {after}
ORDER BY checkpoint_ns, channel, version ASC
LIMIT %(limit)s
"""
COMPACT_BLOBS_AFTER: LiteralString = (
    "(checkpoint_ns, channel, version)"
    + " > (%(after_checkpoint_ns)s, %(after_channel)s, %(after_version)s)"
)

# Fetch one bounded batch of blob rows by primary-key probe (LIMIT 1 prevents flattening
# into a table scan when planner statistics are missing).
COMPACT_FETCH_BLOBS_SQL: LiteralString = """
SELECT b.checkpoint_ns, b.channel, b.version, b.type, b.blob
FROM unnest(%(checkpoint_ns)s::text[], %(channel)s::text[], %(version)s::text[])
    AS k(checkpoint_ns, channel, version)
CROSS JOIN LATERAL (
    SELECT checkpoint_ns, channel, version, type, blob
    FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s
      AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel
      AND version = k.version
    LIMIT 1
) b
"""

# Atomically rewrite one batch of plain blobs as compressed full copies, refusing if
# opc_patching_off is set. A row whose type changed since it was read is left alone.
COMPACT_UPDATE_BLOBS_SQL: LiteralString = """
WITH refused AS (
    SELECT EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
updates AS (
    SELECT * FROM unnest(
        %(checkpoint_ns)s::text[], %(channel)s::text[], %(version)s::text[],
        %(old_types)s::text[], %(new_types)s::text[], %(new_blobs)b::bytea[],
        %(old_lens)s::bigint[]
    ) AS u(checkpoint_ns, channel, version, old_type, new_type, new_blob, old_len)
),
updated AS (
    UPDATE checkpoint_blobs b
    SET type = u.new_type, blob = u.new_blob
    FROM updates u
    WHERE NOT (SELECT refused FROM refused)
      AND b.thread_id = %(thread_id)s
      AND b.checkpoint_ns = u.checkpoint_ns
      AND b.channel = u.channel
      AND b.version = u.version
      AND b.type = u.old_type
    RETURNING u.old_len, octet_length(u.new_blob) AS new_len
)
SELECT (SELECT refused FROM refused) AS refused,
       count(*) AS compressed,
       coalesce(sum(old_len), 0)::bigint AS bytes_before,
       coalesce(sum(new_len), 0)::bigint AS bytes_after
FROM updated
"""

# Scan plain, non-internal pending write metadata for one thread in primary-key order.
COMPACT_SCAN_WRITES_SQL: LiteralString = """
SELECT checkpoint_ns, checkpoint_id, task_id, idx, octet_length(blob) AS stored_len
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s
  AND type IS NOT NULL
  AND type NOT LIKE 'opc:%%'
  AND blob IS NOT NULL
  AND left(channel, 2) <> '__'
  AND {after}
ORDER BY checkpoint_ns, checkpoint_id, task_id, idx ASC
LIMIT %(limit)s
"""
COMPACT_WRITES_AFTER: LiteralString = (
    "(checkpoint_ns, checkpoint_id, task_id, idx)"
    + " > (%(after_checkpoint_ns)s, %(after_checkpoint_id)s, %(after_task_id)s, %(after_idx)s)"
)

# Fetch one bounded batch of pending write rows by primary-key probe.
COMPACT_FETCH_WRITES_SQL: LiteralString = """
SELECT w.checkpoint_ns, w.checkpoint_id, w.task_id, w.idx, w.type, w.blob
FROM unnest(
    %(checkpoint_ns)s::text[], %(checkpoint_id)s::text[], %(task_id)s::text[], %(idx)s::int[]
) AS k(checkpoint_ns, checkpoint_id, task_id, idx)
CROSS JOIN LATERAL (
    SELECT checkpoint_ns, checkpoint_id, task_id, idx, type, blob
    FROM checkpoint_writes
    WHERE thread_id = %(thread_id)s
      AND checkpoint_ns = k.checkpoint_ns
      AND checkpoint_id = k.checkpoint_id
      AND task_id = k.task_id
      AND idx = k.idx
    LIMIT 1
) w
"""

# Atomically rewrite one batch of plain pending writes, refusing if opc_patching_off is set.
COMPACT_UPDATE_WRITES_SQL: LiteralString = """
WITH refused AS (
    SELECT EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
updates AS (
    SELECT * FROM unnest(
        %(checkpoint_ns)s::text[], %(checkpoint_id)s::text[], %(task_id)s::text[],
        %(idx)s::int[], %(old_types)s::text[], %(new_types)s::text[],
        %(new_blobs)b::bytea[], %(old_lens)s::bigint[]
    ) AS u(checkpoint_ns, checkpoint_id, task_id, idx, old_type, new_type, new_blob, old_len)
),
updated AS (
    UPDATE checkpoint_writes w
    SET type = u.new_type, blob = u.new_blob
    FROM updates u
    WHERE NOT (SELECT refused FROM refused)
      AND w.thread_id = %(thread_id)s
      AND w.checkpoint_ns = u.checkpoint_ns
      AND w.checkpoint_id = u.checkpoint_id
      AND w.task_id = u.task_id
      AND w.idx = u.idx
      AND w.type = u.old_type
    RETURNING u.old_len, octet_length(u.new_blob) AS new_len
)
SELECT (SELECT refused FROM refused) AS refused,
       count(*) AS compressed,
       coalesce(sum(old_len), 0)::bigint AS bytes_before,
       coalesce(sum(new_len), 0)::bigint AS bytes_after
FROM updated
"""
