"""The SQL statements of the saver, thread listing, ``rehydrate``, ``calibrate`` and
``compact``, built from fixed fragments.

Migrations live in ``_migrations.py``, and the statements of ``ext`` in ``ext/_sql.py``,
which builds on fragments of this module. A rule about ``opc_thread_head`` must hold there
too: a fork and an import write that table as well.
"""

from __future__ import annotations

import re
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final, LiteralString, cast

from langgraph.checkpoint.serde.types import TASKS

if TYPE_CHECKING:
    from collections.abc import Mapping

# a string literal, a parenthesis or comma with the whitespace and comments around it, a run
# of whitespace and comments, or a placeholder's name
_BLANK: Final = r"(?:\s|--[^\n]*(?:\n|\Z))"
_TOKEN: Final = re.compile(
    rf"('(?:[^']|'')*')|{_BLANK}*([(),]){_BLANK}*|{_BLANK}+|%\((\w+)\)"
)


@lru_cache(maxsize=256)
def _shortened(sql: LiteralString) -> tuple[LiteralString, dict[str, str]]:
    """``sql`` without comments and the whitespace it can do without, its placeholders
    numbered, and the number each placeholder name got."""
    numbers: dict[str, str] = {}

    def replace(token: re.Match[str]) -> str:
        literal, mark, name = token.groups()
        if name is not None:
            return f"%({numbers.setdefault(name, str(len(numbers)))})"
        return literal or mark or " "

    return cast("LiteralString", _TOKEN.sub(replace, sql).strip()), numbers


def shorten(
    sql: LiteralString, params: Mapping[str, Any]
) -> tuple[LiteralString, dict[str, Any]]:
    """The same statement and parameters in fewer bytes, for ``execute``.

    psycopg parses a statement's placeholders in Python and remembers the result only for
    a statement of at most 4,096 bytes (``psycopg/_queries.py``, 3.3.9). As written here,
    ``PUT_SQL``, the reads and the delta history are longer, and were parsed at every call.
    """
    text, numbers = _shortened(sql)
    return text, {number: params[name] for name, number in numbers.items()}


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


# The run that sent this statement holds the active claim on head row `h` (ADR-0047).
_OWN: LiteralString = "(h.claim_id = %(read_id)s::text AND abs(h.claim_seq) = h.seq)"

# The sign of the claim a write leaves: the run's own is kept, a new one is negative.
_CLAIM_SIGN: LiteralString = f"CASE WHEN {_OWN} AND h.claim_seq > 0 THEN 1 ELSE -1 END"

# The checkpoint a put goes on from: its parent, or for a `__copy__` of a checkpoint without
# one, the checkpoint its token names.
_FROM: LiteralString = "coalesce(%(parent_checkpoint_id)s, %(token_at)s)"

# Whether head row `h` admits a root put; the rule is explained above PUT_SQL.
_ADMITS: LiteralString = f"""(%(unfenced)s
           OR h.head_id = %(checkpoint_id)s
           OR ((TABLE parent)
               AND (%(token_seq)s::bigint IS NULL
                    OR ((h.seq = %(token_seq)s OR {_OWN})
                        AND (h.head_id = %(parent_checkpoint_id)s
                             OR ({_FROM} = %(token_at)s
                                 AND (h.seq = %(token_seq)s OR h.claim_seq < 0)))))))"""


def _parent_cte(checkpoint_id: LiteralString, *, locks_parent: bool) -> LiteralString:
    """The ``parent`` CTE: whether the root checkpoint a put or a write goes on from exists.

    ``locks_parent`` is for a run whose token has generation 0: it read a thread no put of
    ours had reached, and keeps that token to its end. A delete that found no head row in the
    thread had none to lock, and a write, a subgraph or a seed may have made one since. So the
    run locks the checkpoint it goes on from, which every delete deletes: whichever comes
    second waits for the first. It locks the head row before that, if there is one, in the
    order a delete takes them (ADR-0078). The runs after it read a newer generation and send
    the statements without these.
    """
    head_lock: LiteralString = """head_lock AS (
    SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s FOR NO KEY UPDATE
),
"""
    parent_lock: LiteralString = """ AND (SELECT count(*) FROM head_lock) >= 0
                   FOR KEY SHARE"""
    return f"""{head_lock if locks_parent else ""}parent AS (
    SELECT EXISTS (SELECT 1 FROM checkpoints
                   WHERE thread_id = %(thread_id)s AND checkpoint_ns = ''
                     AND checkpoint_id = {checkpoint_id}{parent_lock if locks_parent else ""}) AS parent_exists
)"""  # noqa: S608 -- interpolates only callers' fixed expressions


# One put. Upstream's two statements (blobs, then the checkpoint) as one, plus each patch's
# side row and the thread's head row. One statement is one round trip and one transaction,
# so a put retried after a lost reply is idempotent: it stores the same rows again and
# keeps the head's generation. Conflict rules are upstream's.
#
# Returns one row per stored value this statement inserted (none for a put with no stored
# value), with the `xmin` its row got (`RETURNING xmin` fails on a partitioned table). A
# refused put writes nothing and returns one row whose `refusal` says why:
# - `patching_off`: `rehydrate` has turned patching off and the put holds a row of ours
#   (`ours`). The switch is read in the snapshot the inserts use, so a put either sees it
#   or started before it was set (rehydrate waits those out).
# - `fenced`: the head row refused the put.
#
# The fence. A read's token is `token_seq`, the head
# row's generation when it read (0 when it found no row; an adopted thread's backfilled row
# is generation 0 too), `token_at`, the checkpoint it returned, and `read_id`, a claim id
# shared across all writes and puts of one run (ADR-0047; `aput` derives one for a token
# without it). A root-namespace put carrying a token is admitted by one of four arms:
# - retry: the head is already this checkpoint;
# - forward: the head is the put's parent, and nobody else wrote since the read: the head's
#   generation is still the token's, or this run holds the claim (`_OWN`). The parent's id
#   alone would also match a thread deleted and restored since the read (ADR-0018);
# - from-the-read: the head's generation is still the token's, or this run claimed it with
#   `aput_writes` before its first `aput` (`_OWN`, with a negative `claim_seq`), and the
#   put's parent is `token_at` (time travel, a fork), or it has none (a `__copy__` of a
#   checkpoint without a parent, which carries that checkpoint's own token);
# - token-0: the thread has no head row (`created`), the token's generation is 0, and the
#   put's parent is `token_at`, or it has none.
# All but retry also need the checkpoint the put goes on from to exist (`parent`). A put
# without a token is admitted (`unfenced`), unless it names values it does not store and its
# parent is gone: the thread was deleted or swept under its first run, and the checkpoint
# would read back without those values (ADR-0074).
# Admitting moves the head to this checkpoint under a new generation and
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
def _put_sql(*, locks_parent: bool = False) -> LiteralString:
    return f"""
WITH refused AS (
    SELECT %(ours)s AND EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
-- One sequence draw shared by `seq` and `claim_seq` so both always match when a claim is
-- active (and diverge if an older replica moves `seq` without knowing `claim_seq`).
next_seq AS MATERIALIZED (
    SELECT nextval('opc_head_seq') AS v
    WHERE %(checkpoint_ns)s = '' AND NOT (TABLE refused)
),
-- A head row cannot tell a thread from one deleted under it (upstream's delete_thread
-- leaves the row; generation 0 is also every adopted thread's); the put's parent still
-- being there can. The forward and from-the-read arms build on the parent, so both need it.
{_parent_cte(_FROM, locks_parent=locks_parent)},
moved AS (
    UPDATE opc_thread_head h
    SET head_id = %(checkpoint_id)s,
        -- a retry of the put that made this the head leaves the head as it is
        seq = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.seq
                   ELSE (TABLE next_seq) END,
        claim_id = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.claim_id
                        ELSE %(read_id)s::text END,
        claim_seq = CASE WHEN h.head_id = %(checkpoint_id)s THEN h.claim_seq
                         WHEN %(read_id)s::text IS NULL THEN NULL
                         ELSE (TABLE next_seq) END,
        touched_at = now()
    WHERE h.thread_id = %(thread_id)s AND %(checkpoint_ns)s = ''
      AND NOT (TABLE refused)
      AND {_ADMITS}
    RETURNING 1
),
created AS (
    INSERT INTO opc_thread_head AS h (thread_id, head_id, seq, claim_id, claim_seq)
    SELECT %(thread_id)s, %(checkpoint_id)s, (TABLE next_seq),
           %(read_id)s::text,
           CASE WHEN %(read_id)s::text IS NULL THEN NULL ELSE (TABLE next_seq) END
    WHERE %(checkpoint_ns)s = '' AND NOT (TABLE refused)
      AND (%(unfenced)s
           OR ((%(token_seq)s::bigint IS NULL
                OR (%(token_seq)s = 0 AND {_FROM} = %(token_at)s))
               AND (TABLE parent)))
      AND (NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s)
           -- moved admits every unfenced put, so moving nothing means the row this
           -- snapshot shows was deleted under it (a sweep): the thread needs a new one. A
           -- tokenless put that needs its parent lost it there, and is refused
           OR (%(unfenced)s AND NOT EXISTS (TABLE moved)))
    -- A row committed after this statement's snapshot (`moved` cannot see it): the run's
    -- own writes made it, or a racing put. The rule meets its newest version under its
    -- row lock.
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = EXCLUDED.head_id,
        seq = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.seq ELSE EXCLUDED.seq END,
        claim_id = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.claim_id
                        ELSE EXCLUDED.claim_id END,
        claim_seq = CASE WHEN h.head_id = EXCLUDED.head_id THEN h.claim_seq
                         ELSE EXCLUDED.claim_seq END,
        touched_at = now()
    WHERE {_ADMITS}
    RETURNING 1
),
-- A subgraph put is not fenced, but gives its thread a head row as a write does
-- (_put_writes_sql), or a run swept under leaves its subgraph's checkpoints with no row.
{_ensure_head("%(checkpoint_ns)s <> ''")},
gate AS (
    SELECT refused,
           NOT refused AND (%(checkpoint_ns)s <> ''
                            OR %(unfenced)s
                            OR EXISTS (TABLE moved)
                            OR EXISTS (TABLE created)) AS go
    FROM refused
),
-- `unnest` gets its first array from a subselect, here and in `patches`, so that a custom
-- plan guesses 10 elements as a generic one does. A plan that saw the real length priced one
-- lookup per patch far below the generic plan's 10, and every put was planned again
blobs AS (
    INSERT INTO checkpoint_blobs (thread_id, checkpoint_ns, channel, version, type, blob)
    SELECT %(thread_id)s, %(checkpoint_ns)s, b.channel, b.version, b.type, b.blob
    FROM unnest((SELECT %(channels)s::text[]), %(versions)s::text[], %(types)s::text[],
                %(blobs)b::bytea[]) AS b(channel, version, type, blob)
    WHERE (SELECT go FROM gate) AND b.channel IS NOT NULL
    ON CONFLICT (thread_id, checkpoint_ns, channel, version) DO NOTHING
    RETURNING channel, version
),
-- only for a patch row inserted above: a retry finds its blob row and inserts neither.
-- `base_version` is NULL, which the column refuses, unless the base's row is still the one
-- the patch was made against (ADR-0080): `xmin` is the transaction that wrote the row
patches AS (
    INSERT INTO opc_blob_patch (thread_id, checkpoint_ns, channel, version, base_version)
    SELECT %(thread_id)s, %(checkpoint_ns)s, b.channel, b.version, (
        SELECT version FROM checkpoint_blobs
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
          AND channel = p.channel AND version = p.base AND xmin::text = p.xid
          -- A put that waited for a delete still sees the deleted base in its snapshot. It
          -- sees the thread's head row there too, but could not lock it
          AND NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = %(thread_id)s
                          EXCEPT TABLE moved EXCEPT TABLE held))
    FROM blobs b
    JOIN unnest((SELECT %(patch_channels)s::text[]), %(base_versions)s::text[],
                %(base_xids)s::text[]) AS p(channel, base, xid) ON p.channel = b.channel
),
-- Saved again, a checkpoint takes the parent this put names. One that edits a stored
-- checkpoint names none, or the checkpoint itself: the parent then stays. Parameters and not
-- EXCLUDED, whose length would take the statement past what psycopg remembers (`shorten`)
checkpoint AS (
    INSERT INTO checkpoints AS c
        (thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata)
    SELECT %(thread_id)s, %(checkpoint_ns)s, %(checkpoint_id)s, %(parent_checkpoint_id)s,
           %(checkpoint)s, %(metadata)s
    WHERE (SELECT go FROM gate)
    ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id)
    DO UPDATE SET checkpoint = %(checkpoint)s, metadata = %(metadata)s,
        parent_checkpoint_id = coalesce(
            nullif(%(parent_checkpoint_id)s, %(checkpoint_id)s), c.parent_checkpoint_id)
)
SELECT channel, version, pg_current_xact_id()::xid::text AS xid, NULL AS refusal FROM blobs
UNION ALL
SELECT NULL, NULL, NULL, CASE WHEN refused THEN 'patching_off' ELSE 'fenced' END
FROM gate WHERE NOT go
"""  # noqa: S608 -- interpolates only this module's fixed fragments


PUT_SQL: LiteralString = _put_sql()
GENERATION_0_PUT_SQL: LiteralString = _put_sql(locks_parent=True)

# The thread's head as committed now, for a fenced put's error message: the put's own
# statement read it in a snapshot older than the writer that won.
HEAD_SQL: LiteralString = (
    "SELECT head_id FROM opc_thread_head WHERE thread_id = %(thread_id)s"
)

# The full copy each named channel's value rests on in one checkpoint: the value itself, or
# a patch's base. A writer that does not hold a base fetches it here; a channel the
# checkpoint holds no stored value for (the run's input) gets none, and neither does one
# whose base is stored larger than the writer could use (``limits``). ``xid`` is the row's
# `xmin`, which a patch on it names (PUT_SQL).
BASES_SQL: LiteralString = """
SELECT w.channel, f.version, f.type, f.blob, f.xid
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
    SELECT version, type, blob, xmin::text AS xid FROM checkpoint_blobs
    WHERE thread_id = c.thread_id AND checkpoint_ns = c.checkpoint_ns
      AND channel = w.channel AND version = b.version AND type <> 'empty'
      AND octet_length(blob) <= w.max_len
    LIMIT 1
) f
WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
  AND c.checkpoint_id = %(checkpoint_id)s
  AND v.version IS NOT NULL
"""

# The stored rows a writer holds as bases, by version, for a put whose patches PUT_SQL
# refused. A row stored larger than ``limits`` is not the base held.
HELD_BASES_SQL: LiteralString = """
SELECT w.channel, f.type, f.blob, f.xid
FROM unnest(%(channels)s::text[], %(versions)s::text[], %(limits)s::bigint[])
    AS w(channel, version, max_len)
CROSS JOIN LATERAL (
    SELECT type, blob, xmin::text AS xid FROM checkpoint_blobs
    WHERE thread_id = %(thread_id)s AND checkpoint_ns = %(checkpoint_ns)s
      AND channel = w.channel AND version = w.version
      AND octet_length(blob) <= w.max_len
    LIMIT 1
) f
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
    ``copied_writes``, ``copied_patches`` and ``copied_head``.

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
-- a row upstream's delete_thread left behind, with that thread's own expiry period
copied_head AS (
    INSERT INTO opc_thread_head (thread_id, head_id, seq)
    SELECT %(target)s,
           {head_id},
           nextval('opc_head_seq')
    WHERE EXISTS (SELECT 1 FROM copied_checkpoints) OR EXISTS (SELECT 1 FROM copied_blobs)
       OR EXISTS (SELECT 1 FROM copied_writes)
    ON CONFLICT (thread_id) DO UPDATE
    SET head_id = EXCLUDED.head_id, seq = EXCLUDED.seq,
        claim_id = NULL, claim_seq = NULL, touched_at = now(), idle_for = NULL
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
WITH state AS (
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
#   sets `(claim_id = read_id, claim_seq = -new_seq)` when `token_at` still exists (negative
#   `claim_seq` lets the run's first `aput` still use the from-the-read arm for time-travel
#   or adopted threads);
# - subsequent writes of the same run (`_OWN`) stay admitted (covers parallel Send tasks,
#   `__interrupt__` after `__resume__`, and post-`aput` steps) and keep `claim_seq`'s sign.
# Each advances `seq`: a run that read the checkpoint before this write has not seen it. If
# that run were admitted, its own write for the same task would be dropped, as the row exists,
# and its thread would hold this run's value (ADR-0074).
# Subgraph writes and tokenless / legacy 3-element writes are unfenced and keep
# `_ensure_head` so a thread whose only rows are writes still expires.
# Returns `refusal`: 'patching_off', 'fenced', or NULL.
# The leading comment names the statement in `pg_stat_activity`, which cuts it short; `shorten`
# keeps it.
def _put_writes_sql(
    on_conflict: LiteralString, *, locks_parent: bool = False
) -> LiteralString:
    return f"""/* checkpoint_writes */
WITH refused AS (
    SELECT %(ours)s AND EXISTS (SELECT 1 FROM opc_patching_off) AS refused
),
next_seq AS MATERIALIZED (
    SELECT nextval('opc_head_seq') AS v
    WHERE %(checkpoint_ns)s = '' AND %(read_id)s::text IS NOT NULL
      AND NOT (SELECT refused FROM refused)
),
{_parent_cte("%(token_at)s", locks_parent=locks_parent)},
claimed AS (
    UPDATE opc_thread_head h
    SET seq = (SELECT v FROM next_seq),
        claim_id = %(read_id)s::text,
        claim_seq = (SELECT v FROM next_seq) * {_CLAIM_SIGN},
        touched_at = now()
    WHERE h.thread_id = %(thread_id)s
      AND %(checkpoint_ns)s = ''
      AND %(read_id)s::text IS NOT NULL
      AND NOT (SELECT refused FROM refused)
      AND (
          {_OWN}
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
        seq = EXCLUDED.seq,
        claim_id = EXCLUDED.claim_id,
        claim_seq = EXCLUDED.seq * {_CLAIM_SIGN},
        touched_at = now()
    WHERE h.seq = 0 OR {_OWN}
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


# Saved again, a write to a special channel, whose index is negative, is replaced and any
# other keeps its first value, as in LangGraph's in-memory saver. The upsert is for calls with
# a special channel. Upstream overwrites only when every write of the call is one
# (langgraph-checkpoint-postgres 3.3.0, `aput_writes`), and keeps the first `task_path`.
# Not one statement for every call: DO UPDATE locks a row that is there already even where its
# WHERE is false, and DO NOTHING does not.
_OVERWRITE: LiteralString = """DO UPDATE SET channel = EXCLUDED.channel, type = EXCLUDED.type,
        blob = EXCLUDED.blob, task_path = EXCLUDED.task_path
    WHERE EXCLUDED.idx < 0"""
UPSERT_WRITES_SQL: LiteralString = _put_writes_sql(_OVERWRITE)
INSERT_WRITES_SQL: LiteralString = _put_writes_sql("DO NOTHING")
GENERATION_0_UPSERT_WRITES_SQL: LiteralString = _put_writes_sql(
    _OVERWRITE, locks_parent=True
)
GENERATION_0_INSERT_WRITES_SQL: LiteralString = _put_writes_sql(
    "DO NOTHING", locks_parent=True
)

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
    `_read_sql`'s, and adds the ``is_base_only`` column that ``ext/_sql.py`` reads.
    """
    # With one checkpoint each channel is in `vals` once, so a patch's base is never also
    # a named value of that channel: UNION ALL loses nothing and keeps the flag exact.
    union: LiteralString = "UNION ALL" if skip else "UNION"
    named: LiteralString = ", FALSE AS is_base_only" if skip else ""
    base_only: LiteralString = ", TRUE AS is_base_only" if skip else ""
    return f"""-- each named value with its base's version when it is a patch (NULL for a full copy).
-- One primary-key probe each, whatever the statistics. A plain `version = k.version` costs
-- the same or a little less through `opc_blob_patch_base`, which finds the channel's every
-- patch (#151). A range has an order, and only the primary key returns it presorted. `twice`
-- makes the planner expect two rows, not one: LIMIT 1 then halves the presorted plan's cost
-- but not a sort's. The bounds are per column because Postgres before 18 reads on past the
-- upper bound of a row comparison.
vals AS MATERIALIZED (
    SELECT k.thread_id, k.checkpoint_ns, k.channel, k.version, s.base_version
    FROM keys k
    LEFT JOIN LATERAL (
        SELECT base_version FROM opc_blob_patch CROSS JOIN (VALUES (1), (1)) twice (n)
        WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
          AND channel = k.channel AND version >= k.version AND version <= k.version
        ORDER BY version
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


# The values stored under the given versions of a namespace's channels, and their bases.
STORED_VALUES_SQL: LiteralString = f"""
WITH keys AS MATERIALIZED (
    SELECT %(thread_id)s::text AS thread_id, %(checkpoint_ns)s::text AS checkpoint_ns,
           k.channel, k.version
    FROM unnest(%(channels)s::text[], %(versions)s::text[]) AS k(channel, version)
),
{_with_bases(skip=False)}
SELECT bl.channel, bl.version, bl.type, bl.blob, k.base_version
FROM wanted k
-- a primary-key probe per key, as in `_read_sql`
CROSS JOIN LATERAL (
    SELECT channel, version, type, blob FROM checkpoint_blobs
    WHERE thread_id = k.thread_id AND checkpoint_ns = k.checkpoint_ns
      AND channel = k.channel AND version = k.version
    LIMIT 1
) bl
"""  # noqa: S608 -- interpolates only this module's fixed fragments


# What the JSON of a thread's checkpoints holds for the given channels at the given versions.
# Beside a stored text, number or boolean, a read can take the JSON's.
INLINE_VALUES_SQL: LiteralString = """
SELECT DISTINCT ON (k.channel, v.value::text) k.channel, v.value  -- as text: 5 = 5.0 in jsonb
FROM checkpoints c
CROSS JOIN unnest(%(channels)s::text[], %(versions)s::text[]) AS k(channel, version)
CROSS JOIN LATERAL (SELECT c.checkpoint -> 'channel_values' -> k.channel AS value) v
WHERE c.thread_id = %(thread_id)s AND c.checkpoint_ns = %(checkpoint_ns)s
  AND c.checkpoint -> 'channel_versions' ->> k.channel = k.version AND v.value IS NOT NULL
"""
# The same of the given checkpoints only.
INLINE_VALUES_OF_SQL: LiteralString = f"""{INLINE_VALUES_SQL}
  AND c.checkpoint_id = ANY(%(checkpoint_ids)s::text[])
"""


def _read_sql(page: LiteralString, *, skip: bool = False) -> LiteralString:
    """The statement `select_sql` describes, over the checkpoint rows ``page`` selects.

    ``page`` is a SELECT that returns ``thread_id``, ``checkpoint_ns``, ``checkpoint_id``,
    ``parent_checkpoint_id``, ``checkpoint`` and ``metadata``. Besides those columns, each
    checkpoint row carries its head generation, its channel versions, its pending writes
    and (before format v4) its pending sends. Text goes into the writes' ``bytea`` arrays
    through ``convert_to``: a ``::bytea`` cast would read backslashes in it as escapes.

    ``skip`` is for a ``page`` of one checkpoint: a full copy that
    ``%(skip_channels)s``/``%(skip_versions)s`` name, a value or a patch's base, comes back
    with a NULL ``blob`` (the caller holds it in ``BaseCache``), which saves detoasting and
    sending it. Its row still comes, with its type and the ``xid`` that tells the caller
    whether it is the one held (ADR-0091).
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
        """CASE WHEN EXISTS (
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
    NULL::text AS base_version, NULL::text AS xid
FROM page p
UNION ALL
-- 2. one row per wanted value, with n NULL
SELECT NULL, k.thread_id, k.checkpoint_ns, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
    bl.channel, bl.version, bl.type, {blob}, k.base_version, bl.xid
FROM wanted k
-- a primary-key probe per key whatever the estimates: jsonb_each_text is guessed at 100
-- rows a checkpoint, which can otherwise plan a scan of the whole table
CROSS JOIN LATERAL (
    SELECT channel, version, type, blob, xmin::text AS xid FROM checkpoint_blobs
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


def walk_sql(anchor: LiteralString, *, stop: LiteralString = "") -> LiteralString:
    """The ``walk`` CTE: from each ``anchor`` row up its real parent chain, until every
    channel it looks for is seeded. One primary-key probe per hop.

    ``anchor`` yields one row per starting checkpoint of ``%(thread_id)s``, with the
    ``walk`` columns: ``checkpoint_ns``; ``depth`` 0; ``checkpoint_id``;
    ``parent_checkpoint_id``; ``remaining``, the channels to look for; and ``target``, the
    start's ``checkpoint_id``. After a hop to a parent, ``remaining`` holds the channels
    still with no seed.

    A channel is seeded at the first ancestor holding a value for it (the start itself is
    never checked), by upstream 3.2.0's rule
    (``langgraph/checkpoint/postgres/base.py:616-678``): a stored value that is not
    ``empty``, else a non-null value inline in the checkpoint.

    The walk stops when every channel is seeded, the chain ends, or it comes back to the
    start. It follows a parent that is newer than its child, as LangGraph's in-memory saver
    does; upstream pages downwards from the target and never reaches one.
    A chain that loops elsewhere (only reused checkpoint ids make one; upstream's walk never
    returns there) ends at a depth of 256 or the thread's checkpoint count, whichever is
    larger: the count is only taken once a walk passes 256 hops, so a normal walk never
    scans the thread's checkpoints. A chain that does not loop visits each checkpoint at
    most once, so it never passes the count. From its
    first repeated checkpoint, a looping walk's rows only repeat earlier checkpoints.

    Lifecycle (``RETAIN_CHAINS_SQL``) keeps every checkpoint it visits. ``stop`` is a further
    condition on the row ``w`` a hop starts from: lifecycle's ends a walk that met another, and
    a shallow fork's and a rewind's one at a parent newer than its start, which they do not
    keep. Delta history walks the same chain by
    the same rules, but several checkpoints at a time (`delta_history_sql`).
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
WITH RECURSIVE walk(checkpoint_ns, depth, checkpoint_id, parent_checkpoint_id, remaining,
                    target) AS (
    {anchor}
  UNION ALL
    SELECT w.checkpoint_ns, w.depth + 1, c.checkpoint_id, c.parent_checkpoint_id,
           ARRAY(SELECT ch FROM unnest(w.remaining) ch WHERE NOT {seeded}), w.target
    FROM walk w
    -- a primary-key probe per hop: a generic plan that guesses a thread at a few rows
    -- otherwise materializes the whole thread once and join-filters it at every hop
    CROSS JOIN LATERAL (
        SELECT checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint
        FROM checkpoints
        WHERE thread_id = %(thread_id)s AND checkpoint_ns = w.checkpoint_ns
          AND checkpoint_id = w.parent_checkpoint_id
          AND checkpoint_id <> w.target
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
              WHERE thread_id = %(thread_id)s
          )
      ){stop}
)
"""  # noqa: S608 -- interpolates only this module's fixed fragments


def delta_history_sql(target: LiteralString) -> LiteralString:
    """The target checkpoint's DeltaChannel history: `walk_sql`'s chain and seed rule, read
    a stretch at a time.

    ``target`` is a fixed SQL tail added to the WHERE that picks the one start checkpoint
    of ``%(thread_id)s`` and ``%(checkpoint_ns)s``: by id, or the newest. The walk looks
    for ``%(channels)s``. Each result row is one of two kinds:

    - ``w``: one pending write, at hop ``depth``, to a channel that no checkpoint nearer
      the start seeds;
    - ``s``: a channel's seed, at the hop that seeds it: the stored value (with its base,
      when it is a patch) or, when it has no stored value, the inline value.

    A checkpoint's parent is nearly always the next older one, so the walk reads a page of
    checkpoints, newest first, and takes the ``linked`` ones: those that each are the parent
    of the one before. That stretch is one ``walk`` row, and the next page starts at the
    parent of its last checkpoint, wherever a branch put it. A page is twice as long as the
    last stretch, so a long walk takes few pages and a short one reads little too much.

    - ``start``: the hops before the stretch, so its first checkpoint is at ``start + 1``;
    - ``ids``: its checkpoints, nearest the start first, and ``next_id``, its last one's parent;
    - ``active``: the channels with no seed before it, whose writes in it count; ``seeds``:
      for each of them, the place in ``ids`` of its seed, or null; ``remaining``: those still
      with none;
    - ``jumps``: how often the walk went on to a checkpoint that is not older, as a lagging
      clock or a reused id leaves them; ``mark``: the checkpoint of the 1st, then the 2nd,
      4th, 8th... jump. A loop has a jump, so the walk comes back to a mark in the end
      (Brent's algorithm), and stops there.

    The first row is the start itself, which is never checked and whose writes do not count.
    ``again`` is the first hop to a checkpoint seen before: the writes from there on only
    repeat. It is looked for only after a jump; without ``w.jumps`` in its condition, Postgres
    would compute the depth of every write row first. A seed never repeats: from then on its
    channel is no longer looked for.

    A connection plans the statement anew at each read while the cached plan's estimate is above
    the average of its first ones, so the estimate must not grow much when the tables get their
    first statistics. Hence ``cardinality(...) > 0``, which the planner expects to end more walks
    than ``<> '{}'``, and a join to the stored value, where it expects EXISTS to fail half the time.
    """
    key = _LATEST
    return f"""
WITH RECURSIVE walk(target, start, ids, next_id, active, seeds, remaining, size, jumps, mark)
AS (
    SELECT checkpoint_id, -1, ARRAY[checkpoint_id], parent_checkpoint_id,
           '{{}}'::text[], '{{}}'::int[], %(channels)s::text[], 16, 0, parent_checkpoint_id
    FROM (SELECT * FROM checkpoints WHERE {key}{target}) t
  UNION ALL
    SELECT w.target, w.start + cardinality(w.ids), r.ids, r.next_id, w.remaining, r.seeds,
           ARRAY(SELECT ch FROM unnest(w.remaining, r.seeds) s(ch, n) WHERE n IS NULL),
           2 * cardinality(r.ids), jump,
           CASE WHEN jump > w.jumps AND jump & w.jumps = 0 THEN w.next_id ELSE w.mark END
    FROM walk w
    CROSS JOIN LATERAL (
        SELECT w.jumps + (w.next_id >= w.ids[cardinality(w.ids)])::int AS jump
    ) j
    CROSS JOIN LATERAL (
        WITH page AS MATERIALIZED (
            SELECT *, bool_and(id IS NOT DISTINCT FROM child_parent AND id <> w.target)
                      OVER (ORDER BY n ROWS UNBOUNDED PRECEDING) AS linked
            FROM (
                SELECT *, row_number() OVER newest AS n,
                       lag(parent, 1, w.next_id) OVER newest AS child_parent
                FROM (
                    SELECT checkpoint_id AS id, parent_checkpoint_id AS parent,
                           checkpoint -> 'channel_versions' AS versions,
                           -- the channels with an inline value, not the values: a page of
                           -- those can be many megabytes
                           ARRAY(SELECT ch FROM unnest(w.remaining) ch
                                 WHERE checkpoint -> 'channel_values' -> ch <> 'null') AS inline
                    -- the constant LIMIT is for the planner, which cannot see `size` and
                    -- would expect a tenth of the thread
                    FROM (SELECT * FROM checkpoints WHERE {key} AND checkpoint_id <= w.next_id
                          ORDER BY checkpoint_id DESC LIMIT 256) c
                    LIMIT w.size
                ) p
                WINDOW newest AS (ORDER BY id DESC)
            ) q
        )
        SELECT array_agg(id ORDER BY n) AS ids,
               (array_agg(parent ORDER BY n DESC))[1] AS next_id,
               -- per channel, the nearest checkpoint that seeds it, by `walk_sql`'s rule: with
               -- an inline value, or as the first of a version that is stored. So a version is
               -- looked up once, not at each checkpoint of it
               ARRAY(SELECT least(
                   (SELECT min(n) FROM page WHERE linked AND ch = ANY (inline)),
                   (SELECT n
                    FROM (SELECT versions ->> ch AS version, min(n) AS n
                          FROM page WHERE linked GROUP BY 1 ORDER BY 2) v
                    CROSS JOIN LATERAL (
                        SELECT 1 FROM checkpoint_blobs WHERE {key} AND channel = ch
                          AND version = v.version AND type <> 'empty' LIMIT 1) b
                    LIMIT 1)
               )::int FROM unnest(w.remaining) WITH ORDINALITY c(ch, i) ORDER BY i) AS seeds
        FROM page WHERE linked
    ) r
    WHERE cardinality(w.remaining) > 0 AND r.ids IS NOT NULL
      -- back at the target, the rest would only repeat. This is `next_id <> target`, which the
      -- planner would expect to end no walk
      AND greatest(w.next_id, w.target) > least(w.next_id, w.target)
      AND (w.jumps = 0 OR w.next_id <> w.mark)
), again AS (
    SELECT min(depth) AS depth
    FROM (SELECT start + n AS depth, row_number() OVER (PARTITION BY id ORDER BY start) AS visit
          FROM walk CROSS JOIN unnest(ids) WITH ORDINALITY u(id, n)) v
    WHERE visit = 2
)
SELECT 'w' AS kind, cw.depth, cw.channel, cw.type, cw.blob, cw.task_id, cw.task_path,
       cw.idx, NULL::jsonb AS inline, NULL::text AS version, NULL::text AS base_version,
       NULL::text AS base_type, NULL::bytea AS base_blob
FROM walk w
CROSS JOIN LATERAL (
    -- One range of the primary key per stretch; `depth` is null for writes whose checkpoint
    -- is gone. The ORDER BY makes the planner prefer that key to `(thread_id)` alone.
    SELECT w.start + array_position(w.ids, checkpoint_id) AS depth, * FROM checkpoint_writes
    WHERE {key} AND checkpoint_id <= w.ids[1] AND checkpoint_id >= w.ids[cardinality(w.ids)]
      AND channel = ANY (w.active)
    ORDER BY checkpoint_id DESC
) cw
WHERE cw.depth <= w.start + coalesce(w.seeds[array_position(w.active, cw.channel)],
                                     cardinality(w.ids))
  AND (w.jumps = 0 OR (cw.depth >= (SELECT depth FROM again)) IS NOT TRUE)
UNION ALL
SELECT 's', w.start + s.n, s.ch, bl.type, bl.blob, NULL, NULL, NULL, c.inline, bl.version,
       bl.base_version, base.type, base.blob
FROM walk w
CROSS JOIN unnest(w.active, w.seeds) s(ch, n)
CROSS JOIN LATERAL (
    SELECT checkpoint -> 'channel_versions' ->> s.ch AS version,
           checkpoint -> 'channel_values' -> s.ch AS inline
    FROM checkpoints WHERE {key} AND checkpoint_id = w.ids[s.n] LIMIT 1
) c
LEFT JOIN LATERAL (
    SELECT b.version, b.type, b.blob, p.base_version FROM checkpoint_blobs b
    LEFT JOIN opc_blob_patch p
      ON p.thread_id = b.thread_id AND p.checkpoint_ns = b.checkpoint_ns
     AND p.channel = b.channel AND p.version = b.version
    WHERE b.thread_id = %(thread_id)s AND b.checkpoint_ns = %(checkpoint_ns)s
      AND b.channel = s.ch AND b.type <> 'empty'
      AND b.version = c.version
    LIMIT 1
) bl ON TRUE
LEFT JOIN LATERAL (  -- a patched seed's base
    SELECT type, blob FROM checkpoint_blobs
    WHERE {key} AND channel = s.ch AND version = bl.base_version
    LIMIT 1
) base ON TRUE
-- upstream's walk stops at an inline value with no version but returns no seed
-- (base.py:671, 756); unreachable from a graph, which versions every value it keeps
WHERE c.version IS NOT NULL
"""  # noqa: S608 -- interpolates only this module's fixed fragments


DELTA_HISTORY_BY_ID_SQL = delta_history_sql(" AND checkpoint_id = %(checkpoint_id)s")
DELTA_HISTORY_LATEST_SQL = delta_history_sql(" ORDER BY checkpoint_id DESC LIMIT 1")


# ── delete_thread, prune "delete" ───────────────────────────────────────────────────────
# One READ COMMITTED transaction: delete the root checkpoints of threads without a head row,
# lock the others' head rows, then delete the rest.

# A thread only upstream has written has no head row to lock. Its root checkpoints stand in:
# our first put to it locks the one it goes on from (GENERATION_0_PUT_SQL), so deleting them waits
# for that put, or the put for this transaction. Sent before DELETE_LOCK_SQL, which then
# finds the head row of a put this waited for. A delete and not a FOR UPDATE, which would
# need the UPDATE privilege. It touches no thread with a head row.
DELETE_ROOTS_SQL: LiteralString = """
DELETE FROM checkpoints WHERE checkpoint_ns = '' AND thread_id IN (
    SELECT t FROM unnest(%(thread_ids)s::text[]) t
    WHERE NOT EXISTS (SELECT 1 FROM opc_thread_head WHERE thread_id = t))
"""

# Waits out every writer holding a head row (a put's head move, a write's FOR KEY SHARE),
# taking the rows in one order so two deletes never deadlock over them.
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
#
# It locks checkpoints, then stored values, then pending writes, as our prune, the archive and
# upstream's delete_thread do. A prune and upstream's delete do not wait for the head row, so in
# another order one of them and this can each hold rows the other waits for. Postgres runs the
# main query first, then the CTEs nothing reads, the last one first. Its documentation promises
# no order: test_sweep.py checks it (`..._locks_its_tables_in_one_order`).
DELETE_THREADS_SQL: LiteralString = """
WITH w AS (DELETE FROM checkpoint_writes WHERE thread_id = ANY (%(thread_ids)s)),
     b AS (DELETE FROM checkpoint_blobs WHERE thread_id = ANY (%(thread_ids)s)),
     h AS (DELETE FROM opc_thread_head WHERE thread_id = ANY (%(thread_ids)s))
DELETE FROM checkpoints WHERE thread_id = ANY (%(thread_ids)s)
"""

# ── asweep_expired ──────────────────────────────────────────────────────────────────────
# One READ COMMITTED transaction per thread: lock its head row, then decide and delete.


def one_more(max_threads: int) -> int:
    """The LIMIT that also tells whether more than ``max_threads`` wait, within a bigint."""
    return min(max_threads, 2**63 - 2) + 1


# The time elapsed is compared, as `now() - idle_for` counts a day as a calendar day of the
# session's time zone, which has 23 or 25 hours when its clocks change. A thread pinned by
# hand at `infinity` is never idle; without the nullif, Postgres 16 cannot subtract it.
# The column `idle_for` is the thread's own period (`ext.aset_expiry`), which goes before the
# call's.
# `left_alone`: threads an earlier pass of the same run could not delete, so none is tried
# twice. Empty from `asweep_expired`.
_IDLE_THREADS: LiteralString = """SELECT thread_id, seq, head_id, touched_at FROM opc_thread_head
    WHERE now() - nullif(touched_at, 'infinity') > coalesce(idle_for, %(idle_for)s)
      AND thread_id <> ALL (%(left_alone)s::text[])
    ORDER BY touched_at"""


def _sweep_candidates_sql(idle: LiteralString) -> LiteralString:
    """The threads no root put or fenced root write of ours touched for their own period, or
    else `idle_for`, oldest first, one more than a pass takes so the caller learns whether more
    are waiting.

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
# ours wrote since, or whose newest checkpoint adelete_for_runs deleted since, and the delete
# skips one upstream wrote.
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
# commits until the transaction ends. A period of its own that the thread got or lost since
# the pick changes neither of the two, so the row is judged by the one it has now.
SWEEP_LOCK_SQL: LiteralString = """
SELECT 1 FROM opc_thread_head
WHERE thread_id = %(thread_id)s AND seq = %(seq)s AND touched_at = %(touched_at)s
  AND now() - touched_at > coalesce(idle_for, %(idle_for)s)
FOR UPDATE SKIP LOCKED
"""

# What the sweep does with the thread it locked, which the archive does too: ``gone`` is the
# thread, or it is ``refreshed`` when a root checkpoint newer than its head exists.
SWEEP_DECISION: LiteralString = """candidate AS (
    SELECT h.thread_id,
           (SELECT max(k.checkpoint_id) FROM checkpoints k
            WHERE k.thread_id = h.thread_id AND k.checkpoint_ns = ''
              AND k.checkpoint_id > coalesce(h.head_id, '')) AS newer_root
    FROM opc_thread_head h
    WHERE h.thread_id = %(thread_id)s
),
-- a newer root checkpoint is activity: refresh the clock, or the thread is picked first
-- on every pass and enough of them starve the other candidates; and move the head to it,
-- or every later pass finds it again and the thread never expires. The generation and the
-- claim stay, so a token read before still matches, and so does the run that holds the claim.
refreshed AS (
    UPDATE opc_thread_head h
    SET touched_at = now(), head_id = c.newer_root
    FROM candidate c WHERE h.thread_id = c.thread_id AND c.newer_root IS NOT NULL
),
gone AS (
    DELETE FROM opc_thread_head h USING candidate c
    WHERE h.thread_id = c.thread_id AND c.newer_root IS NULL
    RETURNING h.thread_id
)"""

# The locked candidate, deleted whole unless a root checkpoint newer than its head
# exists. Its snapshot, taken after the lock, holds every write of ours that committed
# before it: one that committed after the lock statement's snapshot left no lock to skip
# and no row version to re-check, and a delete in that snapshot would miss its rows and
# leave them with no head row, where no sweep finds them. A newer root checkpoint is
# upstream's (its delete_thread leaves our row; it re-created the thread, or wrote it
# during a rolling deploy) or a put of ours that moved the head back (tokenless puts
# committing out of id order, a run on a lagging clock). Patch side rows cascade.
# Returns whether it was deleted.
SWEEP_DELETE_SQL: LiteralString = f"""
WITH {SWEEP_DECISION},
-- the last one runs first: DELETE_THREADS_SQL's lock order
del_writes AS (
    DELETE FROM checkpoint_writes WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_blobs AS (
    DELETE FROM checkpoint_blobs WHERE thread_id IN (SELECT thread_id FROM gone)
),
del_checkpoints AS (
    DELETE FROM checkpoints WHERE thread_id IN (SELECT thread_id FROM gone)
)
SELECT EXISTS (SELECT 1 FROM gone) AS swept
"""  # noqa: S608 -- interpolates only the fixed CTEs above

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
    SELECT c.checkpoint_ns, 0, c.checkpoint_id, c.parent_checkpoint_id,
           {_RETAIN_CHANNELS},
           c.checkpoint_id
    FROM unnest(%(kept_ns)s::text[], %(kept_ids)s::text[]) AS k(checkpoint_ns, checkpoint_id)
    JOIN checkpoints c
      ON c.thread_id = %(thread_id)s AND c.checkpoint_ns = k.checkpoint_ns
     AND c.checkpoint_id = k.checkpoint_id
    WHERE jsonb_typeof(c.metadata -> 'counters_since_delta_snapshot') = 'object'"""  # noqa: S608 -- this module's fixed fragments

# Kept checkpoints share history, so a walk ends at another one that looks for every
# channel it still needs: that one's walk covers the rest. The kept keys are one jsonb
# object, built once; a hashed subquery would be scanned at every hop when it outgrew work_mem.
_RETAIN_MERGE: LiteralString = f"""
      AND NOT (
          w.depth > 0
          AND (SELECT jsonb_object_agg(jsonb_build_array(ns, id)::text, true)
               FROM unnest(%(kept_ns)s::text[], %(kept_ids)s::text[]) AS k(ns, id))
              ? jsonb_build_array(w.checkpoint_ns, w.checkpoint_id)::text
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

# Before a thread's newest root checkpoint goes: the head moves to the newest one that stays,
# under a new generation. A run that read the thread before is refused, also one whose put or
# write waits for this transaction, as its own snapshot still shows the checkpoint it goes on
# from (ADR-0076). The generation refuses it in this version; savers before 1.5.1 go by the
# head's id, and so does a retry of the put that stored the deleted checkpoint. A put or write
# committed since the transaction's snapshot makes this fail with SerializationFailure, before
# anything is deleted. A delete is not activity, so the time stays, unless the head moves up:
# a root checkpoint newer than the head is activity to SWEEP_DELETE_SQL, which could no longer
# see it. `greatest` keeps a thread pinned at infinity.
RETAIN_HEAD_SQL: LiteralString = """
UPDATE opc_thread_head
SET head_id = %(head_id)s, seq = nextval('opc_head_seq'),
    touched_at = CASE WHEN %(head_id)s::text > coalesce(head_id, '')
                      THEN greatest(touched_at, now()) ELSE touched_at END
WHERE thread_id = %(thread_id)s
"""

# Everything of a thread but the kept checkpoints and the rows they read: their writes,
# every stored value they name and each named patch's base (a base is always a full copy,
# never a patch (`_patch.encode`), so one step closes the set), and likewise the values of
# each namespace's newest checkpoint even when it goes. A kept checkpoint whose parent goes
# loses its parent, as in upstream's prune; a dropped subgraph call's namespace loses its
# writes too, as upstream's does. Returns the checkpoints deleted.
RETAIN_DELETE_SQL: LiteralString = """
WITH kept AS MATERIALIZED (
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
)
SELECT count(*) AS deleted FROM gone
"""


# ── rehydrate (rehydrate.py) ────────────────────────────────────────────────────────────

#: The most bytes a batch of rehydrate or compact holds, whatever its `batch_bytes`: a batch
#: is one statement, and Postgres closes the connection on one of 1 GiB.
MAX_BATCH_BYTES: Final = 512 * 1024 * 1024

# How many blocks a table has, and in how many tables. A scan below reads one range of them
# (`ctid`), so a pass reads its table once, whatever the statistics say. A page in key order
# did not: where few rows are ours, the planner read and sorted the whole table for each page.
# An adopter can have partitioned the table: it then has no blocks of its own, and a scan
# reads the range in each partition, so the largest one's blocks cover them all.
# `pg_partition_tree` returns no row for a table that is not partitioned.
REHYDRATE_BLOCKS_SQL: LiteralString = """
SELECT max(pg_relation_size(t.oid)) / current_setting('block_size')::int, count(*)
FROM (
    SELECT %(table)s::regclass
    UNION
    SELECT relid FROM pg_partition_tree(%(table)s::regclass)
) t(oid)
"""

# The patches in a range of blocks, with the first 18 bytes (the largest zstd frame header)
# and the stored size of each patch and of its base. A frame's header records its decoded
# size, which rehydrate budgets a batch by. In key order, so the patches that share a base
# meet in one batch. A rewritten patch loses its side row, so a rerun starts over without
# repeating work. A patch whose base row is gone comes with no `base_stored`. A full copy
# with a side row is the next pass's, which rewrites it without a base and deletes that row.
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
      AND type NOT LIKE 'opc:zstd:%%'
    LIMIT 1
) b
LEFT JOIN LATERAL (
    SELECT type, blob FROM checkpoint_blobs
    WHERE thread_id = p.thread_id AND checkpoint_ns = p.checkpoint_ns
      AND channel = p.channel AND version = p.base_version
    LIMIT 1
) f ON true
WHERE p.ctid >= %s::tid AND p.ctid < %s::tid
ORDER BY p.thread_id, p.checkpoint_ns, p.channel, p.version
"""

# The full copies the saver compressed in a range of blocks, with the patch scan's first
# columns (`base_version` NULL: a full copy has no base).
REHYDRATE_FULL_COPIES_SQL: LiteralString = """
SELECT thread_id, checkpoint_ns, channel, version, NULL AS base_version,
       substring(blob FROM 1 FOR 18) AS head, octet_length(blob) AS stored
FROM checkpoint_blobs
WHERE ctid >= %s::tid AND ctid < %s::tid AND type LIKE 'opc:zstd:%%'
"""

# The stored values at the keys in the four arrays: a batch's rows and their bases. A key
# deleted since the scan returns no row.
REHYDRATE_FETCH_SQL: LiteralString = """
SELECT b.thread_id, b.checkpoint_ns, b.channel, b.version, b.type, b.blob
FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[]) AS k(t, ns, ch, v)
JOIN checkpoint_blobs b
  ON b.thread_id = k.t AND b.checkpoint_ns = k.ns AND b.channel = k.ch AND b.version = k.v
"""

# One batch as one statement: each row only if it still holds what was decoded (a put or a
# delete may have changed it since), and each rewritten patch's side row with it. Returns the
# keys it rewrote.
# A statement that holds a row's lock must not wait for another's, or it and a delete of the
# same thread can wait for each other. No lock order prevents that: a prune, and upstream's
# delete, lock a thread's rows in the order their plans read them, and not under its head row.
# So `{locked}` is `SKIP LOCKED` for a batch, and rehydrate sends each row left out again,
# alone, with `{locked}` empty: that one waits, and holds no row meanwhile. The update finds
# the locked rows by `ctid`, as a second probe by key would double the cost, and still compares
# the key: each partition of a partitioned table has a row at that `ctid`.
REHYDRATE_REWRITE_SQL: LiteralString = """
WITH rewritten AS (
    UPDATE checkpoint_blobs b SET type = n.type, blob = n.blob
    FROM (
        SELECT n.*, b.ctid AS at
        FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::text[],
                    %s::text[], %b::bytea[])
            AS n(thread_id, checkpoint_ns, channel, version, old_type, type, blob)
        JOIN checkpoint_blobs b
          ON b.thread_id = n.thread_id AND b.checkpoint_ns = n.checkpoint_ns
         AND b.channel = n.channel AND b.version = n.version AND b.type = n.old_type
        FOR NO KEY UPDATE OF b {locked}
    ) n
    WHERE b.ctid = n.at
      AND b.thread_id = n.thread_id AND b.checkpoint_ns = n.checkpoint_ns
      AND b.channel = n.channel AND b.version = n.version
    RETURNING b.thread_id, b.checkpoint_ns, b.channel, b.version
),
unpatched AS (
    DELETE FROM opc_blob_patch p USING rewritten r
    WHERE p.thread_id = r.thread_id AND p.checkpoint_ns = r.checkpoint_ns
      AND p.channel = r.channel AND p.version = r.version
)
SELECT thread_id, checkpoint_ns, channel, version FROM rewritten
"""

# What is still in this saver's format at the end: the patch side rows, and the stored
# values and pending writes whose type is ours (`opc:`). rehydrate fails unless both are 0.
REHYDRATE_LEFT_SQL: LiteralString = """
SELECT (SELECT count(*) FROM opc_blob_patch),
       (SELECT count(*) FROM checkpoint_blobs WHERE type LIKE 'opc:%%')
       + (SELECT count(*) FROM checkpoint_writes WHERE type LIKE 'opc:%%')
"""

# The pending writes the saver compressed in a range of blocks; the same shape as the stored
# values' scan, with the write's five-column key.
REHYDRATE_WRITES_SQL: LiteralString = """
SELECT thread_id, checkpoint_ns, checkpoint_id, task_id, idx, NULL AS base_version,
       substring(blob FROM 1 FOR 18) AS head, octet_length(blob) AS stored
FROM checkpoint_writes
WHERE ctid >= %s::tid AND ctid < %s::tid AND type LIKE 'opc:zstd:%%'
"""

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

# One batch of writes as one statement, each only if it still holds what was decoded, with
# `{locked}` and the keys returned as in REHYDRATE_REWRITE_SQL.
REHYDRATE_REWRITE_WRITES_SQL: LiteralString = """
UPDATE checkpoint_writes w SET type = n.type, blob = n.blob
FROM (
    SELECT n.*, w.ctid AS at
    FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::int[], %s::text[],
                %s::text[], %b::bytea[])
        AS n(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, old_type, type, blob)
    JOIN checkpoint_writes w
      ON w.thread_id = n.thread_id AND w.checkpoint_ns = n.checkpoint_ns
     AND w.checkpoint_id = n.checkpoint_id AND w.task_id = n.task_id AND w.idx = n.idx
     AND w.type = n.old_type
    FOR NO KEY UPDATE OF w {locked}
) n
WHERE w.ctid = n.at
  AND w.thread_id = n.thread_id AND w.checkpoint_ns = n.checkpoint_ns
  AND w.checkpoint_id = n.checkpoint_id AND w.task_id = n.task_id AND w.idx = n.idx
RETURNING w.thread_id, w.checkpoint_ns, w.checkpoint_id, w.task_id, w.idx
"""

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

# Sent in each transaction of compact's before its scans, which are to walk an index in key
# order and stop at their LIMIT. Where the statistics say that few rows are left to compress,
# the planner reads and sorts all the rows after the last key instead, once for each page and
# each candidate thread. Without jit: the one sort left, which merges the candidates, would
# then look so expensive that Postgres compiles the statement.
COMPACT_KEY_ORDER_SQL: LiteralString = (
    "SELECT set_config('enable_sort', 'off', true), set_config('jit', 'off', true)"
)


# The plain, non-internal rows that compact may compress. The candidate threads and the scans
# must agree on them, or a thread is found on every run and never finished. `t` is the
# table's alias with its dot, or nothing.
def _plain_blob(t: LiteralString = "") -> LiteralString:
    return (
        f"{t}type <> 'empty' AND {t}type NOT LIKE 'opc:%%'"
        + f" AND {t}blob IS NOT NULL AND left({t}channel, 2) <> '__'"
    )


def _plain_write(t: LiteralString = "") -> LiteralString:
    return (
        f"{t}type IS NOT NULL AND {t}type NOT LIKE 'opc:%%'"
        + f" AND {t}blob IS NOT NULL AND left({t}channel, 2) <> '__'"
    )


# Candidate threads holding at least one plain, non-internal blob or pending write large
# enough to attempt compression, walked via loose index scans on checkpoint_blobs_pkey and
# checkpoint_writes_pkey and merged inside PostgreSQL so ordering and deduplication follow
# the database's own collation (e.g. en_US.utf8) in one round trip. `{after}` is TRUE on
# the first page, else `COMPACT_CANDIDATE_THREADS_AFTER`.
COMPACT_CANDIDATE_THREADS_SQL: LiteralString = f"""
WITH RECURSIVE blob_t(thread_id) AS (
    (
        SELECT thread_id
        FROM checkpoint_blobs
        WHERE {{after}}
          AND {_plain_blob()}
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
          AND {_plain_blob("b.")}
          AND octet_length(b.blob) >= %(min_compress_bytes)s
        ORDER BY b.thread_id ASC
        LIMIT 1
    ) n
),
write_t(thread_id) AS (
    (
        SELECT thread_id
        FROM checkpoint_writes
        WHERE {{after}}
          AND {_plain_write()}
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
          AND {_plain_write("w.")}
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
"""  # noqa: S608 -- interpolates only this module's fixed predicates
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
COMPACT_SCAN_BLOBS_SQL: LiteralString = f"""
SELECT checkpoint_ns, channel, version, octet_length(blob) AS stored_len
FROM checkpoint_blobs
WHERE thread_id = %(thread_id)s
  AND {_plain_blob()}
  AND {{after}}
ORDER BY checkpoint_ns, channel, version ASC
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only this module's fixed predicates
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
COMPACT_SCAN_WRITES_SQL: LiteralString = f"""
SELECT checkpoint_ns, checkpoint_id, task_id, idx, octet_length(blob) AS stored_len
FROM checkpoint_writes
WHERE thread_id = %(thread_id)s
  AND {_plain_write()}
  AND {{after}}
ORDER BY checkpoint_ns, checkpoint_id, task_id, idx ASC
LIMIT %(limit)s
"""  # noqa: S608 -- interpolates only this module's fixed predicates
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
