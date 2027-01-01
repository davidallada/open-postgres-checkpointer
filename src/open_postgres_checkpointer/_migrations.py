"""Upstream's own migration list, run verbatim, then ours, each in its own ledger.

Both savers agree on what ``checkpoint_migrations`` records, so a database upstream set up
is adopted in place: our ``setup()`` on it adds only our own tables, which upstream never
reads. A new upstream migration must be copied here before this saver accepts a database
that carries it; a unit test compares this list with the installed
upstream package's. Our own tables are recorded in ``opc_migrations``, never in
upstream's ledger.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, NamedTuple

from psycopg import sql
from psycopg.errors import (
    DeadlockDetected,
    DuplicateObject,
    DuplicateTable,
    FeatureNotSupported,
    InsufficientPrivilege,
    InternalError_,
    LockNotAvailable,
    UndefinedTable,
    UniqueViolation,
)
from psycopg.rows import tuple_row

from open_postgres_checkpointer.__version__ import __version__
from open_postgres_checkpointer._errors import MigrationError

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from psycopg import AsyncConnection

# Copied from `langgraph/checkpoint/postgres/base.py:46-94` in
# langgraph-checkpoint-postgres 3.2.0 (MIT, Copyright (c) 2024 LangChain, Inc.; see
# THIRD_PARTY_NOTICES.md). The position in the list is the version number.
MIGRATIONS: Final = (
    """CREATE TABLE IF NOT EXISTS checkpoint_migrations (
    v INTEGER PRIMARY KEY
);""",
    """CREATE TABLE IF NOT EXISTS checkpoints (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL,
    parent_checkpoint_id TEXT,
    type TEXT,
    checkpoint JSONB NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
);""",
    """CREATE TABLE IF NOT EXISTS checkpoint_blobs (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    channel TEXT NOT NULL,
    version TEXT NOT NULL,
    type TEXT NOT NULL,
    blob BYTEA,
    PRIMARY KEY (thread_id, checkpoint_ns, channel, version)
);""",
    """CREATE TABLE IF NOT EXISTS checkpoint_writes (
    thread_id TEXT NOT NULL,
    checkpoint_ns TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    idx INTEGER NOT NULL,
    channel TEXT NOT NULL,
    type TEXT,
    blob BYTEA NOT NULL,
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
);""",
    "ALTER TABLE checkpoint_blobs ALTER COLUMN blob DROP not null;",
    # NOTE: this is a no-op migration to ensure that the versions in the migrations table are correct.
    # This is necessary due to an empty migration previously added to the list.
    "SELECT 1;",
    """
    CREATE INDEX CONCURRENTLY IF NOT EXISTS checkpoints_thread_id_idx ON checkpoints(thread_id);
    """,
    """
    CREATE INDEX CONCURRENTLY IF NOT EXISTS checkpoint_blobs_thread_id_idx ON checkpoint_blobs(thread_id);
    """,
    """
    CREATE INDEX CONCURRENTLY IF NOT EXISTS checkpoint_writes_thread_id_idx ON checkpoint_writes(thread_id);
    """,
    """ALTER TABLE checkpoint_writes ADD COLUMN IF NOT EXISTS task_path TEXT NOT NULL DEFAULT '';""",
)
#: The newest version of upstream's that this saver knows. A database whose
#: ``checkpoint_migrations`` records a higher one is refused.
HEAD: Final = len(MIGRATIONS) - 1


def _concurrent_indexes(migrations: tuple[LiteralString, ...]) -> dict[int, str]:
    """Map each version holding a ``CREATE INDEX CONCURRENTLY`` to its index name."""
    return {
        version: match[1]
        for version, statement in enumerate(migrations)
        if (
            match := re.search(
                r"CREATE INDEX CONCURRENTLY IF NOT EXISTS\s+(\w+)", statement
            )
        )
    }


# Upstream's CREATE INDEX CONCURRENTLY versions (6-8) and their index names. An interrupted
# build leaves an invalid index that IF NOT EXISTS then keeps, so migrate() looks after each
# build, and drops such an index and builds it again (_drop_if_invalid).
_CONCURRENT_INDEXES: Final = _concurrent_indexes(MIGRATIONS)

#: Root checkpoints newest first (with thread_id tie-breaker, ADR-0040), which thread
#: listing walks (``listing.py``); partial, so subgraph puts do not maintain it.
#: ``rehydrate`` leaves it: upstream's saver never uses it.
ROOT_LATEST_INDEX_SQL: Final[LiteralString] = """CREATE INDEX CONCURRENTLY IF NOT EXISTS
    opc_checkpoints_root_latest ON checkpoints (checkpoint_id DESC, thread_id DESC)
    WHERE checkpoint_ns = ''"""

# Ours, in the same shape: the position is the version, recorded in `opc_migrations`.
# Each statement autocommits before its version's ledger row, so every one must be
# idempotent, as upstream's are: a setup() stopped between the two re-runs it instead of
# failing on the object it already made.
OPC_MIGRATIONS: Final[tuple[LiteralString, ...]] = (
    "CREATE TABLE IF NOT EXISTS opc_migrations (v INTEGER PRIMARY KEY)",
    # Version 1: side table naming each patch's base row.
    """CREATE TABLE IF NOT EXISTS opc_blob_patch (
    thread_id     text NOT NULL,
    checkpoint_ns text NOT NULL,
    channel       text NOT NULL,
    version       text NOT NULL,
    base_version  text NOT NULL CHECK (base_version <> version),
    PRIMARY KEY (thread_id, checkpoint_ns, channel, version),
    -- the patch's own row: deleting it (upstream's delete or prune) drops this row with it
    FOREIGN KEY (thread_id, checkpoint_ns, channel, version)
        REFERENCES checkpoint_blobs ON DELETE CASCADE,
    -- the base row: no delete of a base that a patch still needs; checked
    -- at commit so one DELETE can take a base together with its patches
    FOREIGN KEY (thread_id, checkpoint_ns, channel, base_version)
        REFERENCES checkpoint_blobs (thread_id, checkpoint_ns, channel, version)
        DEFERRABLE INITIALLY DEFERRED
)""",
    # serves the base key's check on every delete from checkpoint_blobs
    """CREATE INDEX IF NOT EXISTS opc_blob_patch_base
    ON opc_blob_patch (thread_id, checkpoint_ns, channel, base_version)""",
    # rehydrate's switch: while it holds a row, every put writes only upstream's rows
    """CREATE TABLE IF NOT EXISTS opc_patching_off (
    only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    since    timestamptz NOT NULL DEFAULT now()
)""",
    # The fence and expiry: one global
    # sequence, so a deleted, re-created or copied thread never gets an old generation back
    "CREATE SEQUENCE IF NOT EXISTS opc_head_seq",
    # no index but the key, so every head move is a HOT update (ADR-0024)
    """CREATE TABLE IF NOT EXISTS opc_thread_head (
    thread_id  text PRIMARY KEY,
    head_id    text,                -- the root namespace's head; NULL for a row put_writes made
                                    -- or a thread with no root checkpoint
    seq        bigint NOT NULL,     -- generation: nextval on every head move; 0 = not ours yet
    touched_at timestamptz NOT NULL DEFAULT now()
) WITH (fillfactor = 70)""",
    # A row per thread already here (ADR-0020), its head the newest root
    # checkpoint as upstream orders them: the sweep keeps a thread that has a root
    # checkpoint newer than its head for one more idle_for, so a NULL head would delay it.
    """INSERT INTO opc_thread_head (thread_id, head_id, seq)
SELECT t.thread_id,
       (SELECT max(c.checkpoint_id) FROM checkpoints c
        WHERE c.thread_id = t.thread_id AND c.checkpoint_ns = ''),
       0
FROM (SELECT thread_id FROM checkpoints
      UNION SELECT thread_id FROM checkpoint_blobs
      UNION SELECT thread_id FROM checkpoint_writes) t
ON CONFLICT (thread_id) DO NOTHING""",
    # Version 7 built a one-column listing index, which version 8 replaces. It is a
    # no-op now so a database below 7 builds the index once (in 8), not twice; a database
    # already at 7 never re-runs it and gets the new shape from 8.
    "SELECT 1",
    # Version 8 (ADR-0040): two-column listing index with thread_id DESC tie-breaker.
    # migrate() drops an invalid index or the older v7 shape (via pg_get_indexdef) before
    # running this statement, keeping an already-valid v8 index intact on retry.
    ROOT_LATEST_INDEX_SQL,
    # Version 9 (ADR-0047): per-read claim on opc_thread_head so root aput_writes is
    # fenced against concurrent resumes without breaking parallel Send tasks or HOT updates.
    """ALTER TABLE opc_thread_head
    ADD COLUMN IF NOT EXISTS claim_id text,
    ADD COLUMN IF NOT EXISTS claim_seq bigint""",
    # Version 10 (ADR-0106): how long the thread may be idle, where it has a period of its own;
    # NULL is the sweep call's. No default, so no row is rewritten, and no index, as above.
    "ALTER TABLE opc_thread_head ADD COLUMN IF NOT EXISTS idle_for interval",
)
#: The newest version of ours that this saver knows. A database whose ``opc_migrations``
#: records a higher one is refused.
OPC_HEAD: Final = len(OPC_MIGRATIONS) - 1
_OPC_CONCURRENT_INDEXES: Final = _concurrent_indexes(OPC_MIGRATIONS)
#: Versions that replace an existing concurrent index's key definition: if the current
#: index definition lacks this substring, migrate() drops and rebuilds it.
_OPC_INDEX_REQUIRED_DEF: Final = {8: "(checkpoint_id DESC, thread_id DESC)"}


def _created(
    migrations: Iterable[str], kind: Literal["TABLE", "SEQUENCE"]
) -> tuple[str, ...]:
    """The tables or sequences a migration list creates."""
    return tuple(
        match[1]
        for statement in migrations
        if (match := re.search(rf"CREATE {kind} IF NOT EXISTS\s+(\w+)", statement))
    )


_UPSTREAM_TABLES: Final = _created(MIGRATIONS, "TABLE")
_OPC_TABLES: Final = _created(OPC_MIGRATIONS, "TABLE")
#: Every table and sequence the statements of this package name.
RELATIONS: Final = (
    *_UPSTREAM_TABLES,
    *_OPC_TABLES,
    *_created(OPC_MIGRATIONS, "SEQUENCE"),
)

# Serialises our own concurrent setup() calls (replicas booting together would otherwise
# race on CREATE TABLE IF NOT EXISTS and on the ledger's primary key). Upstream's setup()
# does not take it. ASCII "opgc".
_LOCK_KEY: Final = 0x6F70_6763
# The sleep between two tries for the lock, and between two passes after a race.
_LOCK_POLL_S: Final = 0.1
# A transaction-scoped lock could not leak, but CREATE INDEX CONCURRENTLY (upstream's
# versions 6-8 and our version 8) cannot run in a transaction, so migrate() takes a session
# lock and bounds its wait instead: a leaked or wedged holder fails setup() loudly rather
# than spinning forever. The same deadline also ends the retries after a race.
_LOCK_WAIT_S: Final = 120.0
#: What a migration statement raises when upstream's setup() creates the same object at
#: the same moment: a duplicate name (three ways), index builds deadlocking, or "tuple
#: concurrently updated" when we drop as invalid an index upstream is still building.
_RACE_ERRORS: Final = (
    UniqueViolation,
    DuplicateTable,
    DuplicateObject,
    InternalError_,
    DeadlockDetected,
)


# A migration statement waiting for a table lock makes every later statement on that table
# wait behind it, so each waits this long at most and the pass is retried after a pause that
# lets the queue drain (ADR-0043). SET LOCAL, in the statement's own transaction: nothing
# to reset on a pooled connection.
_SET_DDL_LOCK_TIMEOUT: Final[LiteralString] = "SET LOCAL lock_timeout = '1s'"
#: Also for the statement's own transaction only: the one schema it reads and creates in.
SET_LOCAL_SCHEMA: Final[LiteralString] = (
    "SELECT set_config('search_path', quote_ident(%s), true)"
)
_LOCK_BUSY_PAUSE_S: Final = 2.0
#: The settings migrate() clears for its pass: inherited from a role or a pool, each would
#: cancel a backfill or a CREATE INDEX CONCURRENTLY that has to outwait older writers.
#: transaction_timeout exists from Postgres 17 on.
_CLEARED_TIMEOUTS: Final = ["statement_timeout", "lock_timeout", "transaction_timeout"]
_log = logging.getLogger(__name__)


async def _apply(
    conn: AsyncConnection[Any],
    statement: LiteralString,
    params: tuple[int] | None = None,
    *,
    schema: str | None,
    concurrent: bool = False,
) -> None:
    """Run one migration or ledger statement, waiting only briefly for a table lock, in
    ``schema`` when :func:`_schema_to_name` gave one."""
    if concurrent:
        # CREATE INDEX CONCURRENTLY cannot run in a transaction, blocks no writer, and
        # must outwait the transactions older than it: a limit would only fail the build.
        # It needs no schema: Postgres puts an index in its table's.
        await conn.execute(statement)
        return
    async with conn.transaction():
        await conn.execute(_SET_DDL_LOCK_TIMEOUT)
        if schema is not None:
            await conn.execute(SET_LOCAL_SCHEMA, (schema,))
        await conn.execute(statement, params)


class _Found(NamedTuple):
    """Where the ``search_path`` finds one table or index of the migrations."""

    schema: str
    created_here: bool
    """An unqualified ``CREATE`` goes to this schema too: it is the path's first."""
    has_blobs: bool
    """The schema holds a ``checkpoint_blobs`` of its own, found by the path or not."""
    is_shallow: bool
    """It is the ``checkpoint_blobs`` of upstream's ``ShallowPostgresSaver``."""


_FIND_SQL: Final[LiteralString] = """
SELECT r.name, n.nspname, n.nspname = current_schema(),
       to_regclass(format('%%I.checkpoint_blobs', n.nspname)) IS NOT NULL,
       r.name = 'checkpoint_blobs' AND NOT EXISTS (
           SELECT FROM pg_attribute WHERE attrelid = c.oid AND attname = 'version')
FROM unnest(%s::text[]) AS r(name)
JOIN pg_class c ON c.oid = to_regclass(r.name)
JOIN pg_namespace n ON n.oid = c.relnamespace
"""


async def _find(conn: AsyncConnection[Any]) -> dict[str, _Found]:
    """Where the ``search_path`` finds each table the migrations create, and each index
    ``_drop_if_invalid`` may drop.

    Reads take the first schema that has a table, while ``CREATE`` goes to the path's first
    schema and its ``IF NOT EXISTS`` looks nowhere else. On a path of several schemas the
    two can differ, and tables made in the first one hide those the threads are in.
    """
    names = [
        *_UPSTREAM_TABLES,
        *_OPC_TABLES,
        *_CONCURRENT_INDEXES.values(),
        *_OPC_CONCURRENT_INDEXES.values(),
    ]
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(_FIND_SQL, (names,))
        return {name: _Found(*where) for name, *where in await cur.fetchall()}


def _homes(found: Mapping[str, _Found]) -> set[str]:
    """The schemas holding upstream's tables as the path finds them: one, unless split."""
    return {found[table].schema for table in _UPSTREAM_TABLES if table in found}


def _is_neighbours(where: _Found, homes: set[str]) -> bool:
    """Whether a table of ours belongs to another database of ours further down the path,
    next to that one's own ``checkpoint_blobs``, and not to the tables in ``homes``."""
    return where.schema not in homes and where.has_blobs


def _schema_to_name(found: Mapping[str, _Found]) -> str | None:
    """The schema the migrations must run in, None when that is where they go anyway.

    Raises ``MigrationError`` when the tables of one database are in several schemas:
    whichever one the migrations ran in, the rest would be missing from it. Also when
    they are the tables of upstream's ``ShallowPostgresSaver``, which have the same names.
    """
    if any(where.is_shallow for where in found.values()):
        msg = (
            "checkpoint_blobs has no column 'version': langgraph-checkpoint-postgres's "
            "ShallowPostgresSaver made these tables. It keeps only the latest checkpoint "
            "of a thread, in a layout this saver cannot read. Use another database or "
            "schema for this saver."
        )
        raise MigrationError(msg)
    homes = _homes(found)
    if not homes:
        # no thread is stored yet: a new database, in the path's first schema
        return None
    strays = {
        found[table].schema
        for table in _OPC_TABLES
        if table in found and not _is_neighbours(found[table], homes)
    }
    if len(homes | strays) > 1:
        tables = [t for t in (*_UPSTREAM_TABLES, *_OPC_TABLES) if t in found]
        where = "; ".join(
            f"{', '.join(t for t in tables if found[t].schema == schema)} in schema {schema!r}"
            for schema in sorted({found[t].schema for t in tables})
        )
        msg = (
            "setup() has migrations to apply, but the search_path finds the checkpoint "
            f"tables in more than one schema: {where}. It cannot tell which one to apply "
            "them to, so it stopped. If langgraph-checkpoint-postgres's setup() is running "
            "now, let it finish and call setup() again. Otherwise an interrupted setup(), "
            "or one of open-postgres-checkpointer 1.4.0 or older, left them so: do not drop "
            "or move one table by itself, reading the threads can take all of them. "
            "docs/adoption.md, 'Repairing tables split over two schemas', has the steps."
        )
        raise MigrationError(msg)
    (home,) = homes
    if all(where.schema == home and where.created_here for where in found.values()):
        return None
    return home


async def _recorded_head(
    conn: AsyncConnection[Any],
    ledger: Literal["checkpoint_migrations", "opc_migrations"],
) -> int | None:
    """The highest version recorded in ``ledger``; -1 when empty, None if the table is missing."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        try:
            # Never prepared: a plan keeps the table it first found when one of that name
            # appears in an earlier schema of the path, as when migrate() creates it.
            await cur.execute(f"SELECT max(v) FROM {ledger}", prepare=False)  # noqa: S608 -- a fixed table name
        except UndefinedTable:
            return None
        row = await cur.fetchone()
    max_version = None if row is None else row[0]
    # max() over no rows is NULL
    return -1 if max_version is None else int(max_version)


def _refuse_newer(upstream_head: int | None, opc_head: int | None) -> None:
    """Raise ``MigrationError`` when either ledger is ahead of the heads this saver knows.

    A newer saver (upstream's or ours) migrated the database, and its tables may differ
    from the ones this saver writes.
    """
    if upstream_head is not None and upstream_head > HEAD:
        msg = (
            f"checkpoint_migrations records version {upstream_head}, but this saver knows "
            f"upstream's migrations only up to {HEAD}. A newer langgraph-checkpoint-postgres "
            "migrated this database; its tables may differ from the ones this saver "
            "writes. Upgrade open-postgres-checkpointer before using it here."
        )
        raise MigrationError(msg)
    if opc_head is not None and opc_head > OPC_HEAD:
        msg = (
            f"opc_migrations records version {opc_head}, but this saver knows its own "
            f"migrations only up to {OPC_HEAD}: a newer open-postgres-checkpointer set "
            "this database up. Upgrade before using it here."
        )
        raise MigrationError(msg)


def _schema_of(conn: AsyncConnection[Any]) -> str | None:
    """The ``schema=`` that ``conn`` names tables with (``_schema.in_schema``)."""
    return getattr(conn, "opc_schema", None)


def _place(conn: AsyncConnection[Any]) -> str:
    """Where a message says that ``conn`` found no table."""
    schema = _schema_of(conn)
    return "this database" if schema is None else f"the schema {schema!r}"


async def _required_heads(conn: AsyncConnection[Any]) -> tuple[int, int]:
    """The heads both ledgers record. Raises ``MigrationError`` when one is missing or ahead
    of the head this saver knows."""

    async def required(
        ledger: Literal["checkpoint_migrations", "opc_migrations"],
    ) -> int:
        head = await _recorded_head(conn, ledger)
        if head is None:
            msg = (
                f"{ledger} does not exist: {_place(conn)} was never set up by this saver. "
                "Call the saver's setup() once (it runs langgraph-checkpoint-postgres's "
                "migrations, then adds this saver's tables)."
            )
            raise MigrationError(msg)
        return head

    heads = await required("checkpoint_migrations"), await required("opc_migrations")
    _refuse_newer(*heads)
    return heads


def _label(head: int) -> str:
    return "no versions" if head < 0 else f"version {head}"


async def _drop_if_invalid(
    conn: AsyncConnection[Any],
    index: str,
    *,
    schema: str | None,
    required_def_substr: str | None = None,
) -> bool:
    """Drop ``index``, the one in ``schema`` when given, if an interrupted ``CREATE INDEX CONCURRENTLY`` left it invalid, or
    if ``required_def_substr`` is given and ``pg_get_indexdef`` does not contain it. Return
    whether it dropped it.

    The migration that follows then builds the expected index, instead of keeping an
    invalid or outdated index because of ``IF NOT EXISTS``.
    """
    name = sql.Identifier(index) if schema is None else sql.Identifier(schema, index)
    # tuple_row: on a pool built with dict_row the row would never unpack positionally
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute(
            """SELECT NOT indisvalid, pg_get_indexdef(indexrelid)
               FROM pg_index
               WHERE indexrelid = to_regclass(%s)""",
            (index if schema is None else name.as_string(conn),),
        )
        # no row when the index does not exist
        row = await cur.fetchone()
    if row is None:
        return False
    is_invalid, indexdef = bool(row[0]), str(row[1])
    stale_shape = (
        required_def_substr is not None and required_def_substr not in indexdef
    )
    if is_invalid or stale_shape:
        await conn.execute(sql.SQL("DROP INDEX CONCURRENTLY IF EXISTS {}").format(name))
        return True
    return False


def create_index(statement: str, table: str, *, partitioned: bool) -> str:
    """A migration's ``CREATE INDEX`` for somebody to run by hand on ``table``, on one line.

    Postgres has no ``CONCURRENTLY`` for a partitioned table. The table it replaced may
    still be there with an index of that name, which ``IF NOT EXISTS`` would take for it.
    """
    create = (
        "CREATE INDEX" if partitioned else "CREATE INDEX CONCURRENTLY IF NOT EXISTS"
    )
    return re.sub(
        r"^CREATE INDEX (?:CONCURRENTLY )?IF NOT EXISTS (\w+) ON \w+",
        lambda m: f"{create} {m[1]} ON {table}",
        " ".join(statement.split()),
    )


async def _build_our_index(
    conn: AsyncConnection[Any], version: int, index: str, *, schema: str | None
) -> None:
    """Apply our migration ``version``, which builds ``index`` on ``checkpoints``."""
    required = _OPC_INDEX_REQUIRED_DEF.get(version, "")
    try:
        await _drop_if_invalid(conn, index, schema=schema, required_def_substr=required)
        await _apply(conn, OPC_MIGRATIONS[version], schema=schema, concurrent=True)
    except FeatureNotSupported as exc:
        # The adopter has partitioned the table. CONCURRENTLY fails on one, also when the
        # index is there.
        async with conn.cursor(row_factory=tuple_row) as cur:
            await cur.execute(
                """SELECT quote_ident(n.nspname), (
                       SELECT x.indisvalid AND strpos(pg_get_indexdef(i.oid), %s) > 0
                       FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
                       WHERE x.indrelid = c.oid AND i.relname = %s)
                   FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE c.oid = to_regclass('checkpoints') AND c.relkind = 'p'""",
                (required, index),
            )
            row = await cur.fetchone()
        if row is None:
            raise  # the index is there, on another table that is partitioned
        home, built = row
        if built:
            return
        create = create_index(
            OPC_MIGRATIONS[version], f"{home}.checkpoints", partitioned=True
        )
        if built is False:  # it has other columns, or a partition lacks it
            create = f"DROP INDEX {home}.{index}; {create}"
        msg = (
            f"setup() cannot build the index {index}: the table checkpoints is "
            "partitioned, and Postgres has no CREATE INDEX CONCURRENTLY for that. A plain "
            "one blocks writes to the table while it runs. Run it at a quiet moment, then "
            f"call setup() again: {create}"
        )
        raise MigrationError(msg) from exc


async def _create_schema(conn: AsyncConnection[Any], schema: str) -> None:
    """Create ``schema`` if it is missing. Looked up first: ``IF NOT EXISTS`` needs ``CREATE``
    on the database also for a schema that is there."""
    async with conn.cursor(row_factory=tuple_row) as cur:
        await cur.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,))
        if await cur.fetchone() is not None:
            return
        try:
            await cur.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
            )
        except InsufficientPrivilege as exc:
            msg = (
                f"the schema {schema!r} does not exist, and this role may not create it: "
                "it has no CREATE privilege on the database. Create the schema first, "
                "owned by this role, or run setup() with a role that may"
            )
            raise MigrationError(msg) from exc


async def migrate(conn: AsyncConnection[Any]) -> None:
    """Apply upstream's migrations past its recorded head, as its ``setup()`` does, then ours.

    The saver's ``setup()`` calls it. It holds an advisory lock while it applies, so
    concurrent ``setup()`` calls of this saver run one at a time, and it retries a pass
    that collides with upstream's ``setup()`` or finds a table locked. It applies them in
    the schema that holds the tables the ``search_path`` finds, its first schema when it
    finds none. It raises ``MigrationError`` when a ledger is ahead of this saver, when the
    tables a migration needs are in several schemas, or when the lock wait or the retries
    pass ``_LOCK_WAIT_S``.

    On a connection for one schema (``_schema.in_schema``) only that schema's tables count,
    whatever the ``search_path``, and it is created when it is missing.

    ``conn`` must be in autocommit: ``CREATE INDEX CONCURRENTLY`` cannot run in a
    transaction block.
    """
    # psycopg returns text as bytes then: no name read here would match, nor any read later
    if conn.info.parameter_status("client_encoding") == "SQL_ASCII":
        msg = (
            "the connection's client_encoding is SQL_ASCII, the default on a database "
            "of that encoding, which this saver cannot use. Add client_encoding=utf8 to "
            "the connection string, everywhere the application connects. Such a database "
            "still refuses non-ASCII text in checkpoints' JSON; a UTF8 database does not."
        )
        raise MigrationError(msg)
    # 1. Current already: return before any DDL or lock, so a role without CREATE on the
    #    schema can call setup() at boot. A missing ledger falls through to create it, and
    #    another database's ledger is a missing one.
    found = await _find(conn)
    upstream_head = await _recorded_head(conn, "checkpoint_migrations")
    ledger = found.get("opc_migrations")
    opc_head = (
        None
        if ledger is not None and _is_neighbours(ledger, _homes(found))
        else await _recorded_head(conn, "opc_migrations")
    )
    _refuse_newer(upstream_head, opc_head)
    if (upstream_head, opc_head) == (HEAD, OPC_HEAD):
        return
    # 2. Take the lock. Polled, not pg_advisory_lock: a session blocked in that statement
    #    holds an open transaction, and CREATE INDEX CONCURRENTLY waits for it, so the
    #    holder and the waiters deadlock.
    deadline = time.monotonic() + _LOCK_WAIT_S
    # Inside the try: a cancellation landing once the server granted the lock or cleared
    # a timeout must still clean up, or the pooled connection keeps it. Unlocking a lock
    # not held only returns false.
    exiting_normally = False
    got_lock = False
    prev_timeouts: dict[str, str] = {}
    try:
        async with conn.cursor(row_factory=tuple_row) as cur:
            # Clear them for the pass, so that none preempts _SET_DDL_LOCK_TIMEOUT's retry
            # loop either (ADR-0046, ADR-0055). Restored via set_config, not RESET, which
            # would lose one installed by a pool's configure callback.
            await cur.execute(
                "SELECT name, current_setting(name, true) FROM unnest(%s::text[]) AS name",
                (_CLEARED_TIMEOUTS,),
            )
            prev_timeouts = {
                name: value
                for name, value in await cur.fetchall()
                if value not in (None, "0")
            }
            for name in prev_timeouts:
                await cur.execute("SELECT set_config(%s, '0', false)", (name,))
            while True:
                await cur.execute("SELECT pg_try_advisory_lock(%s)", (_LOCK_KEY,))
                got_lock = await cur.fetchone() == (True,)
                if got_lock:
                    break
                if time.monotonic() >= deadline:
                    msg = (
                        f"setup() waited {_LOCK_WAIT_S:.0f}s for the migration lock "
                        f"(advisory lock {_LOCK_KEY}) and another session still holds "
                        "it: another setup() is running, or a session holding it is "
                        "stuck. pg_locks lists the holder (locktype advisory, objid "
                        f"{_LOCK_KEY})."
                    )
                    raise MigrationError(msg)
                await asyncio.sleep(_LOCK_POLL_S)
        # 3. Apply, in passes retried until the deadline: our lock does not exclude
        #    upstream's setup(), whose IF NOT EXISTS is not race-safe and whose ledger
        #    INSERT is not idempotent; our CREATE INDEX CONCURRENTLY beside its own can
        #    also deadlock. Retrying until the deadline converges, since upstream's setup()
        #    ends; each pass re-reads the heads before applying.
        unfinished: set[int] = set()  # index builds started here, not yet seen valid
        while True:
            try:
                # 3a. Create both ledgers if missing, then read their heads. The schema is
                #     looked up under the lock, as a setup() we waited for may have made
                #     the tables; once a table is in it, the path finds that one first.
                only_schema = _schema_of(conn)
                if only_schema is not None:
                    await _create_schema(conn, only_schema)
                schema = _schema_to_name(await _find(conn)) or only_schema
                await _apply(conn, MIGRATIONS[0], schema=schema)
                await _apply(conn, OPC_MIGRATIONS[0], schema=schema)
                upstream_head, opc_head = await _required_heads(conn)
                # 3b. Upstream's versions past its head, each recorded after it runs. Also
                #     an index build of ours that died in an earlier pass: upstream's setup()
                #     may have kept the invalid index it left, and recorded the version.
                ahead = range(upstream_head + 1, len(MIGRATIONS))
                for version in sorted(unfinished.union(ahead)):
                    index = _CONCURRENT_INDEXES.get(version)
                    if index is not None:
                        unfinished.add(version)
                    while True:
                        await _apply(
                            conn,
                            MIGRATIONS[version],
                            schema=schema,
                            concurrent=index is not None,
                        )
                        # After the build, not before: it waits for a build of upstream's,
                        # and IF NOT EXISTS keeps what that one leaves when it dies.
                        if index is None or not await _drop_if_invalid(
                            conn, index, schema=schema
                        ):
                            break
                    unfinished.discard(version)
                    if version > upstream_head:
                        await _apply(
                            conn,
                            "INSERT INTO checkpoint_migrations (v) VALUES (%s)",
                            (version,),
                            schema=schema,
                        )
                # 3c. Ours, after upstream's: the side table's keys reference
                #     checkpoint_blobs.
                for version in range(opc_head + 1, len(OPC_MIGRATIONS)):
                    index = _OPC_CONCURRENT_INDEXES.get(version)
                    if index is not None:
                        await _build_our_index(conn, version, index, schema=schema)
                    else:
                        await _apply(conn, OPC_MIGRATIONS[version], schema=schema)
                    await _apply(
                        conn,
                        "INSERT INTO opc_migrations (v) VALUES (%s)",
                        (version,),
                        schema=schema,
                    )
                break
            except LockNotAvailable as exc:
                if time.monotonic() >= deadline:
                    msg = (
                        f"setup() could not lock a table within its {_LOCK_WAIT_S:.0f}s "
                        "deadline (lock wait included): an open transaction that read or "
                        "wrote the table holds it. pg_stat_activity lists it (state "
                        "'idle in transaction', oldest xact_start). Calling setup() "
                        "again completes it once that transaction has ended."
                    )
                    raise MigrationError(msg) from exc
                _log.warning(
                    "setup() could not acquire a table lock within 1s; retrying in %.0fs (%.0fs remaining before MigrationError)",
                    _LOCK_BUSY_PAUSE_S,
                    max(0.0, deadline - time.monotonic()),
                )
                await asyncio.sleep(_LOCK_BUSY_PAUSE_S)
            except _RACE_ERRORS as exc:
                if time.monotonic() >= deadline:
                    msg = (
                        "setup() was still colliding with another process creating "
                        "the same schema, most likely upstream's setup() running at "
                        f"the same moment, when its {_LOCK_WAIT_S:.0f}s deadline (lock "
                        "wait included) ran out. Calling setup() again completes it "
                        "once that process has finished."
                    )
                    raise MigrationError(msg) from exc
                await asyncio.sleep(_LOCK_POLL_S)
        exiting_normally = True
    finally:
        if not conn.closed:
            try:
                # Unlock while the timeouts are still 0 so a short caller timeout
                # cannot cancel the unlock before restoring the session settings.
                async with conn.cursor(row_factory=tuple_row) as unlock:
                    await unlock.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_KEY,))
                    released = await unlock.fetchone() == (True,)
                if got_lock and not released:
                    msg = (
                        "setup() took the migration lock (advisory lock %s) "
                        "but the unlock reached a server connection that does not hold "
                        "it: a transaction-mode pooler such as PgBouncer sent the two "
                        "statements to different server connections. The lock stays "
                        "held until the pooler closes the one that took it, and a later "
                        "setup() that has migrations to apply waits for it. Run setup() "
                        "on a direct connection (docs/adoption.md, 'Behind a connection "
                        "pooler')."
                    )
                    _log.warning(msg, _LOCK_KEY)
                for name, value in prev_timeouts.items():
                    await conn.execute(
                        "SELECT set_config(%s, %s, false)", (name, value)
                    )
            except BaseException:
                # Kill the libpq session directly so a pooled connection can never carry a
                # leaked advisory lock or cleared timeout back into the pool
                # (even with close_returns=True).
                conn.pgconn.finish()
                if exiting_normally:
                    raise


_SCRIPT_HEADER: Final = f"""\
-- What setup() of open-postgres-checkpointer {__version__} runs on an empty database.
-- Run each statement on its own, not in a transaction block: CREATE INDEX CONCURRENTLY
-- cannot run in one. Stop at the first error, or a failed version is recorded as applied:
--     psql -X -v ON_ERROR_STOP=1 -f <this file>
-- Run it alone, not beside setup() or a second copy of this script.
-- The tables go to the first schema of the search_path. When to call setup() instead:
-- https://davidallada.github.io/open-postgres-checkpointer/adoption/#applying-the-sql-yourself

"""


def _ledger_row(ledger: str, version: int) -> str:
    return f"INSERT INTO {ledger} (v) VALUES ({version}) ON CONFLICT (v) DO NOTHING"  # noqa: S608 -- our names and numbers


def setup_script() -> str:
    """The statements :func:`migrate` sends an empty database, as a script for somebody to
    run. Each version is followed by its ledger row. A ``;`` before a blank line ends each
    statement, and is nowhere else, so a tool can split the script there.

    Unlike :func:`migrate`, which reads the heads first, the script is run blind, so a
    ledger row that is there already must not fail.
    """
    ledgers = (
        ("checkpoint_migrations", MIGRATIONS),
        ("opc_migrations", OPC_MIGRATIONS),
    )
    return _SCRIPT_HEADER + "\n".join(
        f"{migration.strip().removesuffix(';')};\n\n{_ledger_row(ledger, version)};\n"
        for ledger, migrations in ledgers
        for version, migration in enumerate(migrations)
    )


async def check_head(conn: AsyncConnection[Any]) -> None:
    """Refuse a database whose recorded heads are not exactly HEAD and OPC_HEAD.

    The saver calls it on its first connection, and ``rehydrate`` before it starts. It
    only reads the two ledgers and raises ``MigrationError`` when one is missing, behind
    or ahead; ``setup()`` (``migrate``) fixes a missing or behind one.
    """
    upstream_head, opc_head = await _required_heads(conn)
    if upstream_head < HEAD or opc_head < OPC_HEAD:
        msg = (
            f"checkpoint_migrations records {_label(upstream_head)} (this saver's head is {HEAD}) "
            f"and opc_migrations records {_label(opc_head)} (head {OPC_HEAD}): the database is "
            "behind. Call the saver's setup() once to apply the remaining migrations."
        )
        raise MigrationError(msg)


#: Earliest upstream migration version that has checkpoints, checkpoint_blobs and
#: checkpoint_writes.
_MIN_CALIBRATE_UPSTREAM_HEAD: Final = 3


async def check_calibrate_schema(conn: AsyncConnection[Any]) -> bool:
    """Verify upstream checkpoint tables exist for read-only calibration and report whether
    ``opc_blob_patch`` is present (i.e. an OPC-migrated database).

    Works on both upstream ``langgraph-checkpoint-postgres`` databases (no ``opc_migrations``
    table) and OPC databases. Raises ``MigrationError`` when ``checkpoint_migrations`` is
    missing, too old to hold the checkpoint tables, or ahead of ``HEAD`` / ``OPC_HEAD``.
    """
    upstream_head = await _recorded_head(conn, "checkpoint_migrations")
    if upstream_head is None:
        msg = (
            "checkpoint_migrations does not exist: no LangGraph checkpoint tables "
            f"were found in {_place(conn)}."
        )
        raise MigrationError(msg)
    opc_head = await _recorded_head(conn, "opc_migrations")
    _refuse_newer(upstream_head, opc_head)
    if upstream_head < _MIN_CALIBRATE_UPSTREAM_HEAD:
        msg = (
            f"checkpoint_migrations records {_label(upstream_head)}, which is missing the checkpoint "
            "tables needed for calibration (migrations 0-3). Run setup() first."
        )
        raise MigrationError(msg)
    return opc_head is not None and opc_head >= 1
