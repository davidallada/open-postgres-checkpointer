"""Whether a database is ready for this version, read without changing it."""

from __future__ import annotations

import re
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, NamedTuple

from psycopg.rows import dict_row

from open_postgres_checkpointer import _connection, _migrations, _schema
from open_postgres_checkpointer._twins import run_twin

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        Collection,
        Iterator,
        Mapping,
        Sequence,
    )
    from datetime import datetime

    from psycopg import AsyncConnection
    from psycopg.rows import DictRow

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

_Ledger = Literal["checkpoint_migrations", "opc_migrations"]


class _Expected(NamedTuple):
    """What one migration version creates."""

    ledger: _Ledger
    version: int
    kind: str  # "TABLE", "SEQUENCE" or "INDEX"
    name: str
    table: str | None  # an index's
    statement: str  # on one line


def _expected() -> Iterator[_Expected]:
    created = re.compile(
        r"CREATE (TABLE|SEQUENCE|INDEX) (?:CONCURRENTLY )?IF NOT EXISTS\s+(\w+)(?:\s+ON\s+(\w+))?"
    )
    ledgers: tuple[tuple[_Ledger, tuple[LiteralString, ...]], ...] = (
        ("checkpoint_migrations", _migrations.MIGRATIONS),
        ("opc_migrations", _migrations.OPC_MIGRATIONS),
    )
    for ledger, migrations in ledgers:
        for version, statement in enumerate(migrations):
            if match := created.search(statement):
                one_line = " ".join(statement.split()).rstrip(";")
                yield _Expected(ledger, version, match[1], match[2], match[3], one_line)


def _foreign_keys(create_table: str) -> Iterator[tuple[str, str]]:
    """Each foreign key in a migration's ``CREATE TABLE``: its columns, and the whole key as
    ``pg_get_constraintdef`` writes one that is validated and points at the table the
    ``search_path`` finds."""
    for columns, target, target_columns, options in re.findall(
        r"FOREIGN KEY \(([^)]*)\) REFERENCES (\w+)(?: \(([^)]*)\))?([^,)]*)",
        create_table,
    ):
        # a target without columns means its primary key, which has the same names here
        key = (
            f"FOREIGN KEY ({columns}) REFERENCES {target}({target_columns or columns})"
        )
        yield columns, f"{key} {options.strip()}"


_EXPECTED: Final = tuple(_expected())
_TABLES: Final = [e.name for e in _EXPECTED if e.kind == "TABLE"]
_SEQUENCES: Final = frozenset(e.name for e in _EXPECTED if e.kind == "SEQUENCE")
# The tables whose size grows with the threads. The others hold a handful of rows, too few
# for autovacuum ever to analyze them.
_THREAD_TABLES: Final = frozenset(
    {
        "checkpoints",
        "checkpoint_blobs",
        "checkpoint_writes",
        "opc_blob_patch",
        "opc_thread_head",
    }
)

# What saving and loading need of a role, and no more: DELETE is for deletes alone. SELECT on
# `opc_patching_off` and the ledgers is not listed, because reading a status needs it too.
_NEEDED_PRIVILEGES: Final = {
    "checkpoints": ("SELECT", "INSERT", "UPDATE"),
    "checkpoint_blobs": ("SELECT", "INSERT"),
    "checkpoint_writes": ("SELECT", "INSERT", "UPDATE"),
    "opc_blob_patch": ("SELECT", "INSERT"),
    "opc_thread_head": ("SELECT", "INSERT", "UPDATE"),
    "opc_head_seq": ("USAGE",),
}

# to_regclass resolves a name as the saver's own statements do: through the connection's
# search_path, or in the saver's schema. pg_stats shows a role only the tables it can SELECT
# from, and none whose row security applies to it, so for those "no row" is no answer: NULL.
#
# A table without rows can have pages: those of deleted rows, until VACUUM truncates them. One
# that VACUUM or ANALYZE found empty (``reltuples`` 0) may have rows again once it has grown.
#
# A partitioned table holds nothing itself: its rows and sizes are its partitions'. Autovacuum
# analyzes only those, so no statistics of its own are asked for.
_RELATIONS_SQL: Final[LiteralString] = """
SELECT r.name, n.nspname AS schema, format('%%I.%%I', n.nspname, c.relname) AS qualified,
       c.relkind = 'p' AS partitioned,
       t.estimated_rows,
       CASE WHEN NOT pg_is_in_recovery() THEN t.dead_rows END AS dead_rows,
       pg_relation_size(c.oid) > CASE WHEN c.reltuples = 0
           THEN c.relpages * current_setting('block_size')::bigint ELSE 0 END AS may_have_rows,
       t.table_bytes, t.index_bytes, t.toast_bytes,
       CASE WHEN EXISTS (SELECT 1 FROM pg_stats s
                         WHERE s.schemaname = n.nspname AND s.tablename = c.relname)
            THEN true
            WHEN has_table_privilege(c.oid, 'SELECT') AND NOT row_security_active(c.oid)
            THEN false END AS has_statistics
FROM unnest(%(names)s::text[]) AS r(name)
JOIN pg_class c ON c.oid = to_regclass(r.name)
JOIN pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL (
    SELECT CASE WHEN min(p.reltuples) >= 0 THEN sum(p.reltuples)::bigint END AS estimated_rows,
           coalesce(sum(pg_stat_get_dead_tuples(p.oid)), 0)::bigint AS dead_rows,
           coalesce(sum(pg_table_size(p.oid) - toast.bytes), 0)::bigint AS table_bytes,
           coalesce(sum(pg_indexes_size(p.oid)), 0)::bigint AS index_bytes,
           coalesce(sum(toast.bytes), 0)::bigint AS toast_bytes
    FROM (SELECT c.oid AS relid UNION SELECT relid FROM pg_partition_tree(c.oid)) part
    JOIN pg_class p ON p.oid = part.relid AND p.relkind <> 'p'
    CROSS JOIN LATERAL (
        SELECT CASE WHEN p.reltoastrelid = 0 THEN 0
                    ELSE pg_total_relation_size(p.reltoastrelid) END AS bytes
    ) toast
) t
"""

# A role that may write none of the tables only reads: nothing is missing for that.
_MISSING_PRIVILEGES_SQL: Final[LiteralString] = """
WITH needed AS (
    SELECT n.name, n.privilege, n.position,
           format('%%I.%%I', s.nspname, c.relname) AS qualified,
           CASE WHEN c.relkind = 'S' THEN has_sequence_privilege(c.oid, 'USAGE, UPDATE')
                ELSE has_table_privilege(c.oid, n.privilege) END AS granted
    FROM unnest(%(names)s::text[], %(privileges)s::text[])
         WITH ORDINALITY AS n(name, privilege, position)
    JOIN pg_class c ON c.oid = to_regclass(n.name)
    JOIN pg_namespace s ON s.oid = c.relnamespace
)
SELECT name, qualified, string_agg(privilege, ', ' ORDER BY position) AS privileges,
       quote_ident(current_user) AS role
FROM needed
WHERE NOT granted
  AND EXISTS (SELECT FROM needed WHERE granted AND privilege IN ('INSERT', 'UPDATE'))
GROUP BY name, qualified
ORDER BY min(position)
"""

_INDEXES_SQL: Final[LiteralString] = """
SELECT r.name AS table_name, c.relname AS name, x.indisprimary AS is_primary,
       x.indisvalid AS valid, format('%%I.%%I', n.nspname, c.relname) AS qualified
FROM unnest(%(names)s::text[]) AS r(name)
JOIN pg_index x ON x.indrelid = to_regclass(r.name)
JOIN pg_class c ON c.oid = x.indexrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
ORDER BY r.name, c.relname
"""

_FOREIGN_KEYS_SQL: Final[LiteralString] = """
SELECT r.name AS table_name, format('%%I', k.conname) AS quoted_name,
       pg_get_constraintdef(k.oid) AS definition
FROM unnest(%(names)s::text[]) AS r(name)
JOIN pg_constraint k ON k.conrelid = to_regclass(r.name) AND k.contype = 'f'
ORDER BY r.name, k.conname
"""


@dataclass(frozen=True, slots=True)
class StatusFinding:
    """One thing [`aget_status`][open_postgres_checkpointer.ext.aget_status] found."""

    code: Literal[
        "ledger_missing",
        "ledger_behind",
        "ledger_ahead",
        "relation_missing",
        "index_missing",
        "index_invalid",
        "foreign_key_missing",
        "privilege_missing",
        "patching_off",
        "no_statistics",
    ]
    """What was found; stable, for programs to match on."""
    name: str
    """The ledger, table, sequence or index it is about; for a foreign key, its table."""
    message: str
    """What it means and what to do, for people; its wording may change."""


@dataclass(frozen=True, slots=True)
class TableStatus:
    """One table's size and upkeep, from Postgres's catalogs."""

    name: str
    schema: str
    """The saver's `schema`, or the one the connection's `search_path` finds it in."""
    estimated_rows: int | None
    """The planner's estimate, `None` until the first `VACUUM` or `ANALYZE`."""
    dead_rows: int | None
    """Rows waiting for `VACUUM`, as this server counts them; `None` on a standby, which
    does not know the primary's count."""
    table_bytes: int
    """The rows, without what is in TOAST."""
    index_bytes: int
    toast_bytes: int
    """Values Postgres moved out of the rows, with TOAST's own index."""
    has_statistics: bool | None
    """Whether the planner has column statistics; `None` when the role may not see them.
    An empty table has none."""


@dataclass(frozen=True, slots=True)
class DatabaseStatus:
    """What [`aget_status`][open_postgres_checkpointer.ext.aget_status] read."""

    checkpoint_migrations: int | None
    """The version upstream's ledger records: `-1` when it is empty, `None` when there is
    no ledger."""
    checkpoint_migrations_head: int
    """The version this release needs there."""
    opc_migrations: int | None
    """The version this package's ledger records, in the same way."""
    opc_migrations_head: int
    """The version this release needs there."""
    in_recovery: bool
    """Whether the server is a standby."""
    patching_off_since: datetime | None
    """When `rehydrate` turned patching off; `None` when it is on."""
    tables: tuple[TableStatus, ...]
    """The upstream and `opc_*` tables that exist."""
    failures: tuple[StatusFinding, ...]
    """What keeps the database from being ready for this release."""
    notes: tuple[StatusFinding, ...]
    """What an operator may want to act on; the saver works all the same."""

    @property
    def ok(self) -> bool:
        """Whether there are no `failures`."""
        return not self.failures

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary, with `ok` first."""
        since = self.patching_off_since
        return {
            "ok": self.ok,
            **asdict(self),
            "patching_off_since": None if since is None else since.isoformat(),
        }


def _ledger_finding(
    ledger: str, version: int | None, head: int, schema: str | None
) -> StatusFinding:
    if version is None:
        where = "" if schema is None else f" in the schema {schema!r}"
        return StatusFinding(
            "ledger_missing", ledger, f"{ledger} does not exist{where}: run setup()"
        )
    if version > head:
        return StatusFinding(
            "ledger_ahead",
            ledger,
            f"{ledger} records version {version}, but this release knows versions only "
            + f"up to {head}: upgrade open-postgres-checkpointer",
        )
    recorded = "no version" if version < 0 else f"version {version}"
    return StatusFinding(
        "ledger_behind",
        ledger,
        f"{ledger} records {recorded}, but this release needs {head}: run setup()",
    )


def _object_findings(
    recorded: Mapping[_Ledger, int],
    existing: Mapping[str, str],
    partitioned: Collection[str],
    indexes: Sequence[DictRow],
    foreign_keys: Sequence[DictRow],
) -> Iterator[tuple[bool, StatusFinding]]:
    """What is missing or invalid, and whether that is a failure.

    Only what a recorded version made can be missing: ``setup()`` makes the rest.
    ``existing`` maps each table and sequence found to its name with the schema, and
    ``partitioned`` names the tables on which Postgres refuses ``CONCURRENTLY``.
    """
    by_name = {(i["table_name"], i["name"]): i for i in indexes}
    with_primary_key = {i["table_name"] for i in indexes if i["is_primary"]}
    for e in _EXPECTED:
        if e.version > recorded[e.ledger]:
            continue
        not_rebuilt = f"but {e.ledger} records it as made, so setup() will not make it"
        if e.kind != "INDEX":
            if e.name not in existing:
                yield (
                    True,
                    StatusFinding(
                        "relation_missing",
                        e.name,
                        f"{e.kind.lower()} {e.name} is missing, {not_rebuilt}: restore "
                        + "it from a backup",
                    ),
                )
                continue
            if e.kind == "TABLE" and e.name not in with_primary_key:
                yield (
                    True,
                    StatusFinding(
                        "index_missing", e.name, f"table {e.name} has no primary key"
                    ),
                )
            present = [k for k in foreign_keys if k["table_name"] == e.name]
            for columns, key in _foreign_keys(e.statement):
                if key not in {k["definition"] for k in present}:
                    yield (
                        True,
                        _foreign_key_finding(e.name, columns, key, present, existing),
                    )
        elif (
            e.table is not None
            and e.table in existing
            and (e.table, e.name) not in by_name
        ):
            split = e.table in partitioned
            create = _migrations.create_index(
                e.statement, existing[e.table], partitioned=split
            )
            blocks = ". Building it blocks writes to the partitioned table"
            yield (
                _is_needed(e),
                StatusFinding(
                    "index_missing",
                    e.name,
                    f"index {e.name} is missing, {not_rebuilt}{blocks if split else ''}"
                    + f": run {create}",
                ),
            )

    expected = {(e.table, e.name): e for e in _EXPECTED if e.kind == "INDEX"}
    for key, index in by_name.items():
        if index["valid"]:
            continue
        e = expected.get(key)
        if e is None:
            advice = (
                "nothing reads it and every write maintains it. Unless a build is still "
                + f"running, run DROP INDEX CONCURRENTLY {index['qualified']}"
            )
        elif e.version > recorded[e.ledger]:
            continue  # setup() rebuilds it, and the ledger finding says to run that
        elif key[0] in partitioned:
            advice = (
                "the table is partitioned, and not every partition has its index attached "
                + "to this one. Build the missing ones and run ALTER INDEX "
                + f"{index['qualified']} ATTACH PARTITION for each"
            )
        else:
            advice = f"run REINDEX INDEX CONCURRENTLY {index['qualified']}"
        yield (
            e is not None and _is_needed(e),
            StatusFinding(
                "index_invalid",
                index["name"],
                f"index {index['name']} on {key[0]} is invalid: {advice}",
            ),
        )


def _foreign_key_finding(
    table: str,
    columns: str,
    key: str,
    present: Sequence[DictRow],
    existing: Mapping[str, str],
) -> StatusFinding:
    # one on the same columns that differs, such as one not validated or not deferred
    drops = "".join(
        f"DROP CONSTRAINT {k['quoted_name']}, "
        for k in present
        if k["definition"].startswith(f"FOREIGN KEY ({columns}) ")
    )
    qualified = re.sub(r"(?<= REFERENCES )\w+", lambda m: existing.get(m[0], m[0]), key)
    return StatusFinding(
        "foreign_key_missing",
        table,
        f"table {table} {'has another key than' if drops else 'lacks'} {key}, so deletes can "
        + "fail or leave rows behind, and a patch can lose its base (if Postgres refuses the "
        + "repair, see docs/adoption.md, 'Repairing after the foreign keys were lost'): run "
        + f"ALTER TABLE {existing[table]} {drops}ADD {qualified}",
    )


def _is_needed(index: _Expected) -> bool:
    # upstream's three are on thread_id alone, which each table's primary key starts with
    return index.ledger == "opc_migrations"


@asynccontextmanager
async def _finding_tables(
    conn: AsyncConnection[Any], schema: str | None
) -> AsyncGenerator[None]:
    """With ``schema``, a transaction whose ``search_path`` is that schema:
    ``pg_get_constraintdef`` names a key's target alone only if the path finds it."""
    if schema is None:
        yield
        return
    async with conn.transaction():
        await conn.execute(_migrations.SET_LOCAL_SCHEMA, (schema,))
        yield


async def aget_status(saver: AsyncOpenPostgresCheckpointer) -> DatabaseStatus:
    """Read whether the saver's database is ready for this release, and what it holds.

    It changes nothing and scans no table that holds threads: it reads the two migration
    ledgers, the row `rehydrate` leaves when it turns patching off, and Postgres's
    catalogs. It answers where the saver itself refuses to run: on an empty database, on
    one only `langgraph-checkpoint-postgres` set up, and on one that is behind or ahead.
    It also answers on a hot standby
    ([ADR-0057](adr/0057-database-status.md)).

    The role needs `SELECT` on `checkpoint_migrations`, `opc_migrations` and
    `opc_patching_off` where they exist. Without it on the other tables, their
    `has_statistics` is `None`. A role that may write some of the tables but lacks a privilege
    that saving and loading need is a failure; one that may write none of them only reads
    ([ADR-0088](adr/0088-status-checks-what-a-save-needs.md)).

    Args:
        saver: Checkpointer whose database to read.

    Raises:
        PoolConfigError: The pool's connections are not in autocommit mode.
    """
    saver._check_open()  # pyright: ignore[reportPrivateUsage]
    names = [e.name for e in _EXPECTED if e.kind != "INDEX"]
    # Not saver._connection: it refuses a database that is behind.
    async with saver.pool.connection() as conn:
        _connection.require_autocommit(conn)
        conn = _schema.in_schema(conn, saver.schema)
        # The ledgers first: a setup() running meanwhile records a version only after it
        # made the version's objects, so none of them then looks missing.
        upstream = await _migrations._recorded_head(conn, "checkpoint_migrations")  # pyright: ignore[reportPrivateUsage]
        opc = await _migrations._recorded_head(conn, "opc_migrations")  # pyright: ignore[reportPrivateUsage]
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute("SELECT pg_is_in_recovery() AS in_recovery")
            in_recovery = (await cur.fetchall())[0]["in_recovery"]
            await cur.execute(_RELATIONS_SQL, {"names": names})
            relations = {row["name"]: row for row in await cur.fetchall()}
            await cur.execute(_INDEXES_SQL, {"names": _TABLES})
            indexes = await cur.fetchall()
            async with _finding_tables(conn, saver.schema):
                await cur.execute(_FOREIGN_KEYS_SQL, {"names": _TABLES})
            foreign_keys = await cur.fetchall()
            needed = [(n, p) for n, ps in _NEEDED_PRIVILEGES.items() for p in ps]
            await cur.execute(
                _MISSING_PRIVILEGES_SQL,
                {
                    "names": [name for name, _ in needed],
                    "privileges": [privilege for _, privilege in needed],
                },
            )
            missing_privileges = await cur.fetchall()
            switch: list[DictRow] = []
            if "opc_patching_off" in relations:
                await cur.execute("SELECT since FROM opc_patching_off")
                switch = await cur.fetchall()

    failures: list[StatusFinding] = []
    notes: list[StatusFinding] = []
    recorded: dict[_Ledger, int] = {}
    ledgers: tuple[tuple[_Ledger, int | None, int], ...] = (
        ("checkpoint_migrations", upstream, _migrations.HEAD),
        ("opc_migrations", opc, _migrations.OPC_HEAD),
    )
    for ledger, version, head in ledgers:
        if version != head:
            failures.append(_ledger_finding(ledger, version, head, saver.schema))
        # a newer release may have dropped what this one expects
        recorded[ledger] = -1 if version is None or version > head else version
    existing = {name: row["qualified"] for name, row in relations.items()}
    partitioned = {name for name, row in relations.items() if row["partitioned"]}
    for failed, finding in _object_findings(
        recorded, existing, partitioned, indexes, foreign_keys
    ):
        (failures if failed else notes).append(finding)
    failures += [
        StatusFinding(
            "privilege_missing",
            row["name"],
            f"role {row['role']} lacks {row['privileges']} on {row['name']}, so saving or "
            + f"loading fails: as its owner, run GRANT {row['privileges']} ON "
            + ("SEQUENCE " if row["name"] in _SEQUENCES else "")
            + f"{row['qualified']} TO {row['role']}"
            + (" on the primary" if in_recovery else ""),
        )
        for row in missing_privileges
    ]

    since = switch[0]["since"] if switch else None
    if since is not None:
        notes.append(
            StatusFinding(
                "patching_off",
                "opc_patching_off",
                f"rehydrate turned patching off at {since.isoformat()}: savers write only "
                + "plain upstream rows",
            )
        )
    notes += [
        StatusFinding(
            "no_statistics",
            name,
            f"{name} has no planner statistics, so a read may pick a slow plan until "
            + f"autovacuum analyzes it: run ANALYZE {row['qualified']}"
            + (" on the primary" if in_recovery else ""),
        )
        for name, row in relations.items()
        if name in _THREAD_TABLES
        and row["may_have_rows"]
        and row["has_statistics"] is False
    ]
    return DatabaseStatus(
        checkpoint_migrations=upstream,
        checkpoint_migrations_head=_migrations.HEAD,
        opc_migrations=opc,
        opc_migrations_head=_migrations.OPC_HEAD,
        in_recovery=in_recovery,
        patching_off_since=since,
        tables=tuple(
            TableStatus(
                name=name,
                schema=row["schema"],
                estimated_rows=row["estimated_rows"],
                dead_rows=row["dead_rows"],
                table_bytes=row["table_bytes"],
                index_bytes=row["index_bytes"],
                toast_bytes=row["toast_bytes"],
                has_statistics=row["has_statistics"],
            )
            for name in _TABLES
            if (row := relations.get(name)) is not None
        ),
        failures=tuple(failures),
        notes=tuple(notes),
    )


def get_status(saver: OpenPostgresCheckpointer) -> DatabaseStatus:
    """[`aget_status`][open_postgres_checkpointer.ext.aget_status] for the sync saver."""
    return run_twin(saver, aget_status)
