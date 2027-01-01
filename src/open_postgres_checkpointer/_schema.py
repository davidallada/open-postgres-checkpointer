"""The ``schema=`` setting: statements that name the saver's tables with their schema.

The statements of this package name the tables alone, and Postgres looks them up on the
session's ``search_path``. Behind PgBouncer in transaction mode a session is not the client's
own, so savers for several schemas cannot share a pool that way. With ``schema=`` a call works
on its connection through :func:`in_schema`, whose cursors put the schema in front of each name
as they send a statement. The connection itself is never changed (ADR-0105).

Those cursors are psycopg's raw ones, which take ``$1`` for a parameter. psycopg's others parse
a statement of more than 4,096 bytes anew at every call, and a schema's name takes the longest
statement of a save past that (``_sql.shorten``).
"""

from __future__ import annotations

import re
from functools import lru_cache
from types import new_class
from typing import TYPE_CHECKING, Any, Final, NamedTuple, cast

from psycopg import AsyncCursor, AsyncRawCursor, AsyncRawServerCursor
from psycopg.types.array import ListBinaryDumper

from open_postgres_checkpointer._errors import PoolConfigError
from open_postgres_checkpointer._migrations import RELATIONS
from open_postgres_checkpointer._typing import override

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from psycopg import AsyncConnection
    from psycopg.sql import Composable

#: The most bytes of a name that Postgres keeps. It cuts a longer one short, and two tenants'
#: names could then be one schema.
_MAX_NAME_BYTES: Final = 63

# Where a statement gets the schema: before a name, and before one inside a string literal. No
# statement can hold a NUL of its own.
_HERE: Final = '\0"'
_IN_LITERAL: Final = "\0'"

_RELATION: Final = "|".join(RELATIONS)
# Everything a table's name can be part of is a token too: a comment, a string, another quoted
# name or a placeholder's name is none. Postgres looks a name up in the strings of `nextval` and
# `to_regclass`, and in a value cast to `regclass`. In capitals or in quotes, a table's name
# comes only from `calibrate`'s `thread_query`, which its caller writes. A schema can have the
# name of a table.
_TOKEN: Final = re.compile(
    rf"""(?P<comment>--[^\n]*|/\*.*?\*/)
    |(?P<lookup>nextval|to_regclass)\('(?P<looked_up>{_RELATION})'
    |to_regclass\((?P<column>\w+\.\w+)\)
    |(?P<schema>SCHEMA\ IF\ NOT\ EXISTS\ "(?:[^"]|"")*"|"(?:[^"]|"")*"(?=\."))
    |(?<![\w.$])(?P<relation>"(?:{_RELATION})"|(?i:{_RELATION})(?!\w))
    |(?P<quoted>'(?:[^']|'')*'|"(?:[^"]|"")*")
    |%(?:\((?P<key>\w+)\))?(?P<format>[sb])(?P<regclass>::regclass)?
    |(?P<percent>%%)""",
    re.VERBOSE | re.DOTALL,
)


class _Statement(NamedTuple):
    """A statement as :class:`_SchemaCursor` sends it, for every schema."""

    text: str
    keys: tuple[str | int, ...]
    """The caller's parameter that ``$1`` is, that ``$2`` is, and so on."""
    binary: frozenset[str | int]
    """The parameters written ``%b``."""

    def in_schema(self, name: str) -> str:
        """The text for one schema, whose ``name`` is as :func:`quoted` writes it."""
        prefix = f"{name}."
        text = self.text.replace(_HERE, prefix)
        return text.replace(_IN_LITERAL, prefix.replace("'", "''"))


@lru_cache(maxsize=256)
def _parsed(query: str, *, has_params: bool) -> _Statement:
    """``query`` with the places marked where a schema goes, and ``$1`` for its first parameter.
    Like psycopg, it reads a ``%`` as a placeholder only if parameters come with the query."""
    numbers: dict[str | int, int] = {}
    binary: set[str | int] = set()

    def replace(token: re.Match[str]) -> str:
        if token["relation"]:
            return _HERE + token[0]
        if token["looked_up"]:
            return f"{token['lookup']}('{_IN_LITERAL}{token['looked_up']}'"
        if token["column"]:
            return f"to_regclass('{_IN_LITERAL}' || {token['column']})"
        if not has_params or token["comment"]:
            return token[0]
        if token["schema"] or token["quoted"] or token["percent"]:
            return token[0].replace("%%", "%")
        key = token["key"] or len(numbers)
        number = f"${numbers.setdefault(key, len(numbers) + 1)}"
        if token["format"] == "b":
            binary.add(key)
        if token["regclass"]:
            return f"('{_IN_LITERAL}' || {number}::text)::regclass"
        return number

    return _Statement(_TOKEN.sub(replace, query), tuple(numbers), frozenset(binary))


class _BinaryList(list[Any]):
    """The value of a ``%b``: a raw cursor has no placeholder that asks for the binary form,
    and psycopg sends a list as text by itself."""


class _SchemaCursor(AsyncCursor[Any]):
    """What a cursor of :class:`_SchemaConnection` does beside its connection's own."""

    opc_schema: str  # as `quoted` writes it

    @override
    async def execute(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        query: str | Composable,
        params: Sequence[Any] | Mapping[str, Any] | None = None,
        **options: Any,
    ) -> Any:
        statement = _parsed(
            query if isinstance(query, str) else query.as_string(self),
            has_params=params is not None,
        )
        if params is not None:
            given = cast("Mapping[str | int, Any]", params)
            if statement.binary:
                self.adapters.register_dumper(_BinaryList, ListBinaryDumper)
            params = [
                _BinaryList(given[key]) if key in statement.binary else given[key]
                for key in statement.keys
            ]
        text = cast("Any", statement.in_schema(self.opc_schema))
        return await super().execute(text, params, **options)


@lru_cache(maxsize=128)
def _cursor_class(factory: type[Any], raw: type[Any]) -> type[Any]:
    """``factory``, which can be an application's own class, with :class:`_SchemaCursor`'s
    ``execute`` before its own."""
    # not `type()`: psycopg also takes a subscripted class, such as `AsyncCursor[Any]`
    return new_class("AsyncSchemaCursor", (_SchemaCursor, raw, factory))


class _SchemaConnection:
    """A connection whose cursors name the tables with a schema. The rest is the connection's.

    Not the connection's ``cursor_factory`` for as long as a call lasts: on a connection lent to
    two savers, the one that ends first would leave the other without its schema.
    """

    def __init__(self, conn: AsyncConnection[Any], schema: str) -> None:
        # for messages, and for `migrate`; no plain `schema`, here and on the cursors, which
        # an application's own class can have
        self.opc_schema = schema
        self._conn = conn
        self._quoted = quoted(schema)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)

    def cursor(self, *name: str, **options: Any) -> AsyncCursor[Any]:
        conn = self._conn
        # psycopg's own `cursor()` makes it. Nothing else runs before the two are set back.
        factories = conn.cursor_factory, conn.server_cursor_factory
        conn.cursor_factory = _cursor_class(factories[0], AsyncRawCursor)
        conn.server_cursor_factory = _cursor_class(factories[1], AsyncRawServerCursor)
        try:
            cur: AsyncCursor[Any] = conn.cursor(*name, **options)
        finally:
            conn.cursor_factory, conn.server_cursor_factory = factories
        if not isinstance(cur, _SchemaCursor):
            # it would look the tables up on the search_path: another tenant's
            msg = (
                f"schema= needs the cursors that {type(conn).__name__}.cursor() returns to "
                "be of the connection's cursor_factory, as psycopg's own are. Set that "
                "instead of making another cursor there"
            )
            raise PoolConfigError(msg)
        cur.opc_schema = self._quoted
        return cur

    async def execute(
        self, query: Any, params: Any = None, **options: Any
    ) -> AsyncCursor[Any]:
        return await self.cursor().execute(query, params, **options)


def quoted(schema: str) -> str:
    """``schema`` as SQL writes it. Refuses a name that no schema can have."""
    if not isinstance(cast("object", schema), str):
        msg = f"schema must be a str or None, not {type(schema).__name__}"
        raise TypeError(msg)
    if not schema or "\0" in schema or len(schema.encode()) > _MAX_NAME_BYTES:
        msg = (
            f"schema must be a name of 1 to {_MAX_NAME_BYTES} bytes, without a NUL "
            f"character; got {schema!r}"
        )
        raise ValueError(msg)
    return '"' + schema.replace('"', '""') + '"'


def in_schema(conn: AsyncConnection[Any], schema: str | None) -> AsyncConnection[Any]:
    """``conn`` for statements on the tables in ``schema``, or itself without one."""
    if schema is None:
        return conn
    return cast("AsyncConnection[Any]", _SchemaConnection(conn, schema))
