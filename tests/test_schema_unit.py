# pyright: reportPrivateUsage=false
"""The statements of a saver with ``schema=`` (``_schema``)."""

from __future__ import annotations

import ast
import importlib
import pkgutil
import re
from pathlib import Path
from typing import Any, cast

import pytest

import open_postgres_checkpointer
from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    _migrations,
    _schema,
    _sql,
)

_RELATION = "|".join(_migrations.RELATIONS)


def _rewritten(query: str, schema: str = "app", *, has_params: bool = True) -> str:
    statement = _schema._parsed(query, has_params=has_params)
    return statement.in_schema(_schema.quoted(schema))


def _statements() -> dict[str, str]:
    """Every module constant of the package that names a table, and every migration."""
    found = {
        f"migration {n}": statement
        for n, statement in enumerate(
            (*_migrations.MIGRATIONS, *_migrations.OPC_MIGRATIONS)
        )
    }
    package = open_postgres_checkpointer
    for module in pkgutil.walk_packages(package.__path__, f"{package.__name__}."):
        if module.name.endswith("__main__"):
            continue
        for name, value in vars(importlib.import_module(module.name)).items():
            if (
                isinstance(value, str)
                and re.search(rf"\b(?:{_RELATION})\b", value)
                and re.search(r"\b(?:SELECT|INSERT|UPDATE|DELETE)\b", value)
                and not name.startswith("__")
            ):
                found[name] = value
    return found


def test_every_statement_names_each_table_with_the_schema() -> None:
    statements = _statements()
    assert len(statements) > 60
    for name, statement in statements.items():
        rewritten = _rewritten(statement)
        # what is left names no table: a comment, a label to compare with, a parameter's name
        rest = re.sub(r"--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'", "", rewritten, flags=re.S)
        assert not re.search(rf'(?<!"app"\.)\b(?:{_RELATION})\b', rest), name
        # `_FIND_SQL` puts the schema it found before one name itself
        lookups = re.findall(r"(?:to_regclass|nextval)\((?!format)(.*)\)", rewritten)
        assert all(lookup.startswith("""'"app".""") for lookup in lookups), name
        assert "%(" not in rest, name


def test_only_names_that_postgres_looks_up_get_the_schema() -> None:
    statement = """
        SELECT 'checkpoints', c.checkpoints, checkpoints_pkey, "checkpoints x", 'a%%b'
        FROM checkpoints c, other.checkpoints, "Checkpoints" -- checkpoints
        WHERE nextval('opc_head_seq') > 0 /* checkpoints */
          AND x = %(checkpoints)s AND y = %(b)b AND z = %(checkpoints)s
          AND to_regclass(r.name) IS NOT NULL AND o = %(t)s::regclass
    """

    parsed = _schema._parsed(statement, has_params=True)

    assert parsed.keys == ("checkpoints", "b", "t")
    assert parsed.binary == {"b"}
    assert (
        _rewritten(statement, "it's %s")
        == """
        SELECT 'checkpoints', c.checkpoints, checkpoints_pkey, "checkpoints x", 'a%b'
        FROM "it's %s".checkpoints c, other.checkpoints, "Checkpoints" -- checkpoints
        WHERE nextval('"it''s %s".opc_head_seq') > 0 /* checkpoints */
          AND x = $1 AND y = $2 AND z = $1
          AND to_regclass('"it''s %s".' || r.name) IS NOT NULL AND o = ('"it''s %s".' || $3::text)::regclass
    """
    )


@pytest.mark.parametrize(
    "statement",
    [
        'CREATE SCHEMA IF NOT EXISTS "checkpoints"',
        'DROP INDEX CONCURRENTLY IF EXISTS "checkpoints"."checkpoints_thread_id_idx"',
        'SELECT thread_id FROM "checkpoints"."checkpoints"',
    ],
)
def test_a_schema_with_the_name_of_a_table_is_no_table(statement: str) -> None:
    assert _rewritten(statement, "checkpoints") == statement


def test_a_query_without_parameters_keeps_its_percent_signs() -> None:
    query = "SELECT thread_id FROM Checkpoints WHERE thread_id LIKE 'a%%' OR 5 % 2 = 1"

    assert _rewritten(query, has_params=False) == query.replace(
        "Checkpoints", '"app".Checkpoints'
    )
    assert _rewritten('SELECT 1 FROM "checkpoints"') == (
        'SELECT 1 FROM "app"."checkpoints"'
    )


def test_a_statement_is_parsed_once_for_every_schema() -> None:
    """The cache would otherwise hold each statement once per tenant."""
    statement, _ = _sql._shortened(_sql.PUT_SQL)
    _rewritten(statement, "tenant_1")
    misses = _schema._parsed.cache_info().misses

    _rewritten(statement, "tenant_2")

    assert _schema._parsed.cache_info().misses == misses


@pytest.mark.parametrize("schema", ["", "a\0b", "x" * 64, "é" * 32])
def test_a_name_no_schema_can_have_is_refused(schema: str) -> None:
    """Postgres would cut a longer name short: two tenants could get the same tables."""
    with pytest.raises(ValueError, match="1 to 63 bytes"):
        AsyncOpenPostgresCheckpointer(cast("Any", None), schema=schema)


def test_a_schema_that_is_no_string_is_refused() -> None:
    with pytest.raises(TypeError, match="must be a str or None, not bytes"):
        AsyncOpenPostgresCheckpointer(cast("Any", None), schema=cast("Any", b"app"))


def test_without_a_schema_a_call_works_on_the_connection_itself() -> None:
    conn = cast("Any", object())

    assert _schema.in_schema(conn, None) is conn


def _calls(tree: ast.AST) -> list[str]:
    """The name of each function called in ``tree``, with what it is called on."""
    return [
        ast.unparse(node.func) for node in ast.walk(tree) if isinstance(node, ast.Call)
    ]


def test_every_connection_the_package_takes_is_given_the_schema() -> None:
    """One that is not finds its tables through the ``search_path``: another tenant's."""
    (root,) = open_postgres_checkpointer.__path__
    taken = 0
    for path in Path(root).rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
                calls = _calls(node)
                connections = sum(
                    call.endswith((".pool.connection", "AsyncConnection.connect"))
                    for call in calls
                )
                assert calls.count("_schema.in_schema") == connections, (
                    f"{path.name}: {node.name}"
                )
                taken += connections
    assert taken >= 10
