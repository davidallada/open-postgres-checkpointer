# pyright: reportPrivateUsage=false
"""The shortened form in which the saver sends its statements (``_sql.shorten``)."""

from __future__ import annotations

import pytest
from psycopg._queries import PostgresQuery, _query2pg
from psycopg.adapt import Transformer

from open_postgres_checkpointer import _sql


@pytest.mark.parametrize(
    "name",
    [
        "PUT_SQL",
        "GENERATION_0_PUT_SQL",
        "BASES_SQL",
        "INSERT_WRITES_SQL",
        "UPSERT_WRITES_SQL",
        "GENERATION_0_INSERT_WRITES_SQL",
        "GENERATION_0_UPSERT_WRITES_SQL",
        "GET_LATEST_SQL",
        "GET_BY_ID_SQL",
        "GET_LATEST_SKIP_SQL",
        "GET_BY_ID_SKIP_SQL",
        "DELTA_HISTORY_LATEST_SQL",
        "DELTA_HISTORY_BY_ID_SQL",
    ],
)
def test_psycopg_parses_a_statement_of_a_turn_only_once(name: str) -> None:
    """psycopg does not remember the parse of a statement over 4,096 bytes or 50 parameters
    (ADR-0075)."""
    statement = getattr(_sql, name)
    _, numbers = _sql._shortened(statement)
    sent = _sql.shorten(statement, dict.fromkeys(numbers))
    query = PostgresQuery(Transformer())
    query.convert(*sent)
    hits = _query2pg.cache_info().hits

    query.convert(*sent)

    assert _query2pg.cache_info().hits == hits + 1


def test_shorten_changes_only_comments_whitespace_and_placeholder_names() -> None:
    statement = """/* kept */
        SELECT '--  kept
        ' || %(thread_id)s,  -- the caller's thread, (not ours)
               %(blobs)b, 'it''s,  kept', x LIKE 'a%%' AND y = %(thread_id)s
          -- a comment, (alone)
          AND ( z  IN ( 1 ) )  -- the last, unfinished
    """.rstrip()

    assert _sql.shorten(statement, {"thread_id": "t", "blobs": [], "unused": 1}) == (
        "/* kept */ SELECT '--  kept\n        ' || %(0)s,%(1)b,'it''s,  kept',"
        "x LIKE 'a%%' AND y = %(0)s AND(z IN(1))",
        {"0": "t", "1": []},
    )
