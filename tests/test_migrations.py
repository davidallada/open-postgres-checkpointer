"""Our vendored migration list is upstream's, verbatim.

The weekly upstream-drift workflow installs the newest ``langgraph-checkpoint-postgres``;
a release that adds or edits a migration fails here, which is the signal to vendor it
before this saver accepts a database carrying it (docs/architecture.md §10, limit 2).
"""

from langgraph.checkpoint.postgres.base import BasePostgresSaver

from open_postgres_checkpointer._migrations import MIGRATIONS


def test_vendored_migrations_are_upstreams_verbatim() -> None:
    assert list(MIGRATIONS) == BasePostgresSaver.MIGRATIONS
