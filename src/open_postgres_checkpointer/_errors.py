"""Errors this package raises on purpose, so a caller can tell them from a database failure,
and which of those failures a command over many threads goes on after."""

from __future__ import annotations

from typing import TYPE_CHECKING

from psycopg.errors import (
    DeadlockDetected,
    ForeignKeyViolation,
    LockNotAvailable,
    QueryCanceled,
    RestrictViolation,
    SerializationFailure,
)

if TYPE_CHECKING:
    from psycopg import Error


class CheckpointerError(Exception):
    """Base class for every error this package raises deliberately."""


class MigrationError(CheckpointerError):
    """The schema is not at this saver's heads, or `setup()` could not bring it there.

    Raised when either migration ledger (`langgraph-checkpoint-postgres`'s
    `checkpoint_migrations` or this saver's `opc_migrations`) is missing, behind this
    saver's head, or ahead of it. Ahead means a newer `langgraph-checkpoint-postgres` or
    `open-postgres-checkpointer` migrated the database: its tables may no longer be the
    ones this saver writes, so it refuses instead of guessing.

    `setup()` also raises it when its deadline runs out while waiting for the migration
    lock, while colliding with a concurrent `setup()` creating the same schema, or while
    waiting for a table that an open transaction holds. None of these is a schema mismatch:
    call `setup()` again once the other session finishes or that transaction ends.
    """


class PoolConfigError(CheckpointerError):
    """The connection pool hands out connections this saver cannot use.

    Every pooled connection must be in autocommit mode, for two reasons:

    - `setup()` runs `CREATE INDEX CONCURRENTLY` (both `langgraph-checkpoint-postgres`
      migrations and ours), which cannot run inside a transaction block.
    - Every other operation either commits one statement on its own or opens its own
      transaction. That transaction must be a real one, not a savepoint inside an
      implicit one.
    """


class PatchError(CheckpointerError):
    """A stored patch or saver-compressed full copy cannot be turned back into its value.

    A patch's side row or base row is missing, its base is itself a patch, or the base
    holds bytes other than the ones the patch was made against (zstd's content checksum
    fails); or a full copy's zstd frame is damaged. The foreign key on ``opc_blob_patch``
    makes a missing base impossible for rows this saver wrote; seeing this means the
    tables were changed outside the saver.
    """


class ThreadConflictError(CheckpointerError):
    """The thread changed or was deleted since this run read it; the put wrote nothing.

    Raised from ``aput`` (``put`` on the sync saver) when a run tries to save a checkpoint
    that does not continue from the thread's current head (two runs racing on one thread, or
    a run continuing after the thread was deleted or expired). The saver does not retry it:
    the same put is refused again. Under
    LangGraph's default ``durability="async"`` the run's nodes may already have run when
    this surfaces (since ``langgraph`` 1.3.3 the run stops soon after a save failed), and
    their side effects are lost from the thread; ``durability="sync"`` stops the run at the
    refused put. The application decides whether to read the thread again, with a
    config that holds only the ``thread_id``, and to re-run on top of what it finds.
    """


#: Another transaction got in the way: the same statement can pass when sent again.
CONFLICTS = (SerializationFailure, DeadlockDetected)

#: A foreign key refers to the row. Postgres 18 has an error of its own for a key with
#: ``ON DELETE RESTRICT``.
REFERENCED = (ForeignKeyViolation, RestrictViolation)


def timed_out(e: Error) -> bool:
    """Whether the server's ``statement_timeout`` or ``lock_timeout`` ended the statement,
    and not ``pg_cancel_backend``, which has the first one's SQLSTATE: only the message, in
    the server's ``lc_messages``, tells the two apart."""
    return isinstance(e, LockNotAvailable) or (
        isinstance(e, QueryCanceled)
        and e.diag.message_primary == "canceling statement due to statement timeout"
    )
