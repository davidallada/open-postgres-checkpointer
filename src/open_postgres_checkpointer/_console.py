"""What the commands share about their arguments and their output."""

from __future__ import annotations

import os
import re
import sys
from contextlib import contextmanager, suppress
from io import TextIOWrapper
from pathlib import Path
from typing import TYPE_CHECKING, Final, cast

from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

if TYPE_CHECKING:
    from collections.abc import Generator

#: Exit code of a command whose reader closed the pipe: the one a shell gives a command that
#: SIGPIPE ended, as 130 is the one for Ctrl-C.
CLOSED_PIPE: Final = 141
#: A URI's hosts, ports and database name. The user and password before them end at the first
#: "@", unless a "/" comes first: then libpq reads none.
_AFTER_PASSWORD: Final = re.compile(r"postgres(?:ql)?://(?:[^@/]*@)?([^?]*)")


def check_conninfo(conninfo: str) -> None:
    """Refuse a connection string libpq cannot parse, without quoting it as libpq does: it
    can hold a password, and a job's log keeps stderr. Refuse as well a URI with a plain "@"
    where libpq reads the hosts or the database name: they can be the rest of a password that
    holds an "@" or a "/", and libpq's errors name them."""
    msg = "the connection string is malformed (not shown: it can hold a password)"
    try:
        conninfo_to_dict(conninfo)
    except ProgrammingError:
        raise ProgrammingError(msg) from None
    if (uri := _AFTER_PASSWORD.match(conninfo)) and "@" in uri[1]:
        msg += (
            ": in a URI, write an '@' in the password or the database name as %40, "
            "and a '/' in the password as %2F"
        )
        raise ProgrammingError(msg)


def escape_stdout() -> None:
    """Print a character stdout's encoding lacks as an escape. The error would otherwise
    come after the command's work is committed, and exit as if it had failed."""
    if isinstance(sys.stdout, TextIOWrapper):
        stdout = cast("TextIOWrapper", sys.stdout)
        if stdout.errors == "strict":
            stdout.reconfigure(errors="backslashreplace")


@contextmanager
def quiet_on_closed_pipe() -> Generator[None]:
    """End a command whose reader has gone, as with ``| head -1``, without a traceback, and
    with ``CLOSED_PIPE`` in place of 0. An exit code of its own stays."""
    code: str | int | None = None
    try:
        yield
    except SystemExit as e:
        code = e.code
    except BrokenPipeError as e:
        # with a context, it was reporting that error
        interrupted = isinstance(e.__context__, KeyboardInterrupt)
        code = 130 if interrupted else 1 if e.__context__ else CLOSED_PIPE
    for stream in filter(None, (sys.stdout, sys.stderr)):
        # any other error, such as a full disk, stays Python's to report at exit
        with suppress(OSError):
            try:
                stream.flush()
            except BrokenPipeError:
                code = code or CLOSED_PIPE
                # else Python tries again at exit, reports the error and exits with 120
                with Path(os.devnull).open("wb") as null:
                    os.dup2(null.fileno(), stream.fileno())
    if code is not None:
        sys.exit(code)
