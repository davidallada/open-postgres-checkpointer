"""What the commands share about their arguments and their output."""

from __future__ import annotations

import sys
from io import TextIOWrapper
from typing import cast

from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict


def check_conninfo(conninfo: str) -> None:
    """Refuse a connection string libpq cannot parse, without quoting it as libpq does: it
    can hold a password, and a job's log keeps stderr."""
    try:
        conninfo_to_dict(conninfo)
    except ProgrammingError:
        msg = "the connection string is malformed (not shown: it can hold a password)"
        raise ProgrammingError(msg) from None


def escape_stdout() -> None:
    """Print a character stdout's encoding lacks as an escape. The error would otherwise
    come after the command's work is committed, and exit as if it had failed."""
    if isinstance(sys.stdout, TextIOWrapper):
        stdout = cast("TextIOWrapper", sys.stdout)
        if stdout.errors == "strict":
            stdout.reconfigure(errors="backslashreplace")
