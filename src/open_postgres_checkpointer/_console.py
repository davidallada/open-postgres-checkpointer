"""What the commands share about their arguments and their output."""

from __future__ import annotations

import re
import sys
from io import TextIOWrapper
from typing import Final, cast

from psycopg import ProgrammingError
from psycopg.conninfo import conninfo_to_dict

#: A URI's hosts, ports and database name. The user and password before them end at the first
#: "@", unless a "/" comes first: then libpq reads none.
_AFTER_PASSWORD: Final = re.compile(r"postgres(?:ql)?://(?:[^@/]*@)?([^?]*)")


def check_conninfo(conninfo: str) -> None:
    """Refuse a connection string libpq cannot parse, without quoting it as libpq does: it
    can hold a password, and a job's log keeps stderr. Refuse as well a URI whose password
    holds a plain "@" or "/": libpq takes the rest of it for the host, and names that."""
    msg = "the connection string is malformed (not shown: it can hold a password)"
    try:
        conninfo_to_dict(conninfo)
    except ProgrammingError:
        raise ProgrammingError(msg) from None
    if uri := _AFTER_PASSWORD.match(conninfo):
        hosts, _, database = uri[1].partition("/")
        # not for one "@" after the last "/": a database name may hold it, as in u:p@h/db@x
        if "@" in hosts or "/" in database.partition("@")[2]:
            msg += ": in a URI, write an '@' in the password as %40 and a '/' as %2F"
            raise ProgrammingError(msg)


def escape_stdout() -> None:
    """Print a character stdout's encoding lacks as an escape. The error would otherwise
    come after the command's work is committed, and exit as if it had failed."""
    if isinstance(sys.stdout, TextIOWrapper):
        stdout = cast("TextIOWrapper", sys.stdout)
        if stdout.errors == "strict":
            stdout.reconfigure(errors="backslashreplace")
