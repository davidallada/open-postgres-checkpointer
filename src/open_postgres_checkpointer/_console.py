"""What the commands share about their arguments and their output."""

from __future__ import annotations

import argparse
import errno
import logging
import os
import re
import sys
from contextlib import contextmanager, suppress
from io import RawIOBase, TextIOWrapper
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, NoReturn, TypedDict, cast

from psycopg import Error, ProgrammingError
from psycopg.conninfo import conninfo_to_dict

from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer._typing import override

if TYPE_CHECKING:
    from collections.abc import Generator, Sequence

#: Exit code of a command whose reader closed the pipe: the one a shell gives a command that
#: SIGPIPE ended, as 130 is the one for Ctrl-C.
CLOSED_PIPE: Final = 141
#: A URI's hosts, ports and database name. The user and password before them end at the first
#: "@", unless a "/" comes first: then libpq reads none.
_AFTER_PASSWORD: Final = re.compile(r"postgres(?:ql)?://(?:[^@/]*@)?([^?]*)")
#: An argument that is a connection string: a URI, a SQLAlchemy one too, or one with a
#: password keyword.
_CONNINFO: Final = re.compile(
    r"postgres(?:ql)?(?:\+\w+)?://|password\s*=", re.IGNORECASE
)


class ArgumentParser(argparse.ArgumentParser):
    """The parser of every command, and so of its subparsers. argparse quotes a misplaced
    argument in its errors, and a job's log keeps stderr: a connection string is left out."""

    _given: Sequence[str] = ()

    @override
    def parse_known_args(  # pyright: ignore[reportIncompatibleMethodOverride]
        self,
        args: Sequence[str] | None = None,
        namespace: argparse.Namespace | None = None,
    ) -> tuple[argparse.Namespace | None, list[str]]:
        self._given = sys.argv[1:] if args is None else args
        return super().parse_known_args(args, namespace)

    @override
    def error(self, message: str) -> NoReturn:
        for arg in self._given:
            # of ``--option=value``, argparse can quote the value alone
            value = arg.partition("=")[2] if arg.startswith("-") else ""
            secret = value if _CONNINFO.search(value) else arg
            if _CONNINFO.search(secret):
                # as it is, and as ``%r`` writes it
                for quoted in (secret, repr(secret)[1:-1]):
                    message = message.replace(
                        quoted, "<not shown: it can hold a password>"
                    )
        super().error(message)


def not_a_conninfo(name: str) -> str:
    """The type of a file argument where other commands take a connection string: the
    error for a file that does not exist would show it."""
    if _CONNINFO.search(name):
        msg = "expected a file, not a connection string"
        raise argparse.ArgumentTypeError(msg)
    return name


def add_connection_args(parser: argparse.ArgumentParser) -> None:
    """The arguments that say how to connect, first in every command that does."""
    parser.add_argument(
        "conninfo",
        nargs="?",
        default="",
        help=(
            "a libpq connection string or URI; omit to use PG* environment variables "
            "or .pgpass (avoids putting credentials in process arguments)"
        ),
    )
    parser.add_argument(
        "--prepare-threshold",
        default=None,
        metavar="{N|none}",
        help=(
            "prepared-statement threshold passed to psycopg: a non-negative integer or "
            "'none' to disable prepared statements (e.g. behind older PgBouncer in "
            "transaction mode; default: psycopg/saver default 0)"
        ),
    )
    parser.add_argument(
        "--schema",
        default=None,
        metavar="NAME",
        help=(
            "the schema the tables are in, as the saver's schema= (default: the one the "
            "search_path finds them in)"
        ),
    )


def module_parser(module: str, description: str) -> ArgumentParser:
    """The parser of a command that also runs as a module of its own, with the connection
    arguments."""
    parser = ArgumentParser(
        prog=(
            f"python -m open_postgres_checkpointer.{module}"
            if sys.argv[0].endswith(f"{module}.py")
            else None
        ),
        description=description,
    )
    add_connection_args(parser)
    return parser


def _parse_prepare_threshold(raw: str) -> int | None:
    """Parse ``--prepare-threshold`` as ``'none'`` or a non-negative integer."""
    text = raw.strip().lower()
    if text == "none":
        return None
    if text.isascii() and text.isdigit():
        return int(text)
    msg = (
        f"invalid --prepare-threshold value {raw!r}: "
        "expected 'none' or a non-negative integer"
    )
    raise ValueError(msg)


class ConnectionOptions(TypedDict, total=False):
    """What :func:`add_connection_args` asks for beside the connection string."""

    conn_kwargs: dict[str, Any] | None
    schema: str | None


def connection_options(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> ConnectionOptions:
    """The options of :func:`add_connection_args`, as the saver and the commands take them."""
    conn_kwargs = None
    if args.prepare_threshold is not None:
        try:
            threshold = _parse_prepare_threshold(args.prepare_threshold)
        except ValueError as e:
            parser.error(str(e))
        conn_kwargs = {"prepare_threshold": threshold}
    return {"conn_kwargs": conn_kwargs, "schema": args.schema}


def require_positive(
    args: argparse.Namespace, parser: argparse.ArgumentParser, *options: str
) -> None:
    """Refuse the first of ``options`` that was given and is below 1."""
    for option in options:
        value = getattr(args, option)
        if value is not None and value < 1:
            parser.error(f"--{option.replace('_', '-')} must be at least 1")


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


def format_bytes(n: int) -> str:
    """Compact human-readable byte formatting."""
    if n < 1024:
        return f"{n} B"
    value = float(n)
    for unit in ("KiB", "MiB"):
        value /= 1024.0
        if value < 1024.0:
            return f"{value:.2f} {unit}" if value < 10.0 else f"{value:.1f} {unit}"
    value /= 1024.0
    return f"{value:.2f} GiB" if value < 10.0 else f"{value:.1f} GiB"


def prepare_stdout() -> None:
    """Print a character stdout's encoding lacks as an escape. The error would otherwise
    come after the command's work is committed, and exit as if it had failed."""
    if isinstance(sys.stdout, TextIOWrapper):
        stdout = cast("TextIOWrapper", sys.stdout)
        if isinstance(stdout.buffer, RawIOBase):
            # PYTHONUNBUFFERED. Python would not notice a write that a full disk cut short.
            sys.stdout = stdout = open(  # noqa: SIM115 -- the descriptor, left open
                stdout.fileno(),
                "w",
                buffering=1,
                encoding=stdout.encoding,
                errors=stdout.errors,
                closefd=False,
            )
        if stdout.errors == "strict":
            stdout.reconfigure(errors="backslashreplace")


def is_closed_pipe(e: OSError) -> bool:
    """Whether ``e`` is from a write to a pipe nobody reads. Windows reports that as
    ``EINVAL``, as it does a bad file name, but ``open`` puts the name in the error."""
    return isinstance(e, BrokenPipeError) or (
        os.name == "nt" and e.errno == errno.EINVAL and e.filename is None
    )


def _give_up(e: OSError) -> None:
    """Report the output that ``e`` lost, such as to a full disk, and drop what is left of it.
    Python would try again at exit, and exit with 120. Nobody reads a closed pipe."""
    if not is_closed_pipe(e):
        with suppress(OSError):
            sys.stderr.write(f"the output could not be written: {e}\n")
    for stream in filter(None, (sys.stdout, sys.stderr)):
        try:
            stream.flush()
        except OSError:
            with suppress(OSError), Path(os.devnull).open("wb") as null:
                os.dup2(null.fileno(), stream.fileno())


@contextmanager
def keep_exit_code() -> Generator[None]:
    """For a message whose loss must not change the exit code."""
    try:
        yield
    except OSError as e:
        _give_up(e)


@contextmanager
def warnings_on_stderr(command: str, logger: str) -> Generator[None]:
    """Print the warnings of ``logger``, which the library's own handler drops, after the
    name of ``command``. An error that one carries is printed without its traceback."""
    formatter = logging.Formatter(f"{command}: %(message)s")
    formatter.formatException = lambda ei: f"{command}: {ei[1]}"
    handler = logging.StreamHandler()
    handler.setLevel(logging.WARNING)
    handler.setFormatter(formatter)
    log = logging.getLogger(logger)
    log.addHandler(handler)
    try:
        yield
    finally:
        log.removeHandler(handler)


@contextmanager
def exit_on_error(command: str, *, interrupted: str = "interrupted") -> Generator[None]:
    """End ``command`` with one line on stderr: exit code 1 for an error it expects, and 130
    for Ctrl-C."""
    try:
        yield
    except (CheckpointerError, Error, ValueError, OSError) as e:
        sys.stderr.write(f"{command}: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(f"{command}: {interrupted}\n")
        sys.exit(130)


@contextmanager
def quiet_on_closed_pipe() -> Generator[None]:
    """End a command whose reader has gone, as with ``| head -1``, without a traceback, and
    with ``CLOSED_PIPE`` in place of 0. One whose output is lost for another reason, such as
    a full disk, says so and ends with 1. An exit code of its own stays."""
    code: str | int | None = None
    try:
        yield
    except SystemExit as e:
        code = e.code
    except OSError as e:
        # from a write: `exit_on_error` has ended the command on any other
        _give_up(e)
        if e.__context__:  # it was reporting that error
            code = 130 if isinstance(e.__context__, KeyboardInterrupt) else 1
        else:
            code = CLOSED_PIPE if is_closed_pipe(e) else 1
    for stream in filter(None, (sys.stdout, sys.stderr)):
        try:
            stream.flush()
        except OSError as e:
            _give_up(e)
            # said here, as this flush may have dropped the text: Python would exit with 0
            code = code or (CLOSED_PIPE if is_closed_pipe(e) else 1)
    if code is not None:
        sys.exit(code)
