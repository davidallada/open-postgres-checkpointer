"""Unified ``opc`` command-line interface for operational tasks.

Subcommands:

- ``opc setup [CONNINFO]`` — apply upstream and OPC schema migrations (idempotent).
- ``opc sweep [CONNINFO] --older-than DURATION`` — delete idle threads in batches.
- ``opc calibrate [...]`` — forward to ``opc-calibrate``.
- ``opc rehydrate [...]`` — forward to ``opc-rehydrate``.
- ``opc compact [...]`` — forward to ``opc-compact``.

Also runnable via ``python -m open_postgres_checkpointer``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
import sys
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, TypeVar

import psycopg

from open_postgres_checkpointer import _connection, _migrations
from open_postgres_checkpointer.__version__ import __version__
from open_postgres_checkpointer._errors import CheckpointerError

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Mapping, Sequence

_T = TypeVar("_T")

DEFAULT_SWEEP_BATCH_SIZE: Final = 100
"""Default threads per ``asweep_expired`` call (matches ``AsyncOpenPostgresCheckpointer.asweep_expired``)."""

_DURATION_FULL: Final = re.compile(r"^(?:\d+[wdhms])+$")
_DURATION_TOKEN: Final = re.compile(r"(\d+)([wdhms])")
_UNIT_SECONDS: Final[dict[str, int]] = {
    "w": 7 * 86_400,
    "d": 86_400,
    "h": 3_600,
    "m": 60,
    "s": 1,
}

_CONNINFO_HELP: Final = (
    "a libpq connection string or URI; omit to use PG* environment variables "
    + "or .pgpass (avoids putting credentials in process arguments)"
)
_PREPARE_THRESHOLD_HELP: Final = (
    "prepared-statement threshold passed to psycopg: a non-negative integer or "
    + "'none' to disable prepared statements (e.g. behind older PgBouncer in "
    + "transaction mode; default: psycopg/saver default 0)"
)


@dataclass(frozen=True, slots=True)
class SweepSummary:
    """Aggregated outcome of one ``opc sweep`` invocation across batches."""

    swept: int
    """Threads deleted (or with ``dry_run=True``, threads that would be deleted)."""
    skipped: int
    """Candidates left alone (locked by a put, changed, or holding a newer root checkpoint)."""
    failed: int
    """Candidates whose delete failed with ``ForeignKeyViolation`` or ``SerializationFailure``."""
    more: bool
    """Whether more idle threads remain past this invocation."""
    batches: int
    """Number of ``asweep_expired`` calls executed."""
    dry_run: bool
    """Whether this invocation ran with ``dry_run=True``."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        return asdict(self)

    def format_text(self) -> str:
        """Render a concise one-line human-readable summary."""
        more_str = str(self.more).lower()
        if self.dry_run:
            return (
                f"Dry run: would sweep {self.swept} thread(s) "
                + f"(skipped={self.skipped}, more={more_str})."
            )
        return (
            f"Swept {self.swept} thread(s) in {self.batches} batch(es) "
            + f"(skipped={self.skipped}, failed={self.failed}, more={more_str})."
        )


def parse_duration(raw: str) -> timedelta:
    """Parse a positive human duration into a ``datetime.timedelta``.

    Accepts single or combined units (``w``, ``d``, ``h``, ``m``, ``s`` — for example
    ``30d``, ``12h``, ``45m``, ``90s``, ``1d12h``) or bare positive integer seconds
    (``3600``). Units may be uppercase except ``M``, which could be meant as months.
    Rejects zero, negative, duplicate-unit, or malformed strings.
    """
    text = raw.strip().lower()
    if not text:
        msg = f"invalid duration {raw!r}: value must not be empty"
        raise ValueError(msg)

    if text.isascii() and text.isdigit():
        total_seconds = int(text)
    elif _DURATION_FULL.fullmatch(text):
        if "M" in raw:
            msg = (
                f"invalid duration {raw!r}: write minutes as a lowercase 'm'; there is "
                + "no unit for months, so give those in days ('180d')"
            )
            raise ValueError(msg)
        total_seconds = 0
        seen: set[str] = set()
        for amount_str, unit in _DURATION_TOKEN.findall(text):
            if unit in seen:
                msg = f"invalid duration {raw!r}: duplicate unit {unit!r}"
                raise ValueError(msg)
            seen.add(unit)
            total_seconds += int(amount_str) * _UNIT_SECONDS[unit]
    else:
        msg = (
            f"invalid duration {raw!r}: expected e.g. '30d', '12h', '45m', "
            + "'90s', '1d12h', or positive integer seconds"
        )
        raise ValueError(msg)

    if total_seconds <= 0:
        msg = f"invalid duration {raw!r}: duration must be greater than zero"
        raise ValueError(msg)

    try:
        return timedelta(seconds=total_seconds)
    except OverflowError as e:
        msg = f"invalid duration {raw!r}: duration is out of range"
        raise ValueError(msg) from e


def _parse_prepare_threshold(raw: str) -> int | None:
    """Parse ``--prepare-threshold`` as ``'none'`` or a non-negative integer."""
    text = raw.strip().lower()
    if text == "none":
        return None
    if text.isascii() and text.isdigit():
        return int(text)
    msg = (
        f"invalid --prepare-threshold value {raw!r}: "
        + "expected 'none' or a non-negative integer"
    )
    raise ValueError(msg)


def _conn_kwargs_from_args(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> dict[str, Any] | None:
    if args.prepare_threshold is None:
        return None
    try:
        threshold = _parse_prepare_threshold(args.prepare_threshold)
    except ValueError as e:
        parser.error(str(e))
    return {"prepare_threshold": threshold}


async def _setup(
    conn_string: str, *, conn_kwargs: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        await saver.setup()
    return {
        "status": "ok",
        "checkpoint_migrations_head": _migrations.HEAD,
        "opc_migrations_head": _migrations.OPC_HEAD,
    }


async def _sweep(
    conn_string: str,
    *,
    older_than: timedelta,
    batch_size: int = DEFAULT_SWEEP_BATCH_SIZE,
    max_threads: int | None = None,
    dry_run: bool = False,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> SweepSummary:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        if dry_run:
            # A dry run never clears `more`, so it must run once rather than loop.
            limit = batch_size if max_threads is None else max_threads
            report = await saver.asweep_expired(
                older_than, max_threads=limit, dry_run=True
            )
            return SweepSummary(
                swept=report.swept,
                skipped=report.skipped,
                failed=report.failed,
                more=report.more,
                batches=1,
                dry_run=True,
            )

        total_swept = 0
        total_skipped = 0
        total_failed = 0
        batches = 0
        processed = 0
        more = False

        while True:
            limit = (
                batch_size
                if max_threads is None
                else min(batch_size, max_threads - processed)
            )
            report = await saver.asweep_expired(
                older_than, max_threads=limit, dry_run=False
            )
            total_swept += report.swept
            total_skipped += report.skipped
            total_failed += report.failed
            batches += 1
            more = report.more
            processed += report.swept + report.skipped + report.failed

            if not more:
                break
            if max_threads is not None and processed >= max_threads:
                break
            if report.swept == 0:
                # No thread was deleted in this batch (all candidates were locked,
                # skipped, or failed); stop rather than spin or double-count locked
                # rows — callers see more=true and retry on the next run.
                break

        return SweepSummary(
            swept=total_swept,
            skipped=total_skipped,
            failed=total_failed,
            more=more,
            batches=batches,
            dry_run=False,
        )


def _prog_name() -> str | None:
    argv0 = sys.argv[0] if sys.argv else ""
    if argv0.endswith("__main__.py"):
        return "python -m open_postgres_checkpointer"
    if argv0.endswith("cli.py"):
        return "python -m open_postgres_checkpointer.cli"
    return None


def _add_common_args(parser: argparse.ArgumentParser, *, json_help: str) -> None:
    parser.add_argument("conninfo", nargs="?", default="", help=_CONNINFO_HELP)
    parser.add_argument(
        "--prepare-threshold",
        default=None,
        metavar="{N|none}",
        help=_PREPARE_THRESHOLD_HELP,
    )
    parser.add_argument("--json", action="store_true", dest="as_json", help=json_help)


def _build_parser() -> tuple[
    argparse.ArgumentParser, argparse.ArgumentParser, argparse.ArgumentParser
]:
    parser = argparse.ArgumentParser(
        prog=_prog_name(),
        description=(
            "Operational CLI for Open Postgres Checkpointer: schema setup, "
            + "idle-thread sweeping, corpus calibration, and rollback."
        ),
    )
    parser.add_argument(
        "--version",
        "-V",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    subparsers = parser.add_subparsers(dest="command", required=True, title="commands")

    setup_parser = subparsers.add_parser(
        "setup",
        help="apply upstream and OPC schema migrations (idempotent)",
        description=(
            "Apply upstream LangGraph checkpoint migrations and Open Postgres "
            + "Checkpointer migrations idempotently."
        ),
    )
    _add_common_args(setup_parser, json_help="emit structured JSON output")

    sweep_parser = subparsers.add_parser(
        "sweep",
        help="delete idle threads older than a duration",
        description=(
            "Delete whole threads untouched for at least --older-than on the "
            + "database's clock, in bounded batches."
        ),
    )
    _add_common_args(sweep_parser, json_help="emit the sweep summary as JSON")
    sweep_parser.add_argument(
        "--older-than",
        required=True,
        metavar="DURATION",
        help=(
            "minimum idle duration before a thread expires, e.g. '30d', '12h', "
            + "'45m' (minutes), '90s', '1d12h', or positive integer seconds"
        ),
    )
    sweep_parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_SWEEP_BATCH_SIZE,
        metavar="N",
        help="threads per asweep_expired batch (default: %(default)s)",
    )
    sweep_parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help=(
            "maximum idle threads to process in this invocation (default: unlimited; "
            + "in --dry-run mode, caps the single preview pass instead of --batch-size)"
        ),
    )
    sweep_parser.add_argument(
        "--dry-run",
        action="store_true",
        help=(
            "preview eligible idle threads in a single pass capped at --max-threads "
            + f"(or --batch-size, default {DEFAULT_SWEEP_BATCH_SIZE}, when --max-threads "
            + "is omitted) without deleting anything; more=true means additional eligible "
            + "threads remain beyond that count"
        ),
    )

    # Listed in top-level --help; actual invocation is forwarded verbatim before parse_args.
    subparsers.add_parser(
        "calibrate",
        add_help=False,
        help="analyze a corpus and recommend PatchConfig / base_cache_bytes",
    )
    subparsers.add_parser(
        "rehydrate",
        add_help=False,
        help="roll back OPC rows to plain upstream format",
    )
    subparsers.add_parser(
        "compact",
        add_help=False,
        help="compress existing upstream rows in place",
    )
    return parser, setup_parser, sweep_parser


def _run_async(label: str, coro: Coroutine[Any, Any, _T]) -> _T:
    try:
        with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
            return runner.run(coro)
    except (CheckpointerError, psycopg.Error, ValueError) as e:
        sys.stderr.write(f"opc {label}: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(f"opc {label}: interrupted\n")
        sys.exit(130)


def _forward(
    subcommand: str,
    entry: Callable[[Sequence[str] | None], None],
    rest: list[str],
) -> None:
    base = _prog_name() or (Path(sys.argv[0]).name if sys.argv else "opc")
    prev = sys.argv[0] if sys.argv else None
    if prev is not None:
        sys.argv[0] = f"{base} {subcommand}"
    try:
        entry(rest)
    finally:
        if prev is not None:
            sys.argv[0] = prev


def _run_setup(args: argparse.Namespace, setup_parser: argparse.ArgumentParser) -> None:
    conn_kwargs = _conn_kwargs_from_args(args, setup_parser)
    handler = logging.StreamHandler(sys.stderr)
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter("opc setup: %(message)s"))
    migration_log = logging.getLogger(_migrations.__name__)
    migration_log.addHandler(handler)
    try:
        result = _run_async("setup", _setup(args.conninfo, conn_kwargs=conn_kwargs))
    finally:
        migration_log.removeHandler(handler)

    if args.as_json:
        sys.stdout.write(f"{json.dumps(result, indent=2)}\n")
    else:
        sys.stdout.write(
            "Schema is up to date "
            + f"(checkpoint_migrations={result['checkpoint_migrations_head']}, "
            + f"opc_migrations={result['opc_migrations_head']}).\n"
        )


def _run_sweep(args: argparse.Namespace, sweep_parser: argparse.ArgumentParser) -> None:
    try:
        older_than = parse_duration(args.older_than)
    except ValueError as e:
        sweep_parser.error(str(e))
    if args.batch_size < 1:
        sweep_parser.error("--batch-size must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        sweep_parser.error("--max-threads must be at least 1")
    conn_kwargs = _conn_kwargs_from_args(args, sweep_parser)

    summary = _run_async(
        "sweep",
        _sweep(
            args.conninfo,
            older_than=older_than,
            batch_size=args.batch_size,
            max_threads=args.max_threads,
            dry_run=args.dry_run,
            conn_kwargs=conn_kwargs,
        ),
    )
    if args.as_json:
        sys.stdout.write(f"{json.dumps(summary.to_dict(), indent=2)}\n")
    else:
        sys.stdout.write(f"{summary.format_text()}\n")


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for ``opc`` and ``python -m open_postgres_checkpointer``."""
    argv_list = list(sys.argv[1:] if argv is None else argv)
    fwd = argv_list[1:] if argv_list[:1] == ["--"] else argv_list
    if fwd:
        head = fwd[0]
        if head == "calibrate":
            from open_postgres_checkpointer import calibrate

            _forward("calibrate", calibrate.main, fwd[1:])
            return
        if head == "rehydrate":
            from open_postgres_checkpointer import rehydrate

            _forward("rehydrate", rehydrate.main, fwd[1:])
            return
        if head == "compact":
            from open_postgres_checkpointer import compact

            _forward("compact", compact.main, fwd[1:])
            return

    parser, setup_parser, sweep_parser = _build_parser()
    args = parser.parse_args(argv_list)
    if args.command == "setup":
        _run_setup(args, setup_parser)
    elif args.command == "sweep":
        _run_sweep(args, sweep_parser)


if __name__ == "__main__":
    main()
