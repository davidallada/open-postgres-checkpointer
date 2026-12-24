"""Unified ``opc`` command-line interface for operational tasks.

Subcommands:

- ``opc setup [CONNINFO]`` — apply upstream and OPC schema migrations (idempotent).
- ``opc status [CONNINFO]`` — say whether the database is ready for this version, read-only.
- ``opc sweep [CONNINFO] --older-than DURATION`` — delete idle threads in batches.
- ``opc archive [CONNINFO] --older-than DURATION --output-dir DIR`` — write each idle thread
  to a bundle, then delete it.
- ``opc thin [CONNINFO] --older-than DURATION --keep-last N`` — prune idle threads' history.
- ``opc prune [CONNINFO] --older-than DURATION`` — delete old checkpoints of every thread.
- ``opc delete [CONNINFO] {--thread-id ID | --filter JSON} --yes`` — delete the named threads,
  or every thread with a checkpoint whose metadata matches.
- ``opc threads [CONNINFO]`` — list threads, newest first.
- ``opc calibrate [...]`` — forward to ``opc-calibrate``.
- ``opc usage [CONNINFO] {--thread-id ID | --top N}`` — rows and stored bytes per thread and channel.
- ``opc rehydrate [...]`` — forward to ``opc-rehydrate``.
- ``opc compact [...]`` — forward to ``opc-compact``.
- ``opc export [CONNINFO] --thread-id ID --output FILE`` — write one thread to a bundle.
- ``opc import [CONNINFO] --input FILE`` — read a bundle into an unoccupied thread.
- ``opc inspect FILE`` — say what a bundle holds, without a database.
- ``opc verify [CONNINFO]`` — check that every value this saver stored still decodes.
- ``opc digest [CONNINFO]`` — print a hash of each thread's content, to compare two databases.
- ``opc seed-heads [CONNINFO]`` — let sweeps find threads upstream created after setup.

Also runnable via ``python -m open_postgres_checkpointer``.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import math
import os
import re
import shlex
import signal
import sys
import tempfile
import threading
from collections import defaultdict
from contextlib import aclosing, contextmanager, nullcontext, suppress
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from itertools import chain
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Final, TypeVar, cast

import psycopg

from open_postgres_checkpointer import _connection, _console, _migrations
from open_postgres_checkpointer.__version__ import __version__
from open_postgres_checkpointer._errors import CheckpointerError, PatchError

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Callable,
        Coroutine,
        Generator,
        Iterator,
        Mapping,
        Sequence,
    )
    from types import FrameType

    from langchain_core.runnables import RunnableConfig

    from open_postgres_checkpointer.ext import DatabaseStatus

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

_FILTER_HELP: Final = (
    "only threads whose latest root checkpoint's metadata contains this non-empty JSON "
    + """object, e.g. '{"tenant": "a"}' (default: every idle thread)"""
)
_ANY_THREAD_FILTER_HELP: Final = _FILTER_HELP.replace("every idle", "every")


@dataclass(frozen=True, slots=True)
class SweepSummary:
    """Aggregated outcome of one ``opc sweep`` invocation across batches."""

    swept: int
    """Threads deleted (or with ``dry_run=True``, threads that would be deleted)."""
    skipped: int
    """Candidates left alone (locked by a put, changed, or holding a newer root checkpoint)."""
    failed: int
    """Candidates whose delete failed with ``ForeignKeyViolation``, ``SerializationFailure``
    or ``DeadlockDetected``, or ran into the server's ``statement_timeout`` or
    ``lock_timeout``."""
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


@dataclass(frozen=True, slots=True)
class _ThinSummary:
    """Aggregated outcome of one ``opc thin`` invocation across batches."""

    thinned: int
    """Threads pruned, also those that lost nothing (see ``ThinReport.thread_ids``)."""
    failed: int
    """Threads whose prune failed, as ``ThinReport.failed`` counts them."""
    more: bool
    """Whether more threads to thin were found past this invocation."""
    batches: int
    """Number of ``asweep_thin`` calls executed."""
    last_thread_id: str | None
    """The last thread reached, for ``--after-thread``; None when there was none."""

    def format_text(self) -> str:
        """Render the summary, with how to go on when more threads wait."""
        text = (
            f"Thinned {self.thinned} thread(s) in {self.batches} batch(es) "
            + f"(failed={self.failed}, more={str(self.more).lower()})."
        )
        if self.more and self.last_thread_id is not None:
            text += _more_hint(self.last_thread_id)
        return text


def _more_hint(last_thread_id: str) -> str:
    return (
        f"\nMore threads remain; pass --after-thread={shlex.quote(last_thread_id)} "
        + "to continue."
    )


@dataclass(frozen=True, slots=True)
class _PruneSummary:
    """Aggregated outcome of one ``opc prune`` invocation: ``AgeSweepReport``, summed."""

    threads: int
    deleted: int
    failed: int
    more: bool
    batches: int
    last_thread_id: str | None

    def format_text(self) -> str:
        """Render the summary, with how to go on when more threads wait."""
        text = (
            f"Deleted {self.deleted} checkpoint(s), checking {self.threads} thread(s) in "
            + f"{self.batches} batch(es) (failed={self.failed}, more={str(self.more).lower()})."
        )
        if self.more and self.last_thread_id is not None:
            text += _more_hint(self.last_thread_id)
        return text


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


# Far more than metadata needs. The depth Python's parser and Postgres each give up at depends
# on the Python version and on ``max_stack_depth``.
_MAX_FILTER_DEPTH = 100


def _check_jsonb_can_hold(value: Any) -> None:
    """Raise ``ValueError`` for what ``json.loads`` takes and ``jsonb`` may not: ``NaN``, an
    infinity (also a number too large for a float), U+0000, half a surrogate pair, and deep
    nesting."""
    level = [value]
    for _ in range(_MAX_FILTER_DEPTH + 1):
        if any(isinstance(v, float) and not math.isfinite(v) for v in level):
            msg = "NaN, Infinity and numbers too large for a float are not allowed"
            raise ValueError(msg)
        if any(isinstance(v, str) and re.search("[\0\ud800-\udfff]", v) for v in level):
            msg = "U+0000 and half a surrogate pair are not allowed in a string"
            raise ValueError(msg)
        inner: list[Any] = []
        for v in level:
            if isinstance(v, dict):
                inner += [x for item in cast("dict[str, Any]", v).items() for x in item]
            elif isinstance(v, list):
                inner += cast("list[Any]", v)
        if not inner:
            return
        level = inner
    msg = f"nested more than {_MAX_FILTER_DEPTH} levels deep"
    raise ValueError(msg)


def _filter_from_args(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> dict[str, Any] | None:
    """``--filter``, or None without it. Refused, since each would match more threads than
    the user meant: ``{}``, a second ``--filter``, and a key given twice. Refused too, since
    Postgres cannot hold them: numbers and characters ``jsonb`` does not have, and objects
    nested too deep."""
    if args.filter is None:
        return None
    if len(args.filter) > 1:
        parser.error("--filter can be given only once; put every key in one object")
    (raw,) = args.filter

    def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value = dict(pairs)
        if len(value) < len(pairs):
            msg = "a key is given twice in one object"
            raise ValueError(msg)
        return value

    try:
        value = json.loads(raw, object_pairs_hook=unique_keys)
        _check_jsonb_can_hold(value)
    except (ValueError, RecursionError) as e:
        parser.error(f"--filter is not usable JSON: {e}")
    if not isinstance(value, dict) or not value:
        parser.error(f"--filter must be a non-empty JSON object; got {raw!r}")
    return cast("dict[str, Any]", value)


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


async def _status(
    conn_string: str, *, conn_kwargs: Mapping[str, Any] | None = None
) -> DatabaseStatus:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import aget_status

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        return await aget_status(saver)


def _format_status(status: DatabaseStatus) -> str:
    """``opc status``'s text."""

    def number(value: int | None) -> str:
        return "?" if value is None else f"{value:,}"

    def ledger(name: str, version: int | None, head: int) -> str:
        return f"{name}: {'none' if version is None else version} (needs {head})"

    rows = [
        (
            "table",
            "rows (est.)",
            "dead rows",
            "row bytes",
            "index bytes",
            "TOAST bytes",
        ),
        *(
            (
                f"{t.schema}.{t.name}",
                *map(
                    number,
                    (
                        t.estimated_rows,
                        t.dead_rows,
                        t.table_bytes,
                        t.index_bytes,
                        t.toast_bytes,
                    ),
                ),
            )
            for t in status.tables
        ),
    ]
    name_width, *widths = (max(map(len, column)) for column in zip(*rows, strict=True))
    lines = [
        "Ready for this version." if status.ok else "Not ready for this version.",
        ledger(
            "checkpoint_migrations",
            status.checkpoint_migrations,
            status.checkpoint_migrations_head,
        ),
        ledger("opc_migrations", status.opc_migrations, status.opc_migrations_head),
        *(["server: standby"] if status.in_recovery else []),
        *(f"FAIL: {f.message}" for f in status.failures),
        *(f"note: {n.message}" for n in status.notes),
    ]
    if status.tables:
        lines.append("")
        lines += [
            "  ".join(
                [
                    name.ljust(name_width),
                    *(c.rjust(w) for c, w in zip(cells, widths, strict=True)),
                ]
            )
            for name, *cells in rows
        ]
    return "\n".join(lines)


async def _sweep(
    conn_string: str,
    *,
    older_than: timedelta,
    batch_size: int = DEFAULT_SWEEP_BATCH_SIZE,
    max_threads: int | None = None,
    dry_run: bool = False,
    metadata_filter: dict[str, Any] | None = None,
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
                older_than, max_threads=limit, dry_run=True, filter=metadata_filter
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
        more = False
        # skipped or failed once; a locked thread stays the longest idle, so without
        # this every batch would pick it again
        left_alone: set[str] = set()

        while True:
            # one left alone does not count: it would take the same place in every run
            limit = (
                batch_size
                if max_threads is None
                else min(batch_size, max_threads - total_swept)
            )
            report = await saver._sweep_expired(  # pyright: ignore[reportPrivateUsage]
                older_than,
                max_threads=limit,
                dry_run=False,
                filter=metadata_filter,
                left_alone=left_alone,
            )
            total_swept += report.swept
            total_skipped += report.skipped
            total_failed += report.failed
            batches += 1
            more = report.more

            if not more or total_swept == max_threads:
                break

        return SweepSummary(
            swept=total_swept,
            skipped=total_skipped,
            failed=total_failed,
            more=more,
            batches=batches,
            dry_run=False,
        )


async def _thin(
    conn_string: str,
    *,
    older_than: timedelta,
    keep_last: int,
    metadata_filter: dict[str, Any] | None,
    max_threads: int | None,
    after_thread: str | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> _ThinSummary:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import asweep_thin

    thinned = failed = batches = 0
    last_thread_id = None  # a thread id may be empty, so never tested as a boolean
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while True:
            left = (
                DEFAULT_SWEEP_BATCH_SIZE
                if max_threads is None
                else max_threads - thinned - failed
            )
            # the cursor passes every thread once, also one whose prune failed
            report = await asweep_thin(
                saver,
                older_than,
                keep_last=keep_last,
                filter=metadata_filter,
                max_threads=min(DEFAULT_SWEEP_BATCH_SIZE, left),
                after_thread=after_thread if last_thread_id is None else last_thread_id,
            )
            thinned += len(report.thread_ids)
            failed += report.failed
            batches += 1
            if report.last_thread_id is not None:
                last_thread_id = report.last_thread_id
            if not report.more or thinned + failed == max_threads:
                return _ThinSummary(
                    thinned=thinned,
                    failed=failed,
                    more=report.more,
                    batches=batches,
                    last_thread_id=last_thread_id,
                )


async def _prune(
    conn_string: str,
    *,
    older_than: timedelta,
    keep_last: int,
    thread_ids: Sequence[str] | None,
    metadata_filter: dict[str, Any] | None,
    max_threads: int | None,
    after_thread: str | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> _PruneSummary:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import age

    threads = deleted = failed = batches = 0
    last_thread_id = after_thread
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while True:
            if thread_ids is not None:
                report = await age.sweep_threads(
                    saver,
                    list(dict.fromkeys(thread_ids)),
                    older_than,
                    keep_last=keep_last,
                )
            else:
                left = (
                    DEFAULT_SWEEP_BATCH_SIZE
                    if max_threads is None
                    else max_threads - threads - failed
                )
                report = await age.asweep_older_than(
                    saver,
                    older_than,
                    keep_last=keep_last,
                    filter=metadata_filter,
                    max_threads=min(DEFAULT_SWEEP_BATCH_SIZE, left),
                    after_thread=last_thread_id,
                )
            threads += report.threads
            deleted += report.deleted
            failed += report.failed
            batches += 1
            if report.last_thread_id is not None:  # "" is a thread ID too
                last_thread_id = report.last_thread_id
            if not report.more or threads + failed == max_threads:
                return _PruneSummary(
                    threads=threads,
                    deleted=deleted,
                    failed=failed,
                    more=report.more,
                    batches=batches,
                    last_thread_id=last_thread_id if threads + failed else None,
                )


_DELETE_PAGE: Final = 1000
"""Threads ``opc delete --filter`` picks at a time; each pick reads ``checkpoints``."""


async def _delete(
    conn_string: str,
    *,
    thread_ids: Sequence[str],
    yes: bool,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer import _sql
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer

    threads: list[dict[str, Any]] = []
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        for thread_id in dict.fromkeys(thread_ids):
            ((rows,),) = await saver._fetch_tuples(  # pyright: ignore[reportPrivateUsage]
                _sql.COPY_TARGET_ROWS_SQL, {"target": thread_id}
            )
            threads.append({"thread_id": thread_id, "rows": rows})
        if yes:
            await saver.aprune(thread_ids, strategy="delete")
    return {"deleted": yes, "threads": threads}


async def _delete_matching(
    conn_string: str,
    *,
    metadata_filter: dict[str, Any],
    yes: bool,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import adelete_threads_matching

    threads: list[dict[str, str]] = []
    failed: list[str] = []
    after: str | None = None
    more = True
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while more:
            report = await adelete_threads_matching(
                saver,
                metadata_filter,
                dry_run=not yes,
                max_threads=_DELETE_PAGE,
                after_thread=after,
            )
            threads += [{"thread_id": t} for t in report.thread_ids]
            failed += report.failed
            more, after = report.more, report.last_thread_id
    return {"deleted": yes, "threads": threads, "failed": failed}


async def _usage(
    conn_string: str,
    *,
    thread_ids: Sequence[str] | None,
    top: int | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import usage

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        if top is not None:
            thread_ids = await usage.top_threads(saver, top)
        threads = await usage.aget_thread_usage(saver, thread_ids or [])
    return {"threads": [t.to_dict() for t in threads]}


def _format_usage(report: Mapping[str, Any]) -> str:
    """``opc usage``'s text; names from the database are quoted, as in
    :func:`_format_inspection`."""

    def sizes(usage: Mapping[str, Mapping[str, int]]) -> str:
        return ", ".join(
            f"{label} {size['rows']:,} ({size['bytes']:,} bytes)"
            for kind, label in (
                ("plain", "plain"),
                ("full_copy", "full copy"),
                ("patch", "patch"),
            )
            if (size := usage[kind])["rows"]
        )

    lines: list[str] = []
    for thread in report["threads"]:
        checkpoints = thread["checkpoints"]
        lines += [
            f"Thread {thread['thread_id']!r}: {thread['bytes']:,} bytes",
            f"  checkpoints: {checkpoints['rows']:,} ({checkpoints['bytes']:,} bytes)",
            *(
                f"  {channel['channel']!r} {part}: {text}"
                for channel in thread["channels"]
                for part in ("blobs", "writes")
                if (text := sizes(channel[part]))
            ),
        ]
    return "\n".join(lines) or "No threads."


_SEED_BATCH: Final = 1000
"""Threads per ``aseed_thread_heads`` call of ``opc seed-heads``."""


class _BundleDir:
    """``opc archive``'s output directory: one file per bundle, none ever replaced."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self.files: dict[str, str] = {}
        """Each written thread's file name."""

    async def write(self, thread_id: str, chunks: AsyncIterator[bytes], /) -> None:
        """Store the bundle; on return its content and its name are on disk."""
        # Lowercase, so names that differ do so on a case-insensitive file system too. The
        # hash tells apart ids with the same readable part; the temporary file's random
        # part, two bundles of one id.
        readable = re.sub(r"[^a-z0-9]+", "-", thread_id.lower())[:64].strip("-")
        digest = hashlib.sha256(thread_id.encode()).hexdigest()[:32]
        now = datetime.now(UTC).strftime("%Y%m%dt%H%M%Sz")
        part = tempfile.NamedTemporaryFile(  # noqa: SIM115 -- closed below, before the rename
            dir=self._path,
            prefix=f"{readable or 'thread'}-{digest}-{now}-",
            suffix=".bundle.partial",
            delete=False,
        )
        partial = Path(part.name)
        written = partial
        try:
            with part:
                async for chunk in chunks:
                    part.write(chunk)
                part.flush()
                os.fsync(part.fileno())
            final = partial.with_suffix("")
            if final.exists():
                msg = f"{final} already exists"
                raise FileExistsError(msg)
            written = partial.rename(final)
            if os.name == "posix":  # Windows cannot open a directory to sync it
                directory = os.open(self._path, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
        except BaseException:
            written.unlink(missing_ok=True)
            raise
        self.files[thread_id] = final.name

    async def discard(self, thread_id: str, /) -> None:
        """Remove the bundle of a thread that was kept."""
        (self._path / self.files.pop(thread_id)).unlink()


async def _archive(
    conn_string: str,
    *,
    older_than: timedelta,
    output_dir: str,
    metadata_filter: dict[str, Any] | None,
    max_threads: int | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import archive

    path = Path(output_dir)
    if not path.is_dir():
        msg = f"--output-dir {output_dir} is not an existing directory"
        raise ValueError(msg)
    bundles = _BundleDir(path)
    archived: list[dict[str, str]] = []
    kept: list[str] = []
    failed: list[str] = []
    batches = 0
    left_alone: set[str] = set()  # as in _sweep: each thread is tried once
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while True:
            # one that failed stays the longest idle: counted, it would take a place each run
            done = len(archived) + len(kept)
            report = await archive._archive_expired(  # pyright: ignore[reportPrivateUsage]
                saver,
                older_than,
                bundles.write,
                discard=bundles.discard,
                filter=metadata_filter,
                max_threads=DEFAULT_SWEEP_BATCH_SIZE
                if max_threads is None
                else min(DEFAULT_SWEEP_BATCH_SIZE, max_threads - done),
                left_alone=left_alone,
            )
            archived += [
                {"thread_id": t, "file": bundles.files[t]} for t in report.thread_ids
            ]
            kept += report.kept
            failed += report.failed
            batches += 1
            if not report.more or len(archived) + len(kept) == max_threads:
                return {
                    "archived": archived,
                    "kept": kept,
                    "failed": failed,
                    "more": report.more,
                    "batches": batches,
                }


async def _threads(
    conn_string: str,
    *,
    metadata_filter: dict[str, Any] | None,
    before: tuple[str, str] | None,
    limit: int,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.listing import alist_threads

    cursor: RunnableConfig | None = None
    if before is not None:
        cursor = {"configurable": {"checkpoint_id": before[0], "thread_id": before[1]}}
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        threads = [
            {
                "thread_id": latest["thread_id"],
                "checkpoint_id": latest["checkpoint_id"],
                "created_at": info.created_at,
                "metadata": info.metadata,
            }
            # one more than asked for tells whether others remain
            async for info in alist_threads(
                saver, filter=metadata_filter, before=cursor, limit=limit + 1
            )
            for latest in [info.config.get("configurable", {})]
        ]
    more = len(threads) > limit
    threads = threads[:limit]
    last = threads[-1] if more else None
    return {
        "threads": threads,
        "next_before": last and json.dumps([last["checkpoint_id"], last["thread_id"]]),
    }


_BUNDLE_BLOCK: Final = 64 * 1024
"""Bytes read from a bundle file at a time."""


@contextmanager
def _bundle_output(name: str, *, force: bool) -> Generator[IO[bytes]]:
    """Where an export writes: stdout for ``-``, else a file that takes its name only once
    the block finishes, so a failed export leaves nothing and replaces nothing."""
    if name == "-":
        # its own buffer: a closed pipe is then reported here, not again at exit
        with open(sys.stdout.fileno(), "wb", closefd=False) as out:
            try:
                yield out
            except BaseException:
                out.raw.close()  # drops what is buffered: the reader may take no more
                raise
        return
    path = Path(name).resolve()  # through a symlink, not in place of it

    def refuse_existing() -> None:
        if path.exists() and not path.is_file():
            msg = f"{name} is not a regular file"
            raise ValueError(msg)
        if path.exists() and not force:
            msg = f"{name} already exists; pass --force to replace it"
            raise ValueError(msg)

    refuse_existing()
    part = tempfile.NamedTemporaryFile(  # noqa: SIM115 -- closed below, before the rename
        dir=path.parent, prefix=".opc-export-", delete=False
    )
    try:
        with part:
            yield part.file
            part.flush()
            os.fsync(part.fileno())
        refuse_existing()  # again: the export may have taken minutes
        Path(part.name).replace(path)
    except BaseException:
        Path(part.name).unlink(missing_ok=True)
        raise


@contextmanager
def _bundle_input(name: str) -> Generator[tuple[int, Iterator[bytes]]]:
    """A bundle's format version, by its first byte, and its bytes in blocks, from stdin
    for ``-``."""
    from open_postgres_checkpointer.ext import portability

    with nullcontext(sys.stdin.buffer) if name == "-" else Path(name).open("rb") as f:
        first = f.read(_BUNDLE_BLOCK)
        blocks = chain([first], iter(lambda: f.read(_BUNDLE_BLOCK), b""))
        gzipped = first[:1] == bytes([portability._GZIP_MAGIC])  # pyright: ignore[reportPrivateUsage]
        yield (1 if gzipped else 2), blocks


async def _each(blocks: Iterator[bytes]) -> AsyncGenerator[bytes]:
    """``blocks`` read on the main thread, not on a worker as a plain iterable is: Ctrl-C
    interrupts no other thread. Nothing else runs on a command's loop meanwhile."""
    for block in blocks:
        yield block


async def _export(
    conn_string: str,
    *,
    thread_id: str,
    output: str,
    force: bool,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import portability

    written = 0
    with _bundle_output(output, force=force) as out:
        async with (
            AsyncOpenPostgresCheckpointer.from_conn_string(
                conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
            ) as saver,
            aclosing(portability.aexport_thread_stream(saver, thread_id)) as chunks,
        ):
            async for chunk in chunks:
                written += out.write(chunk)
        if not written:
            msg = f"thread {thread_id!r} has no rows"
            raise ValueError(msg)
    return {
        "thread_id": thread_id,
        "format_version": 2,
        "output": output,
        "bytes": written,
    }


async def _import(
    conn_string: str,
    *,
    source: str,
    target_thread_id: str | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import portability

    with _bundle_input(source) as (version, blocks):
        async with AsyncOpenPostgresCheckpointer.from_conn_string(
            conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
        ) as saver:
            if version == 1:
                thread_id = await portability.aimport_thread(
                    saver,
                    portability.ThreadExport.from_bytes(b"".join(blocks)),
                    target_thread_id=target_thread_id,
                )
            else:
                thread_id = await portability.aimport_thread_stream(
                    saver, _each(blocks), target_thread_id=target_thread_id
                )
    return {"thread_id": thread_id, "format_version": version}


async def _inspect(source: str) -> dict[str, Any]:
    from open_postgres_checkpointer.ext import portability as p

    tables = ("checkpoints", "blobs", "writes")
    namespaces: dict[str, dict[str, int]] = defaultdict(
        lambda: dict.fromkeys(tables, 0)
    )
    channels: dict[str, dict[str, int]] = defaultdict(
        lambda: {"blob_bytes": 0, "write_bytes": 0}
    )

    def count(rows: Sequence[Any]) -> None:
        for row in rows:
            if isinstance(row, p.ExportedCheckpoint):
                table = "checkpoints"
            elif isinstance(row, p.ExportedBlob):
                table = "blobs"
                channels[row.channel]["blob_bytes"] += len(row.blob or b"")
            else:
                table = "writes"
                channels[row.channel]["write_bytes"] += len(row.blob)
            namespaces[row.checkpoint_ns][table] += 1

    with _bundle_input(source) as (version, blocks):
        if version == 1:
            bundle = p.ThreadExport.from_bytes(b"".join(blocks))
            thread_id = bundle.thread_id
            count([*bundle.checkpoints, *bundle.blobs, *bundle.writes])
        else:
            reader = p._StreamReader()  # pyright: ignore[reportPrivateUsage]
            async for rows in p._read_rows(reader, _each(blocks)):  # pyright: ignore[reportPrivateUsage]
                count(rows)
            thread_id = reader.thread_id
    return {
        "format_version": version,
        "thread_id": thread_id,
        **{t: sum(rows[t] for rows in namespaces.values()) for t in tables},
        "namespaces": [
            {"checkpoint_ns": ns, **rows} for ns, rows in sorted(namespaces.items())
        ],
        "channels": [
            {"channel": channel, **size}
            for channel, size in sorted(
                channels.items(), key=lambda c: (-sum(c[1].values()), c[0])
            )
        ],
    }


def _format_inspection(report: Mapping[str, Any]) -> str:
    """``opc inspect``'s text; names from the bundle are quoted, so none reaches the
    terminal as a control sequence."""

    def counts(rows: Mapping[str, Any]) -> str:
        return (
            f"{rows['checkpoints']} checkpoint(s), {rows['blobs']} blob(s), "
            + f"{rows['writes']} write(s)"
        )

    lines = [
        f"Bundle format version {report['format_version']}, "
        + f"thread {report['thread_id']!r}: {counts(report)}",
        "Namespaces:",
        *(f"  {n['checkpoint_ns']!r}: {counts(n)}" for n in report["namespaces"]),
        "Channels, largest first:",
        *(
            f"  {c['channel']!r}: {c['blob_bytes']:,} bytes in blobs, "
            + f"{c['write_bytes']:,} bytes in writes"
            for c in report["channels"]
        ),
    ]
    return "\n".join(lines)


_VERIFY_PAGE: Final = 100
"""Threads per ``averify`` call."""


async def _verify(
    conn_string: str,
    *,
    thread_ids: Sequence[str] | None,
    after_thread: str | None,
    max_threads: int | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import integrity

    threads = values = writes = 0
    problems: list[dict[str, Any]] = []
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while True:
            left = _VERIFY_PAGE if max_threads is None else max_threads - threads
            report = await integrity.averify(
                saver,
                thread_ids=thread_ids,
                after_thread=after_thread,
                max_threads=min(_VERIFY_PAGE, left),
            )
            threads += report.threads
            values += report.values
            writes += report.writes
            problems += map(asdict, report.problems)
            after_thread = report.last_thread_id
            if not report.more or threads == max_threads:
                break
    return {
        "threads": threads,
        "values": values,
        "writes": writes,
        "problems": problems,
        "more": report.more,
        "last_thread_id": after_thread,
    }


def _format_verification(report: Mapping[str, Any]) -> str:
    """``opc verify``'s text; names from the database are quoted, as in ``opc inspect``."""

    def line(p: Mapping[str, Any]) -> str:
        where = (
            f"version {p['version']!r}"
            if p["checkpoint_id"] is None
            else f"pending write {p['idx']} of task {p['task_id']!r}, "
            + f"checkpoint {p['checkpoint_id']!r}"
        )
        return (
            f"  {p['kind']}: thread {p['thread_id']!r}, "
            + f"namespace {p['checkpoint_ns']!r}, channel {p['channel']!r}, {where}"
        )

    lines = [
        f"Checked {report['values']} value(s) and {report['writes']} pending write(s) "
        + f"in {report['threads']} thread(s): {len(report['problems'])} problem(s).",
        *map(line, report["problems"]),
    ]
    if report["more"]:
        after = shlex.quote(f"--after-thread={report['last_thread_id']}")
        lines.append(f"More threads remain; pass {after} to continue.")
    return "\n".join(lines)


_DIGEST_PAGE: Final = 100
"""Threads per listing."""


async def _digest(
    conn_string: str,
    *,
    thread_ids: Sequence[str] | None,
    after_thread: str | None,
    max_threads: int | None,
    conn_kwargs: Mapping[str, Any] | None,
) -> bool:
    """Print each thread's line as it is known; whether every thread asked for has one."""
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import digest

    complete = True

    def missed(thread_id: str, why: object) -> None:
        nonlocal complete
        complete = False
        sys.stderr.write(f"opc digest: thread {thread_id!r}: {why}\n")

    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        done = 0
        more = True
        while more and done != max_threads:
            if thread_ids is not None:
                page, more = list(dict.fromkeys(thread_ids)), False
            else:
                size = min(_DIGEST_PAGE, (max_threads or sys.maxsize) - done)
                # one extra tells whether more wait
                page = await digest.threads_page(saver, after_thread, size + 1)
                more = len(page) > size
                page = page[:size]
            for thread_id in page:
                try:
                    line = await digest.athread_digest(saver, thread_id)
                except PatchError as e:
                    missed(thread_id, e)
                    continue
                if line is not None:
                    # not repr: what it escapes varies with the Python version, and what
                    # stdout then escapes with its encoding
                    try:
                        sys.stdout.write(f"{line}  {thread_id!a}\n")
                    except BrokenPipeError:  # not the connection's, which is an error
                        sys.exit(_console.CLOSED_PIPE if complete else 1)
                elif thread_ids is not None:  # a listed one was deleted since
                    missed(thread_id, "it has no rows")
            done += len(page)
            after_thread = page[-1] if page else after_thread
    if more:
        # not on stdout, which holds only lines to compare
        after = shlex.quote(f"--after-thread={after_thread}")
        sys.stderr.write(f"More threads remain; pass {after} to continue.\n")
    return complete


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
            + "idle-thread sweeping, thinning and archiving, pruning by age, thread deletion, corpus calibration, "
            + "rollback, and thread export and import."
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
            "maximum idle threads to delete in this invocation; one that is skipped or "
            + "fails does not count (default: unlimited; in --dry-run mode, caps the "
            + "single preview pass instead of --batch-size)"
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
    sweep_parser.add_argument(
        "--filter", action="append", metavar="JSON", help=_FILTER_HELP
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
    _add_usage_parser(subparsers)
    _add_bundle_parsers(subparsers)
    _add_verify_parser(subparsers)
    _add_digest_parser(subparsers)
    _add_archive_parser(subparsers)
    _add_thin_parser(subparsers)
    _add_prune_parser(subparsers)
    _add_delete_parser(subparsers)
    _add_status_parser(subparsers)
    _add_seed_heads_parser(subparsers)
    _add_threads_parser(subparsers)
    return parser, setup_parser, sweep_parser


def _add_usage_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    usage_parser = subparsers.add_parser(
        "usage",
        help="report the rows and stored bytes of threads, per channel",
        description=(
            "Report how many rows and stored bytes threads hold, per channel and by the "
            + "way each value is stored: plain, compressed full copy or patch. Bytes are "
            + "the values as Postgres stores them, without keys, row headers and indexes. "
            + "Read-only."
        ),
    )
    _add_common_args(usage_parser, json_help="emit the report as JSON")
    which = usage_parser.add_mutually_exclusive_group(required=True)
    which.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        metavar="ID",
        help="a thread to report (repeatable); one that does not exist reports 0 rows",
    )
    which.add_argument(
        "--top",
        type=int,
        metavar="N",
        help=(
            "report the N threads with the most stored bytes; reads every row of the "
            + "checkpoint tables"
        ),
    )
    usage_parser.set_defaults(run=_run_usage, parser=usage_parser)


def _add_bundle_parsers(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    """``export``, ``import`` and ``inspect``; each one's ``run`` is its handler."""
    export_parser = subparsers.add_parser(
        "export",
        help="write one thread to a portable bundle file",
        description=(
            "Write one thread to a bundle (format version 2): plain upstream rows, "
            + "compressed as one stream, in memory that does not grow with the thread."
        ),
    )
    _add_common_args(export_parser, json_help="emit the export summary as JSON")
    export_parser.add_argument(
        "--thread-id", required=True, metavar="ID", help="the thread to export"
    )
    export_parser.add_argument(
        "--output",
        required=True,
        metavar="FILE",
        help=(
            "file to write, readable by its owner only, or '-' for stdout (the summary "
            + "then goes to stderr); the file appears only once the export is complete"
        ),
    )
    export_parser.add_argument(
        "--force", action="store_true", help="replace --output when it already exists"
    )
    export_parser.set_defaults(run=_run_export, parser=export_parser)

    import_parser = subparsers.add_parser(
        "import",
        help="read a bundle into an unoccupied thread",
        description=(
            "Read a bundle of either format version into a thread that has no rows, in "
            + "one transaction, and print the thread's ID. Import only from a trusted "
            + "source: the values are stored as given and reach the application's "
            + "serializer on the next read."
        ),
    )
    _add_common_args(import_parser, json_help="emit the import summary as JSON")
    import_parser.add_argument(
        "--input",
        required=True,
        metavar="FILE",
        help="bundle to read, or '-' for stdin",
    )
    import_parser.add_argument(
        "--target-thread-id",
        default=None,
        metavar="ID",
        help="thread to import into (default: the exported thread's ID)",
    )
    import_parser.set_defaults(run=_run_import, parser=import_parser)

    inspect_parser = subparsers.add_parser(
        "inspect",
        help="say what a bundle file holds, without a database",
        description=(
            "Read a bundle of either format version to its end and report its thread, "
            + "row counts, namespaces and bytes per channel. Needs no database and "
            + "deserializes no value. Values LangGraph stores inside the checkpoint row "
            + "itself, numbers and strings, count under no channel."
        ),
    )
    inspect_parser.add_argument(
        "file", metavar="FILE", help="bundle to read, or '-' for stdin"
    )
    inspect_parser.add_argument(
        "--json", action="store_true", dest="as_json", help="emit the report as JSON"
    )
    inspect_parser.set_defaults(run=_run_inspect)


def _add_verify_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    parser = subparsers.add_parser(
        "verify",
        help="check that every value this saver stored still decodes",
        description=(
            "Decompress every compressed value, patch and pending write and check the "
            + "patches' side rows, without changing anything. Exits 1 when it finds a "
            + "problem. Not checked: upstream's plain rows, which carry no checksum. Not "
            + "reported: a value whose row is missing altogether, though a run then goes on "
            + "silently with that channel missing."
        ),
    )
    _add_common_args(parser, json_help="emit the report as JSON")
    parser.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        metavar="ID",
        help="check this thread instead of every thread (repeatable)",
    )
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help="most threads to check in this run (default: all)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="start after this thread (pass a prior run's last_thread_id)",
    )
    parser.set_defaults(run=_run_verify, parser=parser)


def _add_digest_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    parser = subparsers.add_parser(
        "digest",
        help="print a hash of each thread's content, to compare two databases",
        description=(
            "Print one line per thread: a hash of its checkpoints, values, pending writes "
            + "and metadata, and its ID. A thread that lost nothing has the same line after "
            + "a restore, a move to another database, compact and rehydrate. Compare two "
            + "databases with diff, after sort: threads are listed in the order of the "
            + "database's collation. Changes nothing. Exits 1 when a thread's value does not "
            + "decode, or one named by --thread-id has no rows; the others are still "
            + "printed. Any other error stops the run."
        ),
    )
    parser.add_argument("conninfo", nargs="?", default="", help=_CONNINFO_HELP)
    parser.add_argument(
        "--prepare-threshold",
        default=None,
        metavar="{N|none}",
        help=_PREPARE_THRESHOLD_HELP,
    )
    parser.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        metavar="ID",
        help="digest this thread instead of every thread (repeatable)",
    )
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help="most threads to digest in this run (default: all)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="start after this thread (a prior run prints it on stderr)",
    )
    parser.set_defaults(run=_run_digest, parser=parser)


def _add_archive_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    archive_parser = subparsers.add_parser(
        "archive",
        help="write each idle thread to a bundle file, then delete it",
        description=(
            "Write every thread untouched for at least --older-than on the database's "
            + "clock to its own bundle (format version 2) in --output-dir, then delete the "
            + "thread, once the file is on disk and only if nothing was written to the "
            + "thread since. 'opc sweep --dry-run' counts the idle threads first."
        ),
    )
    _add_common_args(archive_parser, json_help="emit the archive summary as JSON")
    archive_parser.add_argument(
        "--older-than",
        required=True,
        metavar="DURATION",
        help="minimum idle duration before a thread is archived, as for 'opc sweep'",
    )
    archive_parser.add_argument(
        "--output-dir",
        required=True,
        metavar="DIR",
        help=(
            "existing directory for the bundles, readable by their owner only; it is not "
            + "created, so an unmounted volume is an error"
        ),
    )
    archive_parser.add_argument(
        "--filter", action="append", metavar="JSON", help=_FILTER_HELP
    )
    archive_parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help=(
            "maximum idle threads to archive or keep in this invocation; one that fails "
            + "does not count (default: unlimited)"
        ),
    )
    archive_parser.set_defaults(run=_run_archive, parser=archive_parser)


def _add_thin_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    thin_parser = subparsers.add_parser(
        "thin",
        help="prune idle threads down to their latest checkpoints",
        description=(
            "Prune every thread untouched for at least --older-than on the database's "
            + "clock down to its latest --keep-last checkpoints per namespace, the latest "
            + "of each run, and what those read. There is no dry run: the command deletes "
            + "history as soon as it runs."
        ),
    )
    _add_common_args(thin_parser, json_help="emit the thinning summary as JSON")
    thin_parser.add_argument(
        "--older-than",
        required=True,
        metavar="DURATION",
        help="minimum idle duration before a thread is thinned, as for 'opc sweep'",
    )
    thin_parser.add_argument(
        "--keep-last",
        type=int,
        required=True,
        metavar="N",
        help="checkpoints to keep per namespace, at least 1",
    )
    thin_parser.add_argument(
        "--filter", action="append", metavar="JSON", help=_FILTER_HELP
    )
    _add_page_args(thin_parser)
    thin_parser.set_defaults(run=_run_thin, parser=thin_parser)


def _add_page_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help="maximum threads to process in this invocation (default: unlimited)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="start after this thread ID (pass the prior last_thread_id)",
    )


def _add_prune_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    prune_parser = subparsers.add_parser(
        "prune",
        help="delete checkpoints older than an age, also of threads in use",
        description=(
            "Delete the checkpoints older than --older-than of every thread, idle or in "
            + "use, except the latest --keep-last per namespace and what the kept ones "
            + "need. No thread is deleted whole. A thread with no head row, one upstream's "
            + "saver created after 'opc setup', is skipped until 'opc seed-heads' runs. There "
            + "is no dry run: the command deletes history as soon as it runs."
        ),
    )
    _add_common_args(prune_parser, json_help="emit the pruning summary as JSON")
    prune_parser.add_argument(
        "--older-than",
        required=True,
        metavar="DURATION",
        help="minimum age of a checkpoint before it is deleted, with its unit (e.g. 30d, 12h)",
    )
    prune_parser.add_argument(
        "--keep-last",
        type=int,
        default=1,
        metavar="N",
        help="checkpoints to keep per namespace whatever their age, at least 1; a "
        + "subgraph call still goes with the root checkpoint it started from "
        + "(default: %(default)s)",
    )
    which = prune_parser.add_mutually_exclusive_group()
    which.add_argument(
        "--filter", action="append", metavar="JSON", help=_ANY_THREAD_FILTER_HELP
    )
    which.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        metavar="ID",
        help="prune only this thread (repeatable; not with --max-threads or --after-thread)",
    )
    _add_page_args(prune_parser)
    prune_parser.set_defaults(run=_run_prune, parser=prune_parser)


def _add_delete_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    delete_parser = subparsers.add_parser(
        "delete",
        help="delete the named threads, or those with matching metadata",
        description=(
            "Delete every row of the named threads, idle or not, in one transaction, or "
            + "with --filter of every matching thread, each in its own. Without --yes, "
            + "print the threads (named ones with their row counts), delete nothing and "
            + "exit with code 2; with --dry-run, do the same and exit with code 0."
        ),
    )
    _add_common_args(delete_parser, json_help="emit the threads and row counts as JSON")
    which = delete_parser.add_mutually_exclusive_group(required=True)
    which.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        metavar="ID",
        help="thread to delete (repeatable)",
    )
    which.add_argument(
        "--filter",
        action="append",
        metavar="JSON",
        help=(
            "every thread of which any checkpoint's metadata contains this non-empty "
            + """JSON object, e.g. '{"user_id": "u1"}'; a copy of a thread keeps its """
            + "metadata and matches too; reads the whole checkpoints table"
        ),
    )
    confirm = delete_parser.add_mutually_exclusive_group()
    confirm.add_argument("--yes", action="store_true", help="delete the threads")
    confirm.add_argument(
        "--dry-run", action="store_true", help="print the threads and delete nothing"
    )
    delete_parser.set_defaults(run=_run_delete, parser=delete_parser)


def _add_status_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    status_parser = subparsers.add_parser(
        "status",
        help="say whether the database is ready for this version, without changing it",
        description=(
            "Check the migration ledgers, tables and indexes this version needs, and "
            + "report the patching switch, missing planner statistics, and table sizes. "
            + "Read-only. Exits with 1 when a check fails; notes do not change the exit "
            + "status."
        ),
    )
    _add_common_args(status_parser, json_help="emit the status as JSON")
    status_parser.set_defaults(run=_run_status, parser=status_parser)


def _add_seed_heads_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    parser = subparsers.add_parser(
        "seed-heads",
        help="let sweeps find threads upstream's saver created after setup",
        description=(
            "Give a head row to each thread that has checkpoints and none, such as one "
            + "upstream's saver created after 'opc setup'. 'opc sweep' finds threads by "
            + "that row; a seeded thread counts as idle from now."
        ),
    )
    _add_common_args(parser, json_help="emit the summary as JSON")
    parser.add_argument(
        "--max-threads",
        type=int,
        default=None,
        metavar="N",
        help="maximum threads to seed in this invocation (default: unlimited)",
    )
    parser.add_argument(
        "--after-thread",
        default=None,
        metavar="ID",
        help="start after this thread ID, as printed by an earlier run",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="count the threads that would be seeded and write nothing",
    )
    parser.set_defaults(run=_run_seed_heads, parser=parser)


@contextmanager
def _interrupt_blocking_io() -> Generator[None]:
    """Let Ctrl-C stop a command that waits for a pipe. asyncio's own handler only cancels
    the task, which a blocked read or write never sees."""
    if (
        threading.current_thread() is not threading.main_thread()  # can set no handler
        or signal.getsignal(signal.SIGINT) is not signal.default_int_handler
    ):
        yield
        return

    def interrupt(signum: int, frame: FrameType | None) -> None:
        # not default_int_handler itself, which asyncio replaces
        signal.default_int_handler(signum, frame)

    signal.signal(signal.SIGINT, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, signal.default_int_handler)


def _add_threads_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],  # pyright: ignore[reportPrivateUsage]
) -> None:
    threads_parser = subparsers.add_parser(
        "threads",
        help="list threads, newest first",
        description=(
            "List threads by their latest root checkpoint, newest first: when it was "
            + "created, its ID, the thread ID and its metadata. Changes nothing."
        ),
    )
    _add_common_args(threads_parser, json_help="emit the threads as JSON")
    threads_parser.add_argument(
        "--filter",
        action="append",
        metavar="JSON",
        help=_ANY_THREAD_FILTER_HELP,
    )
    threads_parser.add_argument(
        "--limit",
        type=int,
        default=50,
        metavar="N",
        help="maximum threads to list (default: %(default)s)",
    )
    threads_parser.add_argument(
        "--before",
        default=None,
        metavar="CURSOR",
        help="go on after an earlier page: the value it printed (next_before with --json)",
    )
    threads_parser.set_defaults(run=_run_threads, parser=threads_parser)


def _run_async(label: str, coro: Coroutine[Any, Any, _T]) -> _T:
    try:
        with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
            return runner.run(coro)
    except (CheckpointerError, psycopg.Error, ValueError, OSError) as e:
        sys.stderr.write(f"opc {label}: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write(f"opc {label}: interrupted\n")
        sys.exit(130)


@contextmanager
def _warnings_on_stderr(label: str, logger: str) -> Generator[None]:
    """Print the warnings of ``logger``, which the library's own handler drops."""
    handler = logging.StreamHandler()
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter(f"opc {label}: %(message)s"))
    log = logging.getLogger(logger)
    log.addHandler(handler)
    try:
        yield
    finally:
        log.removeHandler(handler)


def _print(text: str, *, failed: bool) -> None:
    """Write the result of a command. One that ``failed`` still says so in its exit code when
    nobody reads the result."""
    with suppress(BrokenPipeError) if failed else nullcontext():
        sys.stdout.write(f"{text}\n")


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
    with _warnings_on_stderr("setup", _migrations.__name__):
        result = _run_async("setup", _setup(args.conninfo, conn_kwargs=conn_kwargs))

    if args.as_json:
        sys.stdout.write(f"{json.dumps(result, indent=2)}\n")
    else:
        sys.stdout.write(
            "Schema is up to date "
            + f"(checkpoint_migrations={result['checkpoint_migrations_head']}, "
            + f"opc_migrations={result['opc_migrations_head']}).\n"
        )


def _run_sweep(args: argparse.Namespace, sweep_parser: argparse.ArgumentParser) -> None:
    from open_postgres_checkpointer import aio

    try:
        older_than = parse_duration(args.older_than)
    except ValueError as e:
        sweep_parser.error(str(e))
    if args.batch_size < 1:
        sweep_parser.error("--batch-size must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        sweep_parser.error("--max-threads must be at least 1")
    metadata_filter = _filter_from_args(args, sweep_parser)
    conn_kwargs = _conn_kwargs_from_args(args, sweep_parser)

    with _warnings_on_stderr("sweep", aio.__name__):
        summary = _run_async(
            "sweep",
            _sweep(
                args.conninfo,
                older_than=older_than,
                batch_size=args.batch_size,
                max_threads=args.max_threads,
                dry_run=args.dry_run,
                metadata_filter=metadata_filter,
                conn_kwargs=conn_kwargs,
            ),
        )
    if args.as_json:
        sys.stdout.write(f"{json.dumps(summary.to_dict(), indent=2)}\n")
    else:
        sys.stdout.write(f"{summary.format_text()}\n")


def _run_usage(args: argparse.Namespace) -> None:
    if args.top is not None and args.top < 1:
        args.parser.error("--top must be at least 1")
    report = _run_async(
        "usage",
        _usage(
            args.conninfo,
            thread_ids=args.thread_ids,
            top=args.top,
            conn_kwargs=_conn_kwargs_from_args(args, args.parser),
        ),
    )
    text = json.dumps(report, indent=2) if args.as_json else _format_usage(report)
    sys.stdout.write(f"{text}\n")


async def _seed_heads(
    conn_string: str,
    *,
    max_threads: int | None,
    after_thread: str | None,
    dry_run: bool,
    conn_kwargs: Mapping[str, Any] | None,
) -> dict[str, Any]:
    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.ext import aseed_thread_heads

    seeded = 0
    more = True
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        conn_string, min_size=1, max_size=1, conn_kwargs=conn_kwargs
    ) as saver:
        while more and (max_threads is None or max_threads > 0):
            report = await aseed_thread_heads(
                saver,
                max_threads=min(max_threads or _SEED_BATCH, _SEED_BATCH),
                after_thread=after_thread,
                dry_run=dry_run,
            )
            seeded += len(report.thread_ids)
            more = report.more
            if report.last_thread_id is not None:
                after_thread = report.last_thread_id
            if max_threads is not None:
                max_threads -= _SEED_BATCH
    return {
        "seeded": seeded,
        "more": more,
        "last_thread_id": after_thread,
        "dry_run": dry_run,
    }


def _run_seed_heads(args: argparse.Namespace) -> None:
    if args.max_threads is not None and args.max_threads < 1:
        args.parser.error("--max-threads must be at least 1")
    summary = _run_async(
        "seed-heads",
        _seed_heads(
            args.conninfo,
            max_threads=args.max_threads,
            after_thread=args.after_thread,
            dry_run=args.dry_run,
            conn_kwargs=_conn_kwargs_from_args(args, args.parser),
        ),
    )
    if args.as_json:
        sys.stdout.write(f"{json.dumps(summary, indent=2)}\n")
        return
    did = "Dry run: would seed" if args.dry_run else "Seeded"
    sys.stdout.write(f"{did} {summary['seeded']} thread(s).\n")
    if summary["more"]:
        sys.stdout.write(
            "More threads remain; pass "
            + f"--after-thread={shlex.quote(summary['last_thread_id'])} to continue.\n"
        )


def _run_export(args: argparse.Namespace) -> None:
    with _interrupt_blocking_io():
        summary = _run_async(
            "export",
            _export(
                args.conninfo,
                thread_id=args.thread_id,
                output=args.output,
                force=args.force,
                conn_kwargs=_conn_kwargs_from_args(args, args.parser),
            ),
        )
    text = (
        json.dumps(summary, indent=2)
        if args.as_json
        else f"Exported thread {args.thread_id!r} to {args.output} "
        + f"({summary['bytes']} bytes)."
    )
    (sys.stderr if args.output == "-" else sys.stdout).write(f"{text}\n")


def _run_import(args: argparse.Namespace) -> None:
    with _interrupt_blocking_io():
        summary = _run_async(
            "import",
            _import(
                args.conninfo,
                source=args.input,
                target_thread_id=args.target_thread_id,
                conn_kwargs=_conn_kwargs_from_args(args, args.parser),
            ),
        )
    text = json.dumps(summary, indent=2) if args.as_json else summary["thread_id"]
    sys.stdout.write(f"{text}\n")


def _run_inspect(args: argparse.Namespace) -> None:
    with _interrupt_blocking_io():
        report = _run_async("inspect", _inspect(args.file))
    text = json.dumps(report, indent=2) if args.as_json else _format_inspection(report)
    sys.stdout.write(f"{text}\n")


def _run_verify(args: argparse.Namespace) -> None:
    if args.max_threads is not None and args.max_threads < 1:
        args.parser.error("--max-threads must be at least 1")
    if args.thread_ids is not None and not (
        args.max_threads is None and args.after_thread is None
    ):
        args.parser.error(
            "--thread-id cannot be combined with --max-threads or --after-thread"
        )
    report = _run_async(
        "verify",
        _verify(
            args.conninfo,
            thread_ids=args.thread_ids,
            after_thread=args.after_thread,
            max_threads=args.max_threads,
            conn_kwargs=_conn_kwargs_from_args(args, args.parser),
        ),
    )
    text = (
        json.dumps(report, indent=2) if args.as_json else _format_verification(report)
    )
    _print(text, failed=bool(report["problems"]))
    if report["problems"]:
        sys.exit(1)


def _run_digest(args: argparse.Namespace) -> None:
    if args.max_threads is not None and args.max_threads < 1:
        args.parser.error("--max-threads must be at least 1")
    if args.thread_ids is not None and not (
        args.max_threads is None and args.after_thread is None
    ):
        args.parser.error(
            "--thread-id cannot be combined with --max-threads or --after-thread"
        )
    complete = _run_async(
        "digest",
        _digest(
            args.conninfo,
            thread_ids=args.thread_ids,
            after_thread=args.after_thread,
            max_threads=args.max_threads,
            conn_kwargs=_conn_kwargs_from_args(args, args.parser),
        ),
    )
    if not complete:
        sys.exit(1)


def _run_archive(args: argparse.Namespace) -> None:
    parser: argparse.ArgumentParser = args.parser
    try:
        older_than = parse_duration(args.older_than)
    except ValueError as e:
        parser.error(str(e))
    if args.max_threads is not None and args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    summary = _run_async(
        "archive",
        _archive(
            args.conninfo,
            older_than=older_than,
            output_dir=args.output_dir,
            metadata_filter=_filter_from_args(args, parser),
            max_threads=args.max_threads,
            conn_kwargs=_conn_kwargs_from_args(args, parser),
        ),
    )
    if args.as_json:
        text = json.dumps(summary, indent=2)
    else:
        text = "\n".join(
            [
                f"Archived {len(summary['archived'])} thread(s) to {args.output_dir} "
                + f"(kept={len(summary['kept'])}, failed={len(summary['failed'])}, "
                + f"more={str(summary['more']).lower()}).",
                *(f"Failed, not deleted: {t!r}" for t in summary["failed"]),
            ]
        )
    sys.stdout.write(f"{text}\n")


def _run_thin(args: argparse.Namespace) -> None:
    from open_postgres_checkpointer.ext import retention

    parser: argparse.ArgumentParser = args.parser
    try:
        older_than = parse_duration(args.older_than)
    except ValueError as e:
        parser.error(str(e))
    if args.keep_last < 1:
        parser.error("--keep-last must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    coro = _thin(
        args.conninfo,
        older_than=older_than,
        keep_last=args.keep_last,
        metadata_filter=_filter_from_args(args, parser),
        max_threads=args.max_threads,
        after_thread=args.after_thread,
        conn_kwargs=_conn_kwargs_from_args(args, parser),
    )
    # names the threads that can fail again on every run
    with _warnings_on_stderr("thin", retention.__name__):
        summary = _run_async("thin", coro)
    text = (
        json.dumps(asdict(summary), indent=2) if args.as_json else summary.format_text()
    )
    sys.stdout.write(f"{text}\n")


def _run_prune(args: argparse.Namespace) -> None:
    from open_postgres_checkpointer.ext import age

    parser: argparse.ArgumentParser = args.parser
    if args.older_than.strip().isdecimal():
        # seconds to the other commands; here a forgotten unit deletes nearly all history
        parser.error("--older-than needs a unit: write 30d for 30 days")
    try:
        older_than = parse_duration(args.older_than)
    except ValueError as e:
        parser.error(str(e))
    if args.keep_last < 1:
        parser.error("--keep-last must be at least 1")
    if args.max_threads is not None and args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    paged = args.max_threads is not None or args.after_thread is not None
    if args.thread_ids is not None and paged:
        parser.error("--thread-id takes neither --max-threads nor --after-thread")
    coro = _prune(
        args.conninfo,
        older_than=older_than,
        keep_last=args.keep_last,
        thread_ids=args.thread_ids,
        metadata_filter=_filter_from_args(args, parser),
        max_threads=args.max_threads,
        after_thread=args.after_thread,
        conn_kwargs=_conn_kwargs_from_args(args, parser),
    )
    # names the threads that will fail again on every run
    with _warnings_on_stderr("prune", age.__name__):
        summary = _run_async("prune", coro)
    text = (
        json.dumps(asdict(summary), indent=2) if args.as_json else summary.format_text()
    )
    sys.stdout.write(f"{text}\n")


def _run_delete(args: argparse.Namespace) -> None:
    metadata_filter = _filter_from_args(args, args.parser)
    conn_kwargs = _conn_kwargs_from_args(args, args.parser)
    result = _run_async(
        "delete",
        _delete(
            args.conninfo,
            thread_ids=args.thread_ids,
            yes=args.yes,
            conn_kwargs=conn_kwargs,
        )
        if metadata_filter is None
        else _delete_matching(
            args.conninfo,
            metadata_filter=metadata_filter,
            yes=args.yes,
            conn_kwargs=conn_kwargs,
        ),
    )
    verb = "Deleted" if args.yes else "Would delete"
    text = (
        json.dumps(result, indent=2)
        if args.as_json
        else "\n".join(
            f"{verb} thread {t['thread_id']!r}"
            + (f": {t['rows']} row(s)." if "rows" in t else ".")
            for t in result["threads"]
        )
        or "No thread matches."
    )
    failed = result.get("failed")
    refused = not (args.yes or args.dry_run)
    _print(text, failed=bool(failed) or refused)
    if failed:
        names = ", ".join(map(repr, failed))
        with suppress(BrokenPipeError):
            sys.stderr.write(f"opc delete: not deleted, run it again: {names}\n")
        sys.exit(1)
    if refused:
        with suppress(BrokenPipeError):
            sys.stderr.write("opc delete: nothing was deleted; pass --yes to delete\n")
        sys.exit(2)


def _run_status(args: argparse.Namespace) -> None:
    status = _run_async(
        "status",
        _status(args.conninfo, conn_kwargs=_conn_kwargs_from_args(args, args.parser)),
    )
    text = (
        json.dumps(status.to_dict(), indent=2)
        if args.as_json
        else _format_status(status)
    )
    _print(text, failed=not status.ok)
    if not status.ok:
        sys.exit(1)


def _run_threads(args: argparse.Namespace) -> None:
    parser: argparse.ArgumentParser = args.parser
    if args.limit < 1:
        parser.error("--limit must be at least 1")
    before: tuple[str, str] | None = None
    if args.before is not None:
        try:
            match json.loads(args.before):
                case [str(checkpoint_id), str(thread_id)] if checkpoint_id:
                    before = (checkpoint_id, thread_id)
                case _:
                    raise ValueError
        except ValueError:
            parser.error(
                f"--before must be the value an earlier page printed; got {args.before!r}"
            )
    page = _run_async(
        "threads",
        _threads(
            args.conninfo,
            metadata_filter=_filter_from_args(args, parser),
            before=before,
            limit=args.limit,
            conn_kwargs=_conn_kwargs_from_args(args, parser),
        ),
    )
    if args.as_json:
        sys.stdout.write(f"{json.dumps(page, indent=2)}\n")
        return
    # quoted, so no thread ID or metadata reaches the terminal as a control sequence
    for t in page["threads"]:
        sys.stdout.write(
            f"{t['created_at']}  {t['checkpoint_id']}  {t['thread_id']!r}  "
            + f"{json.dumps(t['metadata'])}\n"
        )
    if page["next_before"] is not None:
        sys.stdout.write(
            "More threads remain; repeat the command with "
            + f"--before={shlex.quote(page['next_before'])} to continue.\n"
        )


@_console.quiet_on_closed_pipe()
def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for ``opc`` and ``python -m open_postgres_checkpointer``."""
    _console.escape_stdout()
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
    if "conninfo" in args:
        try:
            _console.check_conninfo(args.conninfo)
        except (psycopg.Error, ValueError) as e:
            sys.stderr.write(f"opc {args.command}: {e}\n")
            sys.exit(1)
    if args.command == "setup":
        _run_setup(args, setup_parser)
    elif args.command == "sweep":
        _run_sweep(args, sweep_parser)
    else:
        args.run(args)


if __name__ == "__main__":
    main()
