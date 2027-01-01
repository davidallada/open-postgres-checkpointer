"""The version 2 export bundle (ADR-0052): its bytes, and what the reader refuses.

The streams here are built by hand from the format ADR-0052 documents, never by the
exporter, so a change to either side's reading of the format fails a test.
"""

from __future__ import annotations

import asyncio
import gzip
import json
import struct
import sys
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer.ext import aimport_thread_stream, portability

from .conftest import stub_saver

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Iterator


def record(header: dict[str, Any], payload: bytes = b"") -> bytes:
    """One record: the header's length, the header, then ``size`` bytes of value."""
    text = json.dumps(header).encode()
    return struct.pack(">I", len(text)) + text + payload


THREAD = record({"kind": "thread", "format_version": 2, "thread_id": "t"})
CHECKPOINT_FIELDS: dict[str, Any] = {
    "kind": "checkpoint",
    "checkpoint_ns": "",
    "checkpoint_id": "01",
    "parent_checkpoint_id": None,
    "type": None,
    "checkpoint": {"id": "01", "v": 4},
    "metadata": {"step": 0},
}
CHECKPOINT = record(CHECKPOINT_FIELDS)
BLOB_FIELDS: dict[str, Any] = {
    "kind": "blob",
    "checkpoint_ns": "",
    "channel": "ch",
    "version": "1",
    "type": "msgpack",
    "size": 3,
}
BLOB = record(BLOB_FIELDS, b"\x00\x01\xff")
WRITE_FIELDS: dict[str, Any] = {
    "kind": "write",
    "checkpoint_ns": "",
    "checkpoint_id": "01",
    "task_id": "task",
    "task_path": "",
    "idx": 0,
    "channel": "ch",
    "type": "msgpack",
    "size": 1,
}
WRITE = record(WRITE_FIELDS, b"x")


def end(checkpoints: int, blobs: int, writes: int) -> bytes:
    return record(
        {"kind": "end", "checkpoints": checkpoints, "blobs": blobs, "writes": writes}
    )


GOOD = THREAD + CHECKPOINT + BLOB + WRITE + end(1, 1, 1)


def frame(content: bytes) -> bytes:
    return zstd.compress(content, options={zstd.CompressionParameter.checksum_flag: 1})


def _corrupt_content() -> bytes:
    """A frame that still parses, whose content no longer matches its checksum."""
    good = frame(GOOD)
    return good[:-1] + bytes([good[-1] ^ 0xFF])


async def _import(chunks: Iterable[bytes] | AsyncIterator[bytes]) -> str:
    async with stub_saver() as saver:
        return await aimport_thread_stream(saver, chunks)


@pytest.mark.parametrize(
    ("data", "match"),
    [
        pytest.param(b"", "truncated", id="empty"),
        pytest.param(frame(GOOD)[:-6], "truncated", id="cut-inside-the-frame"),
        pytest.param(b"not zstd at all", "invalid export bundle", id="not-zstd"),
        pytest.param(_corrupt_content(), "invalid export bundle", id="bad-checksum"),
        pytest.param(frame(GOOD) + b"x", "after its end", id="trailing-byte"),
        pytest.param(frame(GOOD) + frame(GOOD), "after its end", id="second-frame"),
        pytest.param(
            frame(GOOD + BLOB), "after its end", id="record-after-the-end-record"
        ),
        pytest.param(
            frame(GOOD + b"x"), "after its end", id="byte-after-the-end-record"
        ),
        pytest.param(
            frame(GOOD + BLOB[:-1]),
            "after its end",
            id="cut-record-after-the-end-record",
        ),
        pytest.param(
            frame(THREAD + CHECKPOINT + BLOB + WRITE), "no end record", id="no-end"
        ),
        pytest.param(
            frame(THREAD + CHECKPOINT + end(1, 1, 0)), "end record counts", id="counts"
        ),
        pytest.param(frame(GOOD[:-2]), "no end record", id="cut-record"),
        pytest.param(
            frame(CHECKPOINT + end(1, 0, 0)), "does not start with", id="no-thread"
        ),
        pytest.param(
            frame(
                record({"kind": "thread", "format_version": 3, "thread_id": "t"})
                + end(0, 0, 0)
            ),
            "unsupported export bundle format_version 3",
            id="version",
        ),
        pytest.param(
            frame(THREAD + THREAD + end(0, 0, 0)), "unknown record", id="two-threads"
        ),
        pytest.param(
            frame(THREAD + record({"kind": "surprise"}) + end(0, 0, 0)),
            "unknown record",
            id="unknown-kind",
        ),
        pytest.param(
            frame(THREAD + struct.pack(">I", 4) + b"\xff\xff{}" + end(0, 0, 0)),
            "invalid export bundle",
            id="header-not-json",
        ),
        pytest.param(
            frame(
                THREAD + struct.pack(">I", 400_000) + b"[" * 200_000 + b"]" * 200_000
            ),
            "invalid export bundle",
            id="header-nested-too-deep",
        ),
        pytest.param(
            frame(THREAD + record({**BLOB_FIELDS, "size": -1}) + end(0, 1, 0)),
            "'size'",
            id="negative-size",
        ),
        pytest.param(
            frame(THREAD + record({**WRITE_FIELDS, "size": 1 << 40})),
            rf"write \(.*\) holds a value of {1 << 40} bytes",
            id="write-too-large",
        ),
        pytest.param(
            frame(THREAD + record({**CHECKPOINT_FIELDS, "size": 1 << 40})),
            f"a 'checkpoint' record has a value of {1 << 40} bytes",
            id="checkpoint-with-a-value",
        ),
        pytest.param(
            frame(THREAD + record({**WRITE_FIELDS, "size": None}) + end(0, 0, 1)),
            "'size'",
            id="write-without-value",
        ),
        pytest.param(
            frame(THREAD + record({**CHECKPOINT_FIELDS, "metadata": 1}) + end(1, 0, 0)),
            "'metadata'",
            id="field-type",
        ),
        pytest.param(
            frame(
                THREAD
                + record({**CHECKPOINT_FIELDS, "checkpoint": {"id": "02"}})
                + end(1, 0, 0)
            ),
            "holds a checkpoint with id",
            id="id-mismatch",
        ),
        pytest.param(
            frame(
                THREAD
                + record({**BLOB_FIELDS, "type": "opc:zstd:msgpack"}, b"abc")
                + end(0, 1, 0)
            ),
            "non-portable encoding",
            id="opc-blob",
        ),
        pytest.param(
            frame(
                THREAD
                + record({**WRITE_FIELDS, "type": "opc:zstd:msgpack"}, b"x")
                + end(0, 0, 1)
            ),
            "non-portable encoding",
            id="opc-write",
        ),
    ],
)
@pytest.mark.parametrize("chunk", [1, 1 << 20], ids=["bytewise", "whole"])
async def test_a_damaged_stream_is_refused_before_the_database(
    data: bytes, match: str, chunk: int
) -> None:
    with pytest.raises(ValueError, match=match):
        await _import([data[i : i + chunk] for i in range(0, len(data), chunk)])


async def test_a_value_too_large_for_a_statement_is_named_before_the_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(portability, "_VALUE_LIMIT", 2)
    with pytest.raises(ValueError, match=r"'ch', '1'\) .* 3 bytes; .* 1 GiB"):
        await _import([frame(GOOD)])


async def test_a_version_1_bundle_is_named_as_one() -> None:
    with pytest.raises(ValueError, match=r"ThreadExport\.from_bytes"):
        await _import([gzip.compress(b"{}")])


@pytest.mark.parametrize("data", [b"bytes", bytearray(b"bytes"), "text"])
async def test_one_bytes_value_is_refused_as_the_chunks(data: Any) -> None:
    with pytest.raises(TypeError, match="iterable of bytes chunks"):
        await _import(data)


@pytest.mark.parametrize(
    "start",
    [
        pytest.param(record({**BLOB_FIELDS, "size": 1 << 40}), id="value"),
        pytest.param(struct.pack(">I", 0xFFFF_FFFF), id="header"),
    ],
)
async def test_a_record_larger_than_an_import_takes_is_refused_at_its_length(
    start: bytes,
) -> None:
    """Zeros compress to almost nothing, so a small file that announces a huge record would
    otherwise be held in memory for as long as it goes on."""
    taken = 0

    def chunks() -> Iterator[bytes]:
        nonlocal taken
        packer = zstd.ZstdCompressor()
        yield packer.compress(THREAD + start) + packer.flush(packer.FLUSH_BLOCK)
        for _ in range(4):
            taken += 1
            yield packer.compress(bytes(1 << 24)) + packer.flush(packer.FLUSH_BLOCK)

    with pytest.raises(ValueError, match="export bundle"):
        await _import(chunks())
    assert taken == 0, f"{taken * 16} MiB of one record were read before it was refused"


async def test_an_iterable_may_block_on_the_loop_when_its_iteration_starts() -> None:
    """``aimport_thread_stream``: "A plain iterable is read on a worker thread, since it may
    block". So may its ``__iter__``: a call on a sync saver waits for this loop."""
    loop = asyncio.get_running_loop()

    async def read() -> bytes:
        return b"not a bundle"

    class Bundle:
        def __iter__(self) -> Iterator[bytes]:
            reading = asyncio.run_coroutine_threadsafe(read(), loop)
            return iter([reading.result(timeout=10)])  # on the loop it never ends

    with pytest.raises(ValueError, match="invalid export bundle"):
        await _import(Bundle())


async def test_a_refused_import_closes_the_generator_it_read() -> None:
    """An ``aexport_thread_stream`` passed in has a pooled connection and its snapshot until
    it is closed. The name and the traceback here keep it from the garbage collector."""
    closed = False

    async def chunks() -> AsyncIterator[bytes]:
        nonlocal closed
        try:
            yield b"not a bundle"
            yield b"never read"
        finally:
            closed = True

    source = chunks()
    with pytest.raises(ValueError, match="invalid export bundle"):
        await _import(source)
    assert closed


async def test_a_refused_import_leaves_an_open_stream_to_its_caller() -> None:
    """Such as an async file or socket that the caller opened, and closes itself."""

    class Stream:
        closed = False

        def __aiter__(self) -> Stream:
            return self

        async def __anext__(self) -> bytes:
            return b"not a bundle"

        async def aclose(self) -> None:
            self.closed = True

    stream = Stream()
    with pytest.raises(ValueError, match="invalid export bundle"):
        await _import(stream)
    assert not stream.closed
