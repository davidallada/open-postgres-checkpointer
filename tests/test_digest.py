# pyright: reportPrivateUsage=false
"""What ``ext.athread_digest`` hashes of a row, without a database."""

from __future__ import annotations

import hashlib
from typing import Any

from open_postgres_checkpointer.ext import (
    ExportedBlob,
    ExportedCheckpoint,
    ExportedWrite,
    digest,
)


def test_bytes_moved_between_columns_or_rows_change_the_hash() -> None:
    rows = [
        ExportedBlob("", "ab", "c", "t", b"xy"),
        ExportedBlob("", "a", "bc", "t", b"xy"),
        ExportedBlob("a", "", "bc", "t", b"xy"),
        ExportedBlob("", "ab", "c", "tx", b"y"),
        ExportedBlob("", "ab", "c", "t", b""),
        ExportedBlob("", "ab", "c", "t", None),
        ExportedBlob("", "ab", "c", "t", b"\x00"),
        ExportedWrite("", "c", "a", "b", 1, "m", None, b""),
        ExportedWrite("", "c", "a", "b", 1, "m", "", b""),
        ExportedWrite("", "c", "ab", "", 1, "m", "", b""),
        ExportedWrite("", "c", "a", "b", 11, "", "", b""),
        ExportedCheckpoint("", "c", None, "p", {}, {}),
        ExportedCheckpoint("", "c", "p", None, {}, {}),
        ExportedCheckpoint("", "c", None, "p", {"a": 1}, {}),
        ExportedCheckpoint("", "c", None, "p", {}, {"a": 1}),
    ]
    assert len({digest._row_hash(row) for row in rows}) == len(rows)


def test_the_layout_is_the_one_adr_0071_describes() -> None:
    def framed(*fields: bytes | None) -> bytes:
        return hashlib.sha256(
            b"".join(
                b"\x00" if f is None else b"\x01" + len(f).to_bytes(8, "big") + f
                for f in fields
            )
        ).digest()

    checkpoint: dict[str, Any] = {"b": 1, "a": {"d": "é", "c": 1.0}}
    rows = [
        ExportedCheckpoint("", "c1", None, None, checkpoint, {}),
        ExportedBlob("ns", "é", "1", "msgpack", b"v"),
        ExportedWrite("ns", "c1", "t", "~p", -1, "m", "json", b"w"),
    ]
    text = b'{"a":{"c":1.0,"d":"\\u00e9"},"b":1}'
    hashes = [
        framed(b"checkpoint", b"", b"c1", None, None, text, b"{}"),
        framed(b"blob", b"ns", "é".encode(), b"1", b"msgpack", b"v"),
        framed(b"write", b"ns", b"c1", b"t", b"~p", b"-1", b"m", b"json", b"w"),
    ]
    assert [digest._row_hash(row) for row in rows] == hashes

    whole = "sha256:v1:" + hashlib.sha256(b"".join(sorted(hashes))).hexdigest()
    assert digest._digest(hashes) == digest._digest(hashes[::-1]) == whole
    assert digest._digest([]) is None
