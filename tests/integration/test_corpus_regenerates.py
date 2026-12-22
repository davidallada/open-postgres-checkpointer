"""Upstream's saver, run again now, still writes rows shaped like the committed corpus.

The corpus tests check the frozen bytes; they cannot see upstream start writing a new
envelope key, move a channel between inline and blob, write to other channels or change
a type tag. This re-runs ``tests/corpus/generate.py`` into a temp dir (never the
committed files) and compares each file's structure, never its bytes: ids, timestamps
and versions differ on every run. The weekly ``upstream-drift`` job runs it against
the newest upstream.
"""

from __future__ import annotations

import json
from collections import Counter
from typing import TYPE_CHECKING, Any

import pytest

from ..corpus import generate
from ..corpus._rows import CORPUS, read_rows

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.integration


def _shape(path: Path) -> Counter[tuple[Any, ...]]:
    out: Counter[tuple[Any, ...]] = Counter()
    for line in path.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        kind = row["kind"]
        if kind == "migration":
            out[kind, row["v"]] += 1
        elif kind == "checkpoint":
            out[
                kind,
                row["checkpoint_ns"].split(":")[0],
                # the format version: the saver's SQL depends on it
                row["checkpoint"]["v"],
                tuple(sorted(row["checkpoint"])),
                tuple(sorted(row["metadata"])),
                row["metadata"].get("source"),
                tuple(sorted(row["checkpoint"]["channel_values"])),
            ] += 1
        elif kind in ("blob", "write"):
            out[
                kind, row["checkpoint_ns"].split(":")[0], row["channel"], row["type"]
            ] += 1
        else:
            out[(kind,)] += 1
    return out


async def test_upstream_generator_still_writes_the_committed_shapes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(generate, "_THIS_DIR", tmp_path)
    await generate.main()

    provenance = json.loads((tmp_path / "provenance.json").read_text(encoding="utf-8"))
    assert {
        row["checkpoint"]["v"]
        for f in tmp_path.glob("*.jsonl")
        for row in read_rows(f)
        if row["kind"] == "checkpoint"
    } == {provenance["checkpoint_schema_envelope_v"]}

    committed = sorted(CORPUS.glob("*.jsonl"))
    assert committed
    diffs = [
        f"{f.name}: committed-only={dict(a - b)} fresh-only={dict(b - a)}"
        for f in committed
        if (a := _shape(f)) != (b := _shape(tmp_path / f.name))
    ]
    assert not diffs, "upstream now writes differently shaped rows:\n" + "\n".join(
        diffs
    )
