"""tests/corpus/ours/generate.py adds scenarios and never rewrites a frozen one.

Both tests run the generator against a copy of the corpus in a temp dir, never the
committed files.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest

from .corpus.ours import generate

_OURS = Path(generate.__file__).resolve().parent
_FROZEN = ["chat.jsonl", "delta.jsonl", "subgraph.jsonl", "provenance.json"]


def _copy(tmp_path: Path, names: list[str]) -> dict[str, bytes]:
    for name in names:
        shutil.copyfile(_OURS / name, tmp_path / name)
    return {name: (tmp_path / name).read_bytes() for name in names}


async def test_every_file_present_refuses_before_starting_a_container(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    before = _copy(tmp_path, _FROZEN)

    def no_container(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("started a container to regenerate a frozen corpus")

    monkeypatch.setattr(generate, "_THIS_DIR", tmp_path)
    monkeypatch.setattr(generate, "PostgresContainer", no_container)
    with pytest.raises(SystemExit, match="already exists"):
        await generate.main()
    assert {name: (tmp_path / name).read_bytes() for name in _FROZEN} == before


@pytest.mark.integration
async def test_adding_a_scenario_keeps_the_frozen_files(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # subgraph.jsonl missing stands in for a newly added scenario
    kept = ["chat.jsonl", "delta.jsonl", "provenance.json"]
    before = _copy(tmp_path, kept)
    old = json.loads(before["provenance.json"])

    monkeypatch.setattr(generate, "_THIS_DIR", tmp_path)
    await generate.main()

    assert (tmp_path / "chat.jsonl").read_bytes() == before["chat.jsonl"]
    assert (tmp_path / "delta.jsonl").read_bytes() == before["delta.jsonl"]
    new = json.loads((tmp_path / "provenance.json").read_text(encoding="utf-8"))
    # what the frozen files were written with stays recorded as it was
    assert {k: v for k, v in new.items() if k != "scenarios"} == {
        k: v for k, v in old.items() if k != "scenarios"
    }
    assert {s: new["scenarios"][s] for s in old["scenarios"] if s != "subgraph"} == {
        s: e for s, e in old["scenarios"].items() if s != "subgraph"
    }
    [entry] = new["scenarios"]["subgraph"]
    assert entry["thread"] == "ours-subgraph"
    assert entry["open_postgres_checkpointer"] == generate.__version__
    kinds = {
        json.loads(line)["kind"]
        for line in (tmp_path / "subgraph.jsonl")
        .read_text(encoding="utf-8")
        .splitlines()
    }
    assert {"checkpoint", "patch", "read", "delta_history"} <= kinds
