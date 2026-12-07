"""HEAD's saver with no ``patch_config`` writes exactly the rows the saver wrote before
``PatchConfig`` existed (AGENTS.md: "Defaults stay byte-identical").

tests/corpus/defaults/rows.jsonl came from origin/main's saver; its generator's docstring
says how. Fix the saver, never regenerate the rows to make this pass.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from ..corpus.defaults import generate as defaults

pytestmark = pytest.mark.integration

_ROWS = Path(defaults.__file__).with_name("rows.jsonl")


async def test_default_saver_writes_the_rows_it_wrote_before_patch_config(
    fresh_db: str,
) -> None:
    expected = _ROWS.read_text(encoding="utf-8").splitlines()
    # the rows exercise every default: plain, compressed full copy, patch
    types = {json.loads(line).get("type") for line in expected}
    assert {"msgpack", "opc:zstd:msgpack", "opc:zstd-patch:msgpack"} <= types

    async with AsyncOpenPostgresCheckpointer.from_conn_string(fresh_db) as saver:
        await saver.setup()
        await defaults.drive(saver)

    assert await defaults.dump(fresh_db) == expected
