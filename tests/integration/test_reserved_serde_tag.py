"""A serde whose type tag starts with ``opc:``, the prefix reserved for the saver's own tags.

Stored, such a value could never be read back (``decode`` refuses an unknown ``opc:`` tag),
and while ``rehydrate`` has patching off the put's retry kept it marked as ours, so the
database refused every retry and the call never returned (#115). The saver refuses the
value before anything is written.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, CheckpointerError

from ._lifecycle import config, counts, execute, new_checkpoint

pytestmark = pytest.mark.integration

# Long enough to tell a refusal from the retry loop that never ended.
_HANG_S = 10.0


class _ReservedTagSerde(JsonPlusSerializer):
    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        typ, raw = super().dumps_typed(obj)
        return "opc:" + typ, raw


@pytest.fixture(params=[False, True], ids=["patching-on", "patching-off"])
async def patching_off_db(db: str, request: Any) -> str:
    if request.param:
        await execute(db, "INSERT INTO opc_patching_off DEFAULT VALUES")
    return db


async def test_aput_refuses_a_serde_tag_in_the_reserved_prefix(
    patching_off_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        patching_off_db, serde=_ReservedTagSerde()
    ) as saver:
        put = saver.aput(
            config("t"), new_checkpoint("1", {"m": ["x"]}, {"m": "1"}), {}, {"m": "1"}
        )
        with pytest.raises(CheckpointerError, match="reserved"):
            await asyncio.wait_for(put, _HANG_S)

    assert set((await counts(patching_off_db, "t")).values()) == {0}


async def test_aput_writes_refuses_a_serde_tag_in_the_reserved_prefix(
    patching_off_db: str,
) -> None:
    async with AsyncOpenPostgresCheckpointer.from_conn_string(patching_off_db) as plain:
        parent = await plain.aput(config("t"), new_checkpoint("1", {}, {}), {}, {})
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        patching_off_db, serde=_ReservedTagSerde()
    ) as saver:
        writes = saver.aput_writes(parent, [("m", ["x"])], "task")
        with pytest.raises(CheckpointerError, match="reserved"):
            await asyncio.wait_for(writes, _HANG_S)

    assert (await counts(patching_off_db, "t"))["checkpoint_writes"] == 0
