"""A checkpoint or a task's writes saved a second time, and a history whose parent has the
higher id: ours against LangGraph's in-memory saver (ADR-0099)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.base import WRITES_IDX_MAP
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.serde.types import ERROR, INTERRUPT, RESUME

from ._lifecycle import META, config, new_checkpoint

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import BaseCheckpointSaver, CheckpointTuple

    from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

pytestmark = pytest.mark.integration


async def _put(
    saver: BaseCheckpointSaver[Any],
    parent: RunnableConfig,
    checkpoint_id: str,
    step: int = 1,
) -> RunnableConfig:
    versions: Any = {"a": checkpoint_id}
    return await saver.aput(
        parent, new_checkpoint(checkpoint_id, {}, versions), {**META, "step": step}, {}
    )


async def _read(
    saver: BaseCheckpointSaver[Any], cfg: RunnableConfig
) -> CheckpointTuple:
    found = await saver.aget_tuple(cfg)
    assert found is not None
    return found


def _parent_id(found: CheckpointTuple) -> str | None:
    parent = found.parent_config
    return None if parent is None else parent.get("configurable", {})["checkpoint_id"]


def test_every_special_channel_has_a_negative_index() -> None:
    """The statement tells a special write from any other by the sign of its index."""
    assert all(idx < 0 for idx in WRITES_IDX_MAP.values())


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param(
            [("x", 1), (RESUME, "one")], [("x", 2), (RESUME, "two")], id="mixed"
        ),
        pytest.param([(RESUME, "one")], [("x", 2), (RESUME, "two")], id="then-mixed"),
        pytest.param([("x", 1), (RESUME, "one")], [(RESUME, "two")], id="then-special"),
        pytest.param([("x", 1)], [("x", 2)], id="ordinary"),
        pytest.param(
            [("x", 1), (INTERRUPT, "i")], [("x", 2), (ERROR, "e")], id="another-special"
        ),
        pytest.param(
            [("x", 1)],
            [(RESUME, "a"), ("x", 2), (RESUME, "b")],
            id="repeated-in-a-call",
        ),
    ],
)
async def test_only_the_special_writes_of_a_repeated_call_are_replaced(
    saver: AsyncOpenPostgresCheckpointer,
    first: list[tuple[str, Any]],
    second: list[tuple[str, Any]],
) -> None:
    got: list[Any] = []
    for each in (InMemorySaver(), saver):
        cfg = await _put(each, config("t"), "01")
        await each.aput_writes(cfg, first, "task")
        await each.aput_writes(cfg, second, "task")
        got.append((await _read(each, cfg)).pending_writes)
    memory, ours = got

    assert sorted(ours, key=str) == sorted(memory, key=str)


async def test_a_repeated_special_write_takes_its_new_place_in_the_order(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    got: list[Any] = []
    for each in (InMemorySaver(), saver):
        cfg = await _put(each, config("t"), "01")
        await each.aput_writes(cfg, [(INTERRUPT, "a")], "task-a", "~1")
        await each.aput_writes(cfg, [(INTERRUPT, "b")], "task-b", "~2")
        await each.aput_writes(cfg, [(INTERRUPT, "a")], "task-a", "~3")
        got.append((await _read(each, cfg)).pending_writes)

    assert got == [[("task-b", INTERRUPT, "b"), ("task-a", INTERRUPT, "a")]] * 2


async def test_a_checkpoint_saved_again_takes_its_new_parent(
    saver: AsyncOpenPostgresCheckpointer,
) -> None:
    for each in (InMemorySaver(), saver):
        root = await _put(each, config("t"), "01")
        await _put(each, root, "02")
        child = await _put(each, config("t", "02"), "03")
        await _put(each, root, "03", step=7)
        found = await _read(each, child)

        assert _parent_id(found) == "01"
        assert found.metadata.get("step") == 7


@pytest.mark.parametrize("under", ["its-own-config", "a-config-without-an-id"])
async def test_an_edited_checkpoint_keeps_its_parent(
    saver: AsyncOpenPostgresCheckpointer, under: str
) -> None:
    """A script that changes a stored checkpoint puts it back under the config it read."""
    root = await _put(saver, config("t"), "01")
    await saver.aput_writes(root, [("a", 1)], "task")
    child = await _put(saver, root, "02")
    found = await _read(saver, child)
    cfg = found.config if under == "its-own-config" else config("t")

    await saver.aput(cfg, found.checkpoint, {**found.metadata, "step": 7}, {})
    after = await _read(saver, child)
    history = await saver.aget_delta_channel_history(config=child, channels=["a"])

    assert (_parent_id(after), after.metadata.get("step")) == ("01", 7)
    assert history == {"a": {"writes": [("task", "a", 1)]}}


@pytest.mark.parametrize(
    "ids", [("9", "5"), ("9", "5", "7"), ("5", "9", "3", "7", "1")]
)
async def test_a_history_goes_on_past_a_parent_with_the_higher_id(
    saver: AsyncOpenPostgresCheckpointer, ids: tuple[str, ...]
) -> None:
    """Two hosts' clocks differ, or the ids are an application's own."""
    got: list[Any] = []
    for each in (InMemorySaver(), saver):
        cfg = config("t")
        for i in ids:
            cfg = await _put(each, cfg, i)
            await each.aput_writes(cfg, [("a", i)], f"task-{i}")
        got.append(await each.aget_delta_channel_history(config=cfg, channels=["a"]))
    memory, ours = got

    assert ours == memory
    assert [w[2] for w in ours["a"]["writes"]] == list(ids[:-1])


async def test_a_prune_keeps_what_a_history_past_a_higher_id_reads(
    ours: AsyncOpenPostgresCheckpointer,
) -> None:
    metadata: Any = {**META, "counters_since_delta_snapshot": {"a": [1, 1]}}
    cfg = config("t")
    for i in ("5", "9", "3", "7", "8"):
        cfg = await ours.aput(cfg, new_checkpoint(i, {}, {"a": i}), metadata, {"a": i})
        await ours.aput_writes(cfg, [("a", i)], f"task-{i}")
    # the thread's latest checkpoint, by id, is an ancestor of the last one
    want = await ours.aget_delta_channel_history(config=cfg, channels=["a"])

    await ours.aprune(["t"], keep_last=2)

    assert await ours.aget_delta_channel_history(config=cfg, channels=["a"]) == want
    assert [w[2] for w in want["a"]["writes"]] == ["5", "9", "3", "7"]
