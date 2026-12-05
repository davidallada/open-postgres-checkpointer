"""The write-ordering scenarios, re-run on our lock-free saver against Postgres.

``tests/ordering/test_write_ordering_trace.py`` found, on a lock-free in-memory saver, that
no single run's history depends on write order, so the saver needs no per-thread gate
(``docs/design/write-ordering.md``). This runs the same scenarios and durabilities on
our saver, where every call is a real round trip to Postgres plus a seeded number of
event-loop yields before it, and compares each history with the ordered in-memory saver's.
Single runs must match; two concurrent runs on one thread, with and without interrupts,
are recorded only: they fork the thread, which the fence decides, not write order.

The yields are seeded but Postgres latency is not, so the interleavings differ from run to
run: a real ordering bug would show up intermittently here, never as a reliable failure.
"""

from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    ThreadConflictError,
)

# private, but they are the trace's scenario table, drivers and runner; one copy keeps
# both modules running the same scenarios
from ..ordering.test_write_ordering_trace import (
    _CONFIG,
    _RESUMES,
    _SCENARIOS,
    _interrupts,
    _linear,
    _run,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
    )

    from ..ordering.test_write_ordering_trace import Durability

pytestmark = pytest.mark.integration

_SEEDS = range(5)
_MAX_YIELDS = 8


async def _concurrent_fenced(
    app: Any, inputs: list[Any], durability: Durability
) -> None:
    """Run the inputs concurrently; a run the fence refuses is an outcome, not a failure."""
    outcomes = await asyncio.gather(
        *(app.ainvoke(item, _CONFIG, durability=durability) for item in inputs),
        return_exceptions=True,
    )
    for outcome in outcomes:
        if isinstance(outcome, BaseException) and not isinstance(
            outcome, ThreadConflictError
        ):
            raise outcome


# Two runs on one thread fork it; the fence refuses the run whose head moved, so the
# concurrent scenarios use _concurrent_fenced. Concurrent runs that interrupt were not
# in the in-memory trace.
_SCENARIOS_HERE = {
    **_SCENARIOS,
    "concurrent": (_linear, _SCENARIOS["concurrent"][1], _concurrent_fenced),
    "concurrent_interrupts": (_interrupts, _RESUMES[:2], _concurrent_fenced),
}
_SINGLE_RUN = sorted(s for s in _SCENARIOS_HERE if not s.startswith("concurrent"))


class _Jittered(AsyncOpenPostgresCheckpointer):
    """Our saver with a seeded number of event-loop yields before each call."""

    rng: random.Random

    async def _latency(self) -> None:
        for _ in range(self.rng.randint(0, _MAX_YIELDS)):
            await asyncio.sleep(0)

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        await self._latency()
        return await super().aput(config, checkpoint, metadata, new_versions)

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        await self._latency()
        await super().aput_writes(config, writes, task_id, task_path)

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        await self._latency()
        return await super().aget_tuple(config)


@pytest.fixture
async def saver(fresh_db: str) -> AsyncIterator[_Jittered]:
    async with _Jittered.from_conn_string(fresh_db) as s:
        await s.setup()
        yield s


async def _differing_runs(
    saver: _Jittered, scenario: str, durability: Durability
) -> int:
    reference = await _run(_SCENARIOS_HERE[scenario], durability, InMemorySaver())
    differing = 0
    for seed in _SEEDS:
        saver.rng = random.Random(seed)
        await saver.adelete_thread("t")
        history = await _run(_SCENARIOS_HERE[scenario], durability, saver)
        assert history, (scenario, durability, seed)  # the run reached the database
        differing += history != reference
    return differing


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("scenario", _SINGLE_RUN)
async def test_a_single_run_history_matches_the_ordered_savers(
    saver: _Jittered, scenario: str, durability: Durability
) -> None:
    differing = await _differing_runs(saver, scenario, durability)
    print(f"[ordering-pg] {scenario}/{durability}: {differing}/{len(_SEEDS)} differ")  # noqa: T201

    assert differing == 0


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("scenario", ["concurrent", "concurrent_interrupts"])
async def test_concurrent_runs_on_one_thread_are_recorded(
    saver: _Jittered, scenario: str, durability: Durability
) -> None:
    differing = await _differing_runs(saver, scenario, durability)
    # recorded, not asserted: a graph-level interleaving, which no saver orders
    print(f"[ordering-pg] {scenario}/{durability}: {differing}/{len(_SEEDS)} differ")  # noqa: T201


class _ReadBetweenPuts(_Jittered):
    """Orders two runs so the second reads the head between the first run's first two puts."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.reads = 0
        self.puts = 0
        self.first_put = asyncio.Event()
        self.second_read = asyncio.Event()

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        self.reads += 1
        if self.reads == 2:  # the second run's opening read waits for the first put
            await self.first_put.wait()
        found = await super().aget_tuple(config)
        if self.reads == 2:
            self.second_read.set()
        return found

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        self.puts += 1
        if self.puts == 2:  # the first run's second put waits for the second read
            await self.second_read.wait()
        stored = await super().aput(config, checkpoint, metadata, new_versions)
        if self.puts == 1:
            self.first_put.set()
        return stored


async def test_a_run_refused_by_the_fence_is_recorded_not_raised(fresh_db: str) -> None:
    async with _ReadBetweenPuts.from_conn_string(fresh_db) as s:
        await s.setup()
        s.rng = random.Random(0)
        history = await _run(_SCENARIOS_HERE["concurrent"], "sync", s)
    assert history  # the winning run's checkpoints are recorded
