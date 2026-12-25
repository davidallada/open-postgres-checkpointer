"""The write-ordering scenarios, re-run on our lock-free saver against Postgres.

``tests/ordering/test_write_ordering_trace.py`` found, on a lock-free in-memory saver, that
no single run's history depends on write order, so the saver needs no per-thread gate
(``docs/design/write-ordering.md``). This runs the same scenarios and durabilities on
our saver, where every call is a real round trip to Postgres plus a seeded number of
event-loop yields before it, and compares each history with the ordered in-memory saver's.
Single runs must match. Two concurrent runs on a new thread, with and without interrupts,
read no head, so their puts carry no token and the fence admits both: they fork the
thread, and only that no other error occurs is asserted. Two concurrent runs that both read
one head carry its token: the fence refuses exactly one, and the thread's history is the
winner's alone, as the ordered saver records the winner run by itself.

The yields are seeded but Postgres latency is not, so the interleavings differ from run to
run: a real ordering bug would show up intermittently here, never as a reliable failure.
"""

from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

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
    _sequential,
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


async def _fenced_outcomes(
    app: Any, inputs: list[Any], durability: Durability
) -> list[Any]:
    """Run the inputs concurrently and return each run's outcome: its final state, or the
    ThreadConflictError the fence refused it with. Any other error is raised."""
    outcomes = await asyncio.gather(
        *(app.ainvoke(item, _CONFIG, durability=durability) for item in inputs),
        return_exceptions=True,
    )
    for outcome in outcomes:
        if isinstance(outcome, BaseException) and not isinstance(
            outcome, ThreadConflictError
        ):
            raise outcome
    return outcomes


async def _concurrent_fenced(
    app: Any, inputs: list[Any], durability: Durability
) -> None:
    """Run the inputs concurrently; a run the fence refuses is an outcome, not a failure."""
    await _fenced_outcomes(app, inputs, durability)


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
async def jittered(fresh_db: str) -> AsyncIterator[_Jittered]:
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
    jittered: _Jittered, scenario: str, durability: Durability
) -> None:
    differing = await _differing_runs(jittered, scenario, durability)
    print(f"[ordering-pg] {scenario}/{durability}: {differing}/{len(_SEEDS)} differ")  # noqa: T201

    assert differing == 0


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("scenario", ["concurrent", "concurrent_interrupts"])
async def test_concurrent_runs_on_one_thread_complete_without_unexpected_errors(
    jittered: _Jittered, scenario: str, durability: Durability
) -> None:
    """Every run finishes or is refused by the fence; any other error fails the test,
    and each seed's run must reach the database. Both runs start on an empty thread, so
    their reads hand out no token and the fence admits both: they fork the thread (no
    seed was refused when last checked; the refusal itself is pinned by
    test_a_run_refused_by_the_fence_is_recorded_not_raised). How many histories differ
    from the ordered saver's is printed, not asserted: a graph-level interleaving no
    saver orders."""
    differing = await _differing_runs(jittered, scenario, durability)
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
        read = self.reads  # self.reads moves on while this read is in flight
        if read == 2:  # the second run's opening read waits for the first put
            await self.first_put.wait()
        found = await super().aget_tuple(config)
        if read == 2:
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
    """The second run reads the head between the first run's first two puts, so the two
    runs fork the thread: the fence admits one and refuses the other, and the harness
    records the refusal as an outcome while the winner's checkpoints are stored."""
    outcomes: list[Any] = []

    async def recorded(app: Any, inputs: list[Any], durability: Durability) -> None:
        async with asyncio.timeout(60):  # a hang guard, not a latency claim
            outcomes.extend(await _fenced_outcomes(app, inputs, durability))

    build, inputs, _ = _SCENARIOS_HERE["concurrent"]
    async with _ReadBetweenPuts.from_conn_string(fresh_db) as s:
        await s.setup()
        s.rng = random.Random(0)
        history = await _run((build, inputs, recorded), "sync", s)

    refused = [o for o in outcomes if isinstance(o, BaseException)]
    won = [o for o in outcomes if not isinstance(o, BaseException)]
    assert [type(o) for o in refused] == [ThreadConflictError], outcomes
    assert len(won) == 1, outcomes
    # the thread's newest checkpoint is the winner's final state
    assert history[0][0] == won[0]


class _Pair:
    """Holds the first to arrive until the second does; later ones pass."""

    def __init__(self) -> None:
        self._arrived = 0
        self._both = asyncio.Event()

    async def meet(self) -> None:
        self._arrived += 1
        if self._arrived == 2:
            self._both.set()
        await self._both.wait()


class _ReadBeforeEitherWrites(_Jittered):
    """After ``race()``, neither of two runs goes on from its read before both have read the
    one head, and neither puts a checkpoint before both are about to. A run that reads the
    other's finished step, stored as pending writes, takes it over, with its answer."""

    reads: _Pair | None = None
    puts: _Pair | None = None

    def race(self) -> None:
        self.reads, self.puts = _Pair(), _Pair()

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        found = await super().aget_tuple(config)
        if self.reads is not None:
            await self.reads.meet()
        return found

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        if self.puts is not None:
            await self.puts.meet()
        return await super().aput(config, checkpoint, metadata, new_versions)


# (graph builder, the inputs that give the thread its head, the two racing inputs). The
# interrupts graph is run to its second interrupt first: a resume that only reaches the next
# interrupt stores pending writes and no checkpoint, so no put of it meets the fence.
_FROM_A_HEAD: dict[str, tuple[Any, list[Any], list[Any]]] = {
    "linear": (_linear, [{"log": ["in0"]}], [{"log": ["in1"]}, {"log": ["in2"]}]),
    "interrupts": (
        _interrupts,
        [{"log": []}, Command(resume="r1")],
        [Command(resume="r2a"), Command(resume="r2b")],
    ),
}


@pytest.mark.parametrize("seed", _SEEDS)
@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("scenario", sorted(_FROM_A_HEAD))
async def test_two_runs_from_one_head_one_is_refused_and_the_history_is_the_winners(
    fresh_db: str, scenario: str, durability: Durability, seed: int
) -> None:
    build, first, racing = _FROM_A_HEAD[scenario]
    outcomes: list[Any] = []
    async with _ReadBeforeEitherWrites.from_conn_string(fresh_db) as s:
        await s.setup()
        s.rng = random.Random(seed)

        async def from_one_head(app: Any, inputs: list[Any], d: Durability) -> None:
            for item in first:
                await app.ainvoke(item, _CONFIG, durability=d)
            s.race()
            async with asyncio.timeout(60):  # a hang guard, not a latency claim
                outcomes.extend(await _fenced_outcomes(app, inputs, d))

        history = await _run((build, racing, from_one_head), durability, s)

    refused = [o for o in outcomes if isinstance(o, BaseException)]
    winners = [i for i, o in zip(racing, outcomes, strict=True) if o not in refused]
    assert [type(o) for o in refused] == [ThreadConflictError], outcomes
    assert len(winners) == 1, outcomes
    ordered = await _run(
        (build, [*first, *winners], _sequential), durability, InMemorySaver()
    )
    assert history == ordered
