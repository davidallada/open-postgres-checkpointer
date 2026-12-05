"""Write-ordering trace: which orderings does LangGraph itself guarantee a saver?

Our saver holds no lock and no per-``(thread, namespace)`` gate (``docs/architecture.md`` §6).
This module is the evidence that this is safe: with *no* lock anywhere, which orderings can
a real graph produce?

``_TracingSaver`` is upstream's ``InMemorySaver`` with a seeded random latency (a number of
event-loop yields) injected before and after the moment each ``aput`` / ``aput_writes`` /
``aget_tuple`` takes effect. Yields rather than wall-clock sleeps keep every run
deterministic for its seed: all nodes are ``async`` so nothing runs on a thread pool, and the
same seed replays the same interleaving. Every call records, per ``(thread_id,
checkpoint_ns)``, a start, a commit (when its effect lands) and an end tick on one global
clock, plus the identities it carried.

Each scenario runs once per seed against the tracing saver and once against a plain
``InMemorySaver`` (whose async methods never yield, so it applies calls in submission
order). The assertions pin what 50 seeds showed, so a LangGraph upgrade that changes the
ordering a saver sees fails here loudly. Findings and the recommendation:
``docs/design/write-ordering.md``.
"""

from __future__ import annotations

import asyncio
import itertools
import operator
import random
from collections import Counter
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any, Literal, TypeAlias, TypedDict, TypeVar

import pytest
from langgraph.channels.delta import DeltaChannel
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    BaseCheckpointSaver,
    get_checkpoint_id,
)
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.base import (
        ChannelVersions,
        Checkpoint,
        CheckpointMetadata,
        CheckpointTuple,
    )

Durability = Literal["sync", "async", "exit"]
_T = TypeVar("_T")
_SEEDS = range(50)
_MAX_YIELDS = 8


@dataclass(frozen=True)
class _Call:
    op: Literal["put", "writes", "get"]
    key: tuple[str, str]  # (thread_id, checkpoint_ns)
    checkpoint_id: str | None  # put: the new checkpoint; writes/get: the one addressed
    parent_id: str | None  # put only
    write_keys: tuple[tuple[str, int], ...]  # writes only: (task_id, idx) as stored
    start: int
    commit: int
    end: int


class _TracingSaver(InMemorySaver):
    """``InMemorySaver`` with no lock, seeded latency, and a call log."""

    def __init__(self, seed: int) -> None:
        super().__init__()  # pyright: ignore[reportUnknownMemberType] -- upstream's bare `type[defaultdict]`
        self._rng = random.Random(seed)
        self._clock = itertools.count()
        self.calls: list[_Call] = []

    async def _latency(self) -> None:
        for _ in range(self._rng.randint(0, _MAX_YIELDS)):
            await asyncio.sleep(0)

    async def _traced(
        self,
        op: Literal["put", "writes", "get"],
        config: RunnableConfig,
        checkpoint_id: str | None,
        parent_id: str | None,
        write_keys: tuple[tuple[str, int], ...],
        effect: Callable[[], _T],
    ) -> _T:
        conf = config.get("configurable", {})
        start = next(self._clock)
        await self._latency()
        commit = next(self._clock)
        result = effect()
        await self._latency()
        self.calls.append(
            _Call(
                op,
                (conf["thread_id"], conf.get("checkpoint_ns", "")),
                checkpoint_id,
                parent_id,
                write_keys,
                start,
                commit,
                next(self._clock),
            )
        )
        return result

    async def aput(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        return await self._traced(
            "put",
            config,
            checkpoint["id"],
            get_checkpoint_id(config),
            (),
            lambda: self.put(config, checkpoint, metadata, new_versions),
        )

    async def aput_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        keys = tuple(
            (task_id, WRITES_IDX_MAP.get(channel, idx))
            for idx, (channel, _) in enumerate(writes)
        )
        await self._traced(
            "writes",
            config,
            get_checkpoint_id(config),
            None,
            keys,
            lambda: self.put_writes(config, writes, task_id, task_path),
        )

    async def aget_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        return await self._traced(
            "get",
            config,
            get_checkpoint_id(config),
            None,
            (),
            lambda: self.get_tuple(config),
        )


# ─────────────────────────────── trace analysis ───────────────────────────────


def _overlap(a: _Call, b: _Call) -> bool:
    return a.start < b.end and b.start < a.end


def _facts(calls: list[_Call]) -> set[str]:
    """Every ordering fact that held in one run, over all (thread, ns) keys."""
    found: set[str] = set()
    for key in {c.key for c in calls}:
        mine = [c for c in calls if c.key == key]
        puts = [c for c in mine if c.op == "put"]
        writes = [c for c in mine if c.op == "writes"]
        gets = [c for c in mine if c.op == "get"]
        if any(_overlap(a, b) for a, b in itertools.combinations(puts, 2)):
            found.add("put_overlaps_put")
        if sorted(puts, key=lambda c: c.start) != sorted(puts, key=lambda c: c.commit):
            found.add("put_commits_out_of_submission_order")
        if any(_overlap(w, p) for w in writes for p in puts):
            found.add("writes_overlap_put")
        if any(_overlap(a, b) for a, b in itertools.combinations(writes, 2)):
            found.add("writes_overlap_writes")
        if any(_overlap(g, p) for g in gets for p in puts):
            found.add("get_overlaps_put")
        # a write for checkpoint N lands after the put of a child of N
        if any(
            w.checkpoint_id == p.parent_id and w.commit > p.commit
            for w in writes
            for p in puts
        ):
            found.add("write_lands_after_child_put")
        # a write lands before the put of the checkpoint it is addressed to
        if any(
            w.checkpoint_id == p.checkpoint_id and w.commit < p.commit
            for w in writes
            for p in puts
        ):
            found.add("write_lands_before_its_checkpoint")
        # two puts name the same parent: the thread forked
        parents = Counter(p.parent_id for p in puts if p.parent_id is not None)
        if any(n > 1 for n in parents.values()):
            found.add("two_puts_share_a_parent")
        # the same stored write key written by two calls; overlapping = order-sensitive
        for a, b in itertools.combinations(writes, 2):
            if a.checkpoint_id == b.checkpoint_id and set(a.write_keys) & set(
                b.write_keys
            ):
                found.add("write_key_rewritten")
                if _overlap(a, b):
                    found.add("write_key_rewritten_concurrently")
    return found


# ──────────────────────────────── the scenarios ────────────────────────────────


class _LogState(TypedDict, total=False):
    log: Annotated[list[str], operator.add]
    x1: str
    x2: str
    x3: str
    answers: list[str]


def _node(name: str, **extra: str) -> Callable[[Any], Awaitable[dict[str, Any]]]:
    # `state: Any`: a TypedDict hint here would register its channels on every graph
    async def run(state: Any) -> dict[str, Any]:
        return {"log": [name], **extra}

    return run


def _linear() -> Any:
    g: Any = StateGraph(_LogState)
    for name in ("a", "b", "c"):
        g.add_node(name, _node(name))
    g.add_edge(START, "a")
    g.add_edge("a", "b")
    g.add_edge("b", "c")
    g.add_edge("c", END)
    return g


def _fanout() -> Any:
    g: Any = StateGraph(_LogState)
    g.add_node("f1", _node("f1", x1="one"))
    g.add_node("f2", _node("f2", x2="two"))
    g.add_node("f3", _node("f3", x3="three"))
    g.add_node("join", _node("join"))
    for name in ("f1", "f2", "f3"):
        g.add_edge(START, name)
        g.add_edge(name, "join")
    g.add_edge("join", END)
    return g


def _extend(current: list[str] | None, writes: Sequence[list[str]]) -> list[str]:
    return [*(current or []), *itertools.chain.from_iterable(writes)]


class _DeltaState(TypedDict, total=False):
    log: Annotated[list[str], DeltaChannel(_extend)]


def _delta() -> Any:
    g: Any = StateGraph(_DeltaState)
    for name in ("d1", "d2", "d3"):
        g.add_node(name, _node(name))
        g.add_edge(START, name)
        g.add_edge(name, END)
    return g


async def _ask_twice(state: _LogState) -> dict[str, Any]:
    first = interrupt("first?")
    second = interrupt("second?")
    return {"answers": [first, second]}


def _interrupts() -> Any:
    g: Any = StateGraph(_LogState)
    g.add_node("ask", _ask_twice)
    g.add_node("after", _node("after"))
    g.add_edge(START, "ask")
    g.add_edge("ask", "after")
    g.add_edge("after", END)
    return g


def _subgraph() -> Any:
    sub: Any = StateGraph(_LogState)
    sub.add_node("s1", _node("s1"))
    sub.add_node("ask", _ask_twice)
    sub.add_edge(START, "s1")
    sub.add_edge("s1", "ask")
    sub.add_edge("ask", END)
    g: Any = StateGraph(_LogState)
    g.add_node("pre", _node("pre"))
    g.add_node("child", sub.compile())
    g.add_edge(START, "pre")
    g.add_edge("pre", "child")
    g.add_edge("child", END)
    return g


_CONFIG: RunnableConfig = {"configurable": {"thread_id": "t"}}


async def _sequential(app: Any, inputs: list[Any], durability: Durability) -> None:
    for item in inputs:
        await app.ainvoke(item, _CONFIG, durability=durability)


async def _concurrent(app: Any, inputs: list[Any], durability: Durability) -> None:
    await asyncio.gather(
        *(app.ainvoke(item, _CONFIG, durability=durability) for item in inputs)
    )


_RESUMES: list[Any] = [{"log": []}, Command(resume="r1"), Command(resume="r2")]

if TYPE_CHECKING:
    # (graph builder, inputs, driver)
    _Scenario: TypeAlias = tuple[
        Callable[[], Any],
        list[Any],
        Callable[[Any, list[Any], Durability], Awaitable[None]],
    ]
_SCENARIOS: dict[str, _Scenario] = {
    "linear": (_linear, [{"log": ["in1"]}, {"log": ["in2"]}], _sequential),
    "fanout": (_fanout, [{"log": ["in1"]}, {"log": ["in2"]}], _sequential),
    "delta": (_delta, [{"log": ["in1"]}, {"log": ["in2"]}], _sequential),
    "subgraph": (_subgraph, _RESUMES, _sequential),
    "interrupts": (_interrupts, _RESUMES, _sequential),
    "concurrent": (_linear, [{"log": ["in1"]}, {"log": ["in2"]}], _concurrent),
}


async def _run(
    scenario: _Scenario, durability: Durability, saver: BaseCheckpointSaver[Any]
) -> list[tuple[Any, ...]]:
    build, inputs, drive = scenario
    app = build().compile(checkpointer=saver)
    await drive(app, inputs, durability)
    # every checkpoint of the top namespace as a reader sees it, ids stripped
    return [
        (s.values, s.next, tuple(i.value for i in s.interrupts))
        async for s in app.aget_state_history(_CONFIG)
    ]


# What 50 seeds showed: the set of facts that held in at least one run. The trace is
# deterministic per seed, so a change here is LangGraph changing what a saver sees.
_STEPWISE = frozenset(
    {
        "writes_overlap_put",
        "writes_overlap_writes",
        "write_lands_before_its_checkpoint",
        "write_lands_after_child_put",
    }
)
_RESUMED_EXIT = frozenset(
    {"writes_overlap_put", "write_lands_before_its_checkpoint", "write_key_rewritten"}
)
_DELTA = frozenset(
    {"writes_overlap_put", "writes_overlap_writes", "write_lands_before_its_checkpoint"}
)
_TWO_RUNS = frozenset(
    {
        "put_overlaps_put",
        "put_commits_out_of_submission_order",
        "history_differs_from_ordered_saver",
    }
)
_EXPECTED: dict[tuple[str, Durability], frozenset[str]] = {
    ("linear", "sync"): _STEPWISE,
    ("linear", "async"): _STEPWISE,
    ("linear", "exit"): frozenset(),
    ("fanout", "sync"): _STEPWISE,
    ("fanout", "async"): _STEPWISE,
    ("fanout", "exit"): frozenset(),
    ("delta", "sync"): _DELTA,
    ("delta", "async"): _DELTA,
    ("delta", "exit"): _DELTA,
    ("interrupts", "sync"): _STEPWISE | {"write_key_rewritten"},
    ("interrupts", "async"): _STEPWISE | {"write_key_rewritten"},
    ("interrupts", "exit"): _RESUMED_EXIT,
    ("subgraph", "sync"): _STEPWISE | {"write_key_rewritten"},
    ("subgraph", "async"): _STEPWISE | {"write_key_rewritten"},
    ("subgraph", "exit"): _RESUMED_EXIT,
    ("concurrent", "sync"): _STEPWISE
    | _TWO_RUNS
    | {"get_overlaps_put", "two_puts_share_a_parent"},
    ("concurrent", "async"): _STEPWISE
    | _TWO_RUNS
    | {"get_overlaps_put", "two_puts_share_a_parent"},
    ("concurrent", "exit"): _TWO_RUNS,
}


@pytest.mark.parametrize("durability", ["sync", "async", "exit"])
@pytest.mark.parametrize("scenario", sorted(_SCENARIOS))
async def test_write_ordering(scenario: str, durability: Durability) -> None:
    reference = await _run(_SCENARIOS[scenario], durability, InMemorySaver())
    counts: Counter[str] = Counter()
    for seed in _SEEDS:
        saver = _TracingSaver(seed)
        history = await _run(_SCENARIOS[scenario], durability, saver)
        found = _facts(saver.calls)
        if history != reference:
            found.add("history_differs_from_ordered_saver")
        counts.update(found)
    assert set(counts) == _EXPECTED[scenario, durability]
