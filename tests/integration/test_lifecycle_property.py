"""The lifecycle property: every checkpoint an operation keeps reads back as before.

A seeded fuzz rather than Hypothesis, which this project does not depend on: each seed
shuffles a fixed multiset of operations (put, fork, prune, thin, copy, delete_for_runs), so
every operation runs in every sequence, on a plain and on a ``DeltaChannel`` graph, with
patches on and in full-copies mode. After each operation:

- each checkpoint the operation must keep reads back the same values, metadata, pending
  writes and history of each ``DeltaChannel`` LangGraph replays there. Which checkpoints
  must be kept is computed here from the operation's definition (the newest per namespace;
  the newest ``N`` and each run's newest; every checkpoint of another run), never from the
  saver's SQL;
- a checkpoint kept only as an ancestor some kept checkpoint's history walks through reads
  back its own values the same.
"""

from __future__ import annotations

import random
from collections import Counter
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)

from ._lifecycle import big_graph, config, counts, read_back, run_turns
from ._sync import AsAsync

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable

pytestmark = pytest.mark.integration

_OPS = [
    *("put", "put", "put", "fork", "fork"),
    *("prune", "thin", "thin", "copy", "copy", "delete_runs", "delete_runs"),
]


@pytest.fixture(params=["async", "sync", "threads"])
async def tier_saver(
    db: str, full_copies: bool, request: Any
) -> AsyncIterator[AsyncOpenPostgresCheckpointer | AsAsync]:
    if request.param == "sync":  # the sync tier (docs/architecture.md §9)
        with OpenPostgresCheckpointer.from_conn_string(
            db, full_copies_only=full_copies
        ) as sync:
            yield AsAsync(sync)
        return
    async with AsyncOpenPostgresCheckpointer.from_conn_string(
        db, full_copies_only=full_copies
    ) as saver:
        # "threads": the async saver's synchronous methods, called from worker threads
        yield AsAsync(saver) if request.param == "threads" else saver


def _newest(keys: set[tuple[str, str]], n: int) -> set[tuple[str, str]]:
    """The ``n`` largest checkpoint ids of each namespace."""
    out: set[tuple[str, str]] = set()
    for ns in {ns for ns, _ in keys}:
        out |= set(sorted((k for k in keys if k[0] == ns), reverse=True)[:n])
    return out


def _runs_newest(before: dict[tuple[str, str], Any]) -> set[tuple[str, str]]:
    """Each run's newest checkpoint per namespace, by the run id in its metadata."""
    newest: dict[tuple[str, str], tuple[str, str]] = {}
    for key in sorted(before):  # oldest first, so the newest is written last
        if (run := before[key][1].get("run_id")) is not None:
            newest[key[0], run] = key
    return set(newest.values())


async def _patches_removed(db: str, thread: str, prune: Awaitable[None]) -> int:
    """Await ``prune``; how many of ``thread``'s patch rows it removed."""
    before = (await counts(db, thread))["opc_blob_patch"]
    await prune
    return before - (await counts(db, thread))["opc_blob_patch"]


def _assert_kept(
    before: dict[tuple[str, str], Any],
    after: dict[tuple[str, str], Any],
    must_keep: set[tuple[str, str]],
    label: object,
) -> None:
    """Each checkpoint in ``must_keep`` reads back as before; every other one still there
    reads back its own values the same."""
    assert {k: after.get(k) for k in must_keep} == {k: before[k] for k in must_keep}, (
        label
    )
    assert {k: after[k][0] for k in after.keys() & before.keys()} == {
        k: before[k][0] for k in after.keys() & before.keys()
    }, label


@pytest.mark.parametrize("delta", [True, False], ids=["delta", "plain"])
@pytest.mark.parametrize("seed", range(6))
async def test_random_lifecycle_sequences_keep_what_they_must(
    tier_saver: AsyncOpenPostgresCheckpointer | AsAsync,
    db: str,
    full_copies: bool,
    delta: bool,
    seed: int,
) -> None:
    rng = random.Random(seed)
    app = big_graph(delta=delta).compile(checkpointer=tier_saver)
    await run_turns(app, "t", 6, run_id=f"{seed}-init")
    threads = ["t"]
    ops = rng.sample(_OPS, len(_OPS))
    # each thread's last read-back: only delete_for_runs changes a thread other than the
    # op's own, and that branch reads those threads back itself
    last = {"t": await read_back(tier_saver, "t")}
    deleted: Counter[str] = Counter()  # checkpoints, by the operation
    replays = 0
    pruned_patches = 0
    for i, op in enumerate(ops):
        thread = rng.choice(threads)
        before = last[thread]
        must_keep = set(before)
        if op == "put":
            await run_turns(app, thread, 1, run_id=f"{seed}-{i}")
        elif op == "fork":
            # an earlier delete_runs may have emptied the thread
            at = rng.choice(sorted(before) or [("", None)])
            await app.ainvoke(
                {"messages": [{"role": "user", "content": f"fork-{i}"}]},
                config(thread, at[1], run_id=f"{seed}-{i}"),
            )
        elif op == "prune":
            pruned_patches += await _patches_removed(
                db, thread, tier_saver.aprune([thread])
            )
            must_keep = _newest(set(before), 1)
        elif op == "thin":
            n = rng.randint(1, 4)
            pruned_patches += await _patches_removed(
                db, thread, tier_saver.aprune([thread], keep_last=n)
            )
            must_keep = _newest(set(before), n) | _runs_newest(before)
        elif op == "delete_runs":
            runs = sorted({v[1]["run_id"] for v in before.values()})
            gone = set(rng.sample(runs, min(len(runs), max(1, len(runs) // 3))))
            await tier_saver.adelete_for_runs(sorted(gone))
            must_keep = {k for k, v in before.items() if v[1]["run_id"] not in gone}
            # the runs go from every thread: copies share their run ids
            for other in threads:
                if other != thread:
                    was = last[other]
                    last[other] = await read_back(tier_saver, other)
                    _assert_kept(
                        was,
                        last[other],
                        {k for k, v in was.items() if v[1]["run_id"] not in gone},
                        (op, other),
                    )
        else:
            threads.append(f"copy-{i}")
            await tier_saver.acopy_thread(thread, f"copy-{i}")
            last[f"copy-{i}"] = await read_back(tier_saver, f"copy-{i}")
            assert last[f"copy-{i}"] == before, op

        after = last[thread] = await read_back(tier_saver, thread)

        _assert_kept(before, after, must_keep, op)
        deleted[op] += len(before.keys() - after.keys())
        replays += sum(1 for k in must_keep if any(before[k][3].values()))

    # the sequence reaches what the property is about
    assert deleted["prune"] > 0
    assert (replays >= 10) is delta
    assert (pruned_patches > 0) is not full_copies
