"""What a listing keeps in memory between two pages, without a database."""

from __future__ import annotations

import asyncio
import weakref
from typing import TYPE_CHECKING, Any, cast

import pytest

from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer

from .conftest import OpenPool

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping, Sequence

_PAGE = 10
_PAGES = 3
_CONFIG = {"configurable": {"thread_id": "t", "checkpoint_ns": "", "checkpoint_id": ""}}


class _Loaded:
    """A row that was read, or the checkpoint made from it."""

    config = _CONFIG  # where the next page starts

    def __getitem__(self, column: int) -> int | None:
        return 1 if column == 0 else None  # a checkpoint's row, without pending writes


@pytest.mark.usefixtures("no_collector")
@pytest.mark.parametrize("sync", [False, True], ids=["alist", "list"])
@pytest.mark.parametrize("config", [None, _CONFIG], ids=["all threads", "one thread"])
async def test_a_listing_frees_a_page_before_it_reads_the_next(
    monkeypatch: pytest.MonkeyPatch, config: Any, *, sync: bool
) -> None:
    """Else a history read without a ``limit`` holds two pages of values at a time."""
    monkeypatch.setattr("open_postgres_checkpointer.aio._LIST_PAGE_SIZE", _PAGE)
    loaded: list[weakref.ref[_Loaded]] = []
    left_at_read: list[int] = []

    def new() -> _Loaded:
        item = _Loaded()
        loaded.append(weakref.ref(item))
        return item

    async def fetch(_query: object, params: Mapping[str, Any]) -> Sequence[object]:
        if config is None and "ids" not in params:
            return [("t", "", str(i)) for i in range(_PAGE * _PAGES)]  # the keys
        left_at_read.append(sum(item() is not None for item in loaded))
        return [new() for _ in range(_PAGE)] if len(left_at_read) <= _PAGES else []

    def load(rows: Sequence[object]) -> Iterator[_Loaded]:
        for _ in rows:
            yield new()

    async with AsyncOpenPostgresCheckpointer(cast("Any", OpenPool())) as saver:
        monkeypatch.setattr(saver, "_fetch_tuples", fetch)
        monkeypatch.setattr(saver, "_iter_page", load)
        if sync:
            listed = await asyncio.to_thread(lambda: sum(1 for _ in saver.list(config)))
        else:
            listed = 0
            async for _ in saver.alist(config):
                listed += 1

    assert listed == _PAGE * _PAGES
    assert len(left_at_read) >= _PAGES
    # the caller still has the last checkpoint it was given
    assert max(left_at_read) <= 1
