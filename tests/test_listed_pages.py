"""How `alist` decodes its pages on the codec thread, without a database."""

from __future__ import annotations

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer.aio import _ListedPages

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator


class _Value:
    pass


@pytest.fixture
def no_collector() -> Generator[None]:
    gc.disable()
    yield
    gc.enable()


@pytest.mark.usefixtures("no_collector")
def test_a_page_that_fails_to_decode_is_freed_at_once() -> None:
    """The garbage collector would free a cycle only later, and with it the saver."""

    def page(value: Any) -> Iterator[Any]:
        yield value
        raise ValueError

    value = _Value()
    freed = weakref.ref(value)
    with ThreadPoolExecutor(1) as executor:
        done = _ListedPages(executor).decode(page(value))
        assert isinstance(done.exception(), ValueError)
    del value, done

    assert freed() is None
