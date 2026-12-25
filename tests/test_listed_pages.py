"""How `alist` decodes its pages on the codec thread, without a database."""

from __future__ import annotations

import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from threading import Event
from typing import TYPE_CHECKING, Any

import pytest

from open_postgres_checkpointer.aio import _ListedPages

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator


_TIMEOUT = 10  # of a page that would never be done


class _Value:
    error: BaseException | None = None


@contextmanager
def _closing_executor() -> Generator[tuple[ThreadPoolExecutor, Callable[[], None]]]:
    """An executor with a busy thread, and what closes it before that thread goes on."""
    busy = Event()

    def close() -> None:
        executor.shutdown(wait=False)
        busy.set()

    with ThreadPoolExecutor(1) as executor:
        executor.submit(busy.wait, _TIMEOUT)
        yield executor, close


def _page(values: str) -> Iterator[Any]:
    for value in values:
        time.sleep(0.01)  # longer than a step
        yield value


def _failing_page(value: Any, error: type[BaseException] = ValueError) -> Iterator[Any]:
    yield value
    raise error


@pytest.mark.usefixtures("no_collector")
def test_a_page_that_fails_to_decode_is_freed_at_once() -> None:
    """The garbage collector would free a cycle only later, and with it the saver."""
    value = _Value()
    freed = weakref.ref(value)
    with ThreadPoolExecutor(1) as executor:
        done = _ListedPages(executor).decode(_failing_page(value))
        assert isinstance(done.exception(_TIMEOUT), ValueError)
    del value, done

    assert freed() is None


@pytest.mark.usefixtures("no_collector")
def test_a_page_that_fails_to_decode_while_the_saver_closes_is_freed_at_once() -> None:
    value = _Value()
    freed = weakref.ref(value)
    with _closing_executor() as (executor, close):
        done = _ListedPages(executor).decode(_failing_page(value))
        close()
        assert isinstance(done.exception(_TIMEOUT), ValueError)
    del value, done

    assert freed() is None


@pytest.mark.usefixtures("no_collector")
def test_a_failed_page_is_freed_when_a_context_variable_leads_to_its_error() -> None:
    """An application may keep the error on its request, and the request in a variable."""

    def failed_listing() -> weakref.ref[_Value]:
        value, request = _Value(), _Value()
        ContextVar[_Value]("request").set(request)
        done = _ListedPages(executor).decode(_failing_page(value))
        request.error = done.exception(_TIMEOUT)
        return weakref.ref(value)

    with ThreadPoolExecutor(1) as executor:
        freed = copy_context().run(failed_listing)

    assert freed() is None


def test_pages_that_wait_when_the_saver_closes_are_still_decoded() -> None:
    with _closing_executor() as (executor, close):
        pages = _ListedPages(executor)
        first, second = pages.decode(_page("ab")), pages.decode(_page("cd"))
        close()

        assert first.result(_TIMEOUT) == ["a", "b"]
        assert second.result(_TIMEOUT) == ["c", "d"]


def test_a_page_refused_at_exit_waits_for_the_codec_threads_last_page() -> None:
    """Python refuses new jobs before its threads have done theirs, and the queue of pages is
    one thread's at a time."""
    with ThreadPoolExecutor(1) as executor:
        pages = _ListedPages(executor)
        first = pages.decode(_page("abcde"))
        executor.shutdown(wait=False)  # as Python does at exit
        second = pages.decode(_page("f"))

        assert first.done()
        assert second.done()
    assert (first.result(), second.result()) == (["a", "b", "c", "d", "e"], ["f"])


def test_a_page_that_exits_does_not_hold_up_the_next() -> None:
    """A signal handler or a serializer may raise more than an `Exception`."""
    with ThreadPoolExecutor(1) as executor:
        pages = _ListedPages(executor)
        first, second = (
            pages.decode(_failing_page("a", SystemExit)),
            pages.decode(_page("b")),
        )

        assert isinstance(first.exception(_TIMEOUT), SystemExit)
        assert second.result(_TIMEOUT) == ["b"]


def test_every_step_of_a_page_sees_the_callers_context_variables() -> None:
    """A cipher may read its tenant's key from one."""
    tenant = ContextVar("tenant", default="no tenant")

    def page() -> Iterator[Any]:
        yield tenant.get()
        time.sleep(0.01)  # longer than a step
        yield tenant.get()
        yield tenant.get()

    tenant.set("a")
    with ThreadPoolExecutor(1) as executor:
        done = _ListedPages(executor).decode(page())
        tenant.set("b")
        assert done.result() == ["a", "a", "a"]
