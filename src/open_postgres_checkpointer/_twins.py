"""How a function over the async saver gets its form for the sync saver. Imports neither
saver: ``opc inspect`` loads ``ext.portability`` without a serializer."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeVar

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Coroutine, Iterator

    from open_postgres_checkpointer.aio import AsyncOpenPostgresCheckpointer
    from open_postgres_checkpointer.sync import OpenPostgresCheckpointer

_P = ParamSpec("_P")
_T = TypeVar("_T")


def run_twin(
    saver: OpenPostgresCheckpointer,
    fn: Callable[
        Concatenate[AsyncOpenPostgresCheckpointer, _P], Coroutine[Any, Any, _T]
    ],
    *args: _P.args,
    **kwargs: _P.kwargs,
) -> _T:
    """``await fn(async saver, ...)`` on the sync saver's loop."""
    return saver._run(fn(saver._saver, *args, **kwargs))  # pyright: ignore[reportPrivateUsage]


def iterate_twin(
    saver: OpenPostgresCheckpointer,
    fn: Callable[Concatenate[AsyncOpenPostgresCheckpointer, _P], AsyncIterator[_T]],
    *args: _P.args,
    **kwargs: _P.kwargs,
) -> Iterator[_T]:
    """The items of ``fn(async saver, ...)``, read from the sync saver's loop by the page."""
    return saver._iterate(fn(saver._saver, *args, **kwargs))  # pyright: ignore[reportPrivateUsage]
