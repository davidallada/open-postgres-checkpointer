"""What the ext operations check of their arguments. Loads no other module of the package, so
that an operation which needs no serializer does not import langgraph's for a check."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


def distinct(names: Sequence[str], argument: str, items: str) -> list[str]:
    """``names`` once each, in order; a bare string is refused."""
    if isinstance(names, str):
        msg = f"{argument} must be a sequence of {items}, not a str"
        raise TypeError(msg)
    return list(dict.fromkeys(map(str, names)))


def at_least_one(argument: str, value: int) -> None:
    if value < 1:
        msg = f"{argument} must be at least 1; got {value!r}"
        raise ValueError(msg)


def non_negative(argument: str, value: timedelta) -> None:
    if value < timedelta(0):
        msg = f"{argument} must be non-negative; got {value!r}"
        raise ValueError(msg)
