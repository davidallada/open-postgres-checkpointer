# pyright: reportPrivateUsage=false
"""The fence's token (docs/design/fence-and-expiry.md §2.2): minted for one thread with a
sequence number and a checkpoint id, and read back only for that thread."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import pytest
from langgraph.checkpoint.base import get_serializable_checkpoint_metadata

from open_postgres_checkpointer.aio import (
    HEAD_TOKEN_KEY,
    _head_token,
    _mint_head_token,
)

if TYPE_CHECKING:
    from langchain_core.runnables import RunnableConfig


def test_the_token_stays_out_of_checkpoint_metadata() -> None:
    """``aput`` writes metadata through langgraph-checkpoint's
    ``get_serializable_checkpoint_metadata``, which must not copy the token in."""
    config = cast(
        "RunnableConfig",
        {
            "configurable": {
                "thread_id": "t",
                HEAD_TOKEN_KEY: _mint_head_token("t", 1, "c"),
            }
        },
    )

    assert HEAD_TOKEN_KEY not in get_serializable_checkpoint_metadata(config, {})


@pytest.mark.parametrize("thread_id", ["t", "weird thread", 'q"uote'])
def test_a_minted_token_round_trips_for_its_own_thread(thread_id: str) -> None:
    minted = _mint_head_token(thread_id, 7, "1f0-abc")

    assert _head_token({HEAD_TOKEN_KEY: minted}, thread_id) == (7, "1f0-abc")


@pytest.mark.parametrize(
    "configurable",
    [
        {},
        {HEAD_TOKEN_KEY: None},
        {HEAD_TOKEN_KEY: 7},
        {HEAD_TOKEN_KEY: "not json"},
        {HEAD_TOKEN_KEY: '["t", 7]'},
        {HEAD_TOKEN_KEY: '{"t": 7}'},
        {HEAD_TOKEN_KEY: '["t", "seven", "c"]'},
        {HEAD_TOKEN_KEY: '["t", true, "c"]'},
        # outside bigint, so the put's ::bigint cast would raise
        {HEAD_TOKEN_KEY: f'["t", {2**63}, "c"]'},
        {HEAD_TOKEN_KEY: f'["t", {-(2**63) - 1}, "c"]'},
        {HEAD_TOKEN_KEY: '["t", 7, null]'},
        {HEAD_TOKEN_KEY: _mint_head_token("other", 7, "c")},
    ],
)
def test_a_token_that_is_not_for_this_thread_is_absent_not_an_error(
    configurable: dict[str, Any],
) -> None:
    """A foreign or unreadable token means "no token": the put is admitted as upstream's."""
    assert _head_token(configurable, "t") is None
