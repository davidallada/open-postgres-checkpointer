"""Guard the upstream behaviour this saver's rows depend on, behaviourally.

``aput`` writes metadata through upstream's normalizer and stores a value only
for a channel ``create_checkpoint`` kept, so a change to either changes our rows. Each
asserts the behaviour, never upstream line numbers. No database needed.
"""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING, Any, cast

import pytest

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from langchain_core.runnables import RunnableConfig
    from langgraph.checkpoint.serde.types import ChannelProtocol

from langgraph.channels.base import EmptyChannelError
from langgraph.checkpoint.base import (
    BaseCheckpointSaver,
    CheckpointMetadata,
    create_checkpoint,  # pyright: ignore[reportUnknownVariableType] — upstream stubs leave ChannelProtocol unparameterised, so the name is "partially unknown" to pyright; the contract is enforced behaviourally below
    empty_checkpoint,
    get_serializable_checkpoint_metadata,
)

from open_postgres_checkpointer import (
    AsyncOpenPostgresCheckpointer,
    OpenPostgresCheckpointer,
)


class _AlwaysEmpty:
    """A channel whose value reads absent — DeltaChannel's non-snapshot steps.

    Implements :class:`ChannelProtocol` structurally (every protocol member
    exists; only ``checkpoint()`` is exercised). It raises ``EmptyChannelError``,
    modelling a channel that has a version but no value at this step.
    """

    ValueType: Any = object
    UpdateType: Any = object

    def checkpoint(self) -> None:
        raise EmptyChannelError()

    def from_checkpoint(self, checkpoint: Any) -> Any:
        return self

    def update(self, values: Sequence[Any]) -> bool:
        return False

    def get(self) -> Any:
        raise EmptyChannelError()

    def consume(self) -> bool:
        return False


_MD = cast(
    "CheckpointMetadata",
    {"source": "lo\0op", "step": 7, "kept": "yes", "writes": {"node": {"x": 1}}},
)
_CFG = cast(
    "RunnableConfig",
    {
        "configurable": {
            "thread_id": "t1",
            "checkpoint_id": "ignored",
            "custom_flag": True,
            "score": 3.5,
            "name": "Al\0ex",
            "nested": {"ignored": 1},
            "__internal": 9,
        },
        "metadata": {"from_meta": 42},
    },
)


def test_normalizer_strips_nuls_and_copies_scalar_config_keys() -> None:
    """The normalizer `aput` writes metadata through, as upstream's saver does.

    If this changes, every stored checkpoint's `metadata` column changes with it, and
    the differential test compares that column byte for byte with upstream's.
    """
    out = cast("dict[str, Any]", get_serializable_checkpoint_metadata(_CFG, _MD))

    # existing metadata keys: \x00 stripped from strings, scalars kept verbatim
    assert out["source"] == "loop"
    assert out["step"] == 7
    assert out["kept"] == "yes"
    # scalar keys copied in from configurable, NUL-stripped there too
    assert out["custom_flag"] is True
    assert out["score"] == 3.5
    assert out["name"] == "Alex"
    assert out["from_meta"] == 42
    # the exclusions, in the clear so the next reader sees them
    assert "thread_id" not in out
    assert "checkpoint_id" not in out
    assert "nested" not in out  # non-scalar never copied
    assert "__internal" not in out  # dunder-prefixed never copied
    assert "writes" not in out  # dropped by the serializable wrapper, never stored


def test_create_checkpoint_can_drop_value_keep_version() -> None:
    """`create_checkpoint` can yield a version entry with NO value entry.

    `aput` stores a blob only for a channel that has both a new version and a value,
    as upstream's does, so a version with no value gets no row. If upstream starts
    dropping the version alongside the value, which rows `aput` writes changes.
    """
    # (a) a channel simply not present in the `channels` mapping: dropped from
    #     values, version entry retained verbatim.
    cp = empty_checkpoint()
    cp["channel_versions"] = {"messages": "v1", "dropped": "v2"}
    channels = cast(
        "Mapping[str, ChannelProtocol[object, object, None]]",
        {"messages": _AlwaysEmpty()},
    )
    out = create_checkpoint(cp, channels, step=1)
    assert "dropped" not in out["channel_values"]
    assert out["channel_versions"]["dropped"] == "v2"

    # (b) a channel whose checkpoint() raises EmptyChannelError: same outcome, via
    #     the empty-channel path — version carried, no value.
    channels = cast(
        "Mapping[str, ChannelProtocol[object, object, None]]",
        {"messages": _AlwaysEmpty(), "dropped": _AlwaysEmpty()},
    )
    out = create_checkpoint(cp, channels, step=1)
    assert "dropped" not in out["channel_values"]
    assert "messages" not in out["channel_values"]
    assert out["channel_versions"] == {"messages": "v1", "dropped": "v2"}


_OVERRIDES = [
    (cls, name)
    for cls in (AsyncOpenPostgresCheckpointer, OpenPostgresCheckpointer)
    for name, member in vars(cls).items()
    if callable(member)
    and not name.startswith("_")
    and hasattr(BaseCheckpointSaver, name)
]


@pytest.mark.parametrize(
    ("cls", "name"), _OVERRIDES, ids=[f"{c.__name__}.{n}" for c, n in _OVERRIDES]
)
def test_overridden_method_signatures_match_base(cls: type, name: str) -> None:
    """Each saver override must keep `BaseCheckpointSaver`'s call contract.

    The base defines the API LangGraph calls; a changed signature here is a silent
    break for every caller. Base parameters must stay a prefix of ours with the same
    names, kinds and defaults; ours may only add keyword-only parameters with a default
    (`aprune`'s `keep_last`). Annotations may drift, the call contract may not.
    """
    base = list(
        inspect.signature(getattr(BaseCheckpointSaver, name)).parameters.values()
    )
    ours = list(inspect.signature(getattr(cls, name)).parameters.values())
    assert [p.name for p in ours[: len(base)]] == [p.name for p in base], (
        f"{name}: parameter names moved (base={[p.name for p in base]}, "
        f"ours={[p.name for p in ours]}) — the override no longer matches the contract"
    )
    for bp, op in zip(base, ours, strict=False):
        assert op.kind == bp.kind, (
            f"{name}({bp.name}): parameter kind moved ({bp.kind} -> {op.kind})"
        )
        # Ours may ADD a default (a safe relaxation); it must never remove or
        # change a base default, because callers rely on it.
        if bp.default is not inspect.Parameter.empty:
            assert op.default == bp.default, (
                f"{name}({bp.name}): a base default was removed or changed "
                f"({bp.default!r} -> {op.default!r}) — calls that rely on it break"
            )
    for extra in ours[len(base) :]:
        assert extra.kind is inspect.Parameter.KEYWORD_ONLY, (
            f"{name}({extra.name}): an added parameter must be keyword-only"
        )
        assert extra.default is not inspect.Parameter.empty, (
            f"{name}({extra.name}): an added parameter needs a default, or calls "
            f"written against the base break"
        )
