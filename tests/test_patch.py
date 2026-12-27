"""The patch codec and the writer's base cache, without a database (``_patch.py``)."""

from __future__ import annotations

import os
import random
import re
import sys
from dataclasses import replace
from itertools import accumulate
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from open_postgres_checkpointer import PatchError, _patch, _sql
from open_postgres_checkpointer._patch import (
    DEFAULT_BASE_CACHE_BYTES,
    DEFAULT_PATCH_CONFIG,
    FULL_PREFIX,
    MIN_COMPRESS_BYTES,
    MIN_PATCH_BYTES,
    PATCH_FRACTION,
    PATCH_PREFIX,
    Base,
    BaseCache,
    Encoded,
    Key,
    PatchConfig,
    Repeats,
    Stored,
    compress,
    decode,
    encode,
    frame_len,
    make_patch,
    zstd,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

_FIXTURES = Path(__file__).parent / "fixtures"
_KEY: Key = ("t", "", "m", "2")
_BASE_KEY: Key = ("t", "", "m", "1")
_Rows = dict[Key, Encoded]
# shared word objects: formatting a fresh str per word made a 24 MB input peak near 360 MB
_WORDS = [f"w{i}" for i in range(5000)]


def _text(n: int) -> bytes:
    """``n`` bytes of compressible text that does not repeat itself."""
    return " ".join(random.Random(n).choices(_WORDS, k=n // 4)).encode()[:n]


def _stored(typ: str, blob: bytes, base: Base | None) -> Stored:
    rows: _Rows = {_KEY: Encoded(typ, blob, base.version if base else None)}
    if base is not None:
        rows[_BASE_KEY] = Encoded("msgpack", base.prefix.dict_content, None)
    return Stored(rows)


def test_a_small_value_is_stored_as_the_serde_wrote_it() -> None:
    raw = b"x" * (MIN_COMPRESS_BYTES - 1)

    assert encode("msgpack", raw, None, "2", config=DEFAULT_PATCH_CONFIG) == (
        "msgpack",
        raw,
        None,
    )


def test_a_value_without_a_base_is_a_compressed_full_copy() -> None:
    raw = _text(10_000)

    typ, blob, base_version = encode(
        "msgpack", raw, None, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)
    assert len(blob) < len(raw)
    assert _stored(typ, blob, None).raw(_KEY) == ("msgpack", raw)


def test_a_value_zstd_cannot_shrink_keeps_the_serdes_form() -> None:
    raw = os.urandom(10_000)  # an encrypting serde's output looks like this

    assert encode("msgpack+aes", raw, None, "2", config=DEFAULT_PATCH_CONFIG) == (
        "msgpack+aes",
        raw,
        None,
    )


def test_a_value_close_to_its_base_is_a_patch_that_reads_back() -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    raw = base_raw + b" appended"

    typ, blob, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (PATCH_PREFIX + "msgpack", "1")
    assert len(blob) < 100
    assert _stored(typ, blob, base).raw(_KEY) == ("msgpack", raw)


def test_a_value_under_the_patch_floor_is_a_full_copy_even_beside_its_base() -> None:
    base_raw = _text(MIN_PATCH_BYTES - 100)
    base = Base.from_raw("1", base_raw, 300)
    raw = base_raw + b" appended"  # still under MIN_PATCH_BYTES

    typ, _, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)


def test_a_patch_over_the_fraction_of_its_base_is_a_full_copy_instead() -> None:
    base = Base.from_raw("1", _text(50_000), 12_000)
    raw = os.urandom(25_000).hex().encode()  # nothing in common with the base

    typ, _, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)


def test_a_value_far_smaller_than_its_base_is_a_full_copy() -> None:
    # a summary or trimmed window patches to almost nothing, but resting on the long
    # history it replaced would make every read decode that history and keep it stored
    base_raw = _text(400_000)
    base = Base.from_raw("1", base_raw, 100_000)
    raw = base_raw[-20_000:]

    typ, _, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)


def test_a_version_is_never_patched_against_itself() -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("2", base_raw, 12_000)

    typ, _, base_version = encode(
        "msgpack", base_raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)


def _stored_in_turn(values: Iterable[bytes], *, count: bool = True) -> list[Encoded]:
    """The rows of one channel's ``values``, each encoded as the saver does it; without
    ``count``, as if it did not count what the patches repeat."""
    cache = BaseCache(DEFAULT_BASE_CACHE_BYTES, min_base_bytes=MIN_COMPRESS_BYTES)
    key = ("t", "", "c")
    rows: list[Encoded] = []
    for i, raw in enumerate(values):
        row = encode(
            "msgpack", raw, cache.get(key), str(i), config=DEFAULT_PATCH_CONFIG
        )
        if row.base_version is None:
            cache.put(key, Base.from_raw(str(i), raw, len(row.blob)))
        elif count:
            cache.count_patch(key, row.base_version, len(row.blob))
        rows.append(row)
    return rows


def _bytes(rows: list[Encoded]) -> int:
    return sum(len(row.blob) for row in rows)


def _message(i: int, chars: int = 600) -> bytes:
    """A message whose text compresses about as prose does, unlike any other's."""
    return " ".join(random.Random(i).choices(_WORDS, k=chars // 5)).encode()


def test_a_long_chat_is_stored_in_far_fewer_bytes_than_by_patch_size_alone() -> None:
    chat = list(accumulate(_message(i) for i in range(400)))

    rows = _stored_in_turn(chat)

    assert _bytes(rows) < 0.75 * _bytes(_stored_in_turn(chat, count=False))
    stored = Stored({("t", "", "c", str(i)): row for i, row in enumerate(rows)})
    assert [stored.raw(key)[1] for key in stored.rows] == chat


_DOCUMENT = _text(60_000)


def _rewritten(i: int) -> bytes:
    return _message(i, 1_500)


def _rewritten_in_any_size(i: int) -> bytes:
    return _message(i, random.Random(i).randrange(100, 4_000))


def _piled_up_and_emptied(i: int) -> bytes:
    return b"".join(_message(1_000 + i - j) for j in range(i % 10))


@pytest.mark.parametrize(
    "notes", [_rewritten, _rewritten_in_any_size, _piled_up_and_emptied]
)
def test_notes_that_are_rewritten_or_soon_emptied_leave_the_document_its_base(
    notes: Callable[[int], bytes],
) -> None:
    """A new full copy would cost its bytes and make no later patch smaller."""
    rows = _stored_in_turn(_DOCUMENT + notes(i) for i in range(300))

    assert [row.base_version for row in rows] == [None, *["0"] * 299]


@pytest.mark.parametrize("size", [1_300_000, 3_100_000, 10_000_000])
def test_a_base_above_one_mib_still_patches_an_append_small(size: int) -> None:
    # zstd's default level-3 parameters stop finding a base this large: the patch grows
    # to most of a full copy
    base_raw = _text(size)
    base = Base.from_raw("1", base_raw, size // 4)

    _, blob, base_version = encode(
        "msgpack", base_raw + b" appended", base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert base_version == "1"
    assert len(blob) < 2_000


def test_a_base_above_zstds_dictionary_cut_still_patches_an_append_small() -> None:
    # zstd loads only the last 2^24 - 2 bytes (~16.78 MB) of a dictionary at level 3, so
    # a base used as one leaves its head unmatched; the patch passes the base as a prefix
    base_raw = _text(24_000_000)
    base = Base.from_raw("1", base_raw, len(compress(base_raw)))
    raw = base_raw + _text(1_000_000)

    typ, blob, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (PATCH_PREFIX + "msgpack", "1")
    assert len(blob) < base.stored_len / 10  # the old dictionary patch was about 1/3
    assert _stored(typ, blob, base).raw(_KEY) == ("msgpack", raw)


def test_a_patch_and_a_full_copy_written_by_python_zstandard_still_decode() -> None:
    # made once with zstandard 0.25.0 (zstd 1.5.7), the binding this codec replaced: a
    # 6,000-byte full copy and a patch of it with this suffix appended
    full = (_FIXTURES / "zstandard_base.zst").read_bytes()
    patch = (_FIXTURES / "zstandard_patch.zst").read_bytes()
    base_raw = decode(FULL_PREFIX + "msgpack", full, None, "base")[1]

    value = decode(
        PATCH_PREFIX + "msgpack", patch, zstd.ZstdDict(base_raw, is_raw=True), "patch"
    )

    assert value == ("msgpack", base_raw + b" appended by the old codec")


def test_a_patch_applied_to_other_bytes_fails_its_checksum() -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    typ, blob, _ = encode(
        "msgpack", base_raw + b" appended", base, "2", config=DEFAULT_PATCH_CONFIG
    )
    other = Base.from_raw("1", base_raw.replace(b"w1", b"w2"), 12_000)

    with pytest.raises(PatchError, match="does not apply"):
        _stored(typ, blob, other).raw(_KEY)


def test_a_patch_whose_base_row_is_missing_raises() -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    typ, blob, _ = encode(
        "msgpack", base_raw + b" appended", base, "2", config=DEFAULT_PATCH_CONFIG
    )
    rows: _Rows = {_KEY: Encoded(typ, blob, "1")}

    with pytest.raises(PatchError, match="base row was not found"):
        Stored(rows).raw(_KEY)


def test_a_patch_whose_base_is_a_patch_raises() -> None:
    rows: _Rows = {
        _KEY: Encoded(PATCH_PREFIX + "msgpack", b"p", "1"),
        _BASE_KEY: Encoded(PATCH_PREFIX + "msgpack", b"q", "0"),
    }

    with pytest.raises(PatchError, match="itself a patch"):
        Stored(rows).raw(_KEY)


def test_a_patch_whose_side_row_is_missing_says_so() -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    typ, blob, _ = encode(
        "msgpack", base_raw + b" appended", base, "2", config=DEFAULT_PATCH_CONFIG
    )
    rows: _Rows = {_KEY: Encoded(typ, blob, None)}

    with pytest.raises(PatchError, match="opc_blob_patch names no base"):
        Stored(rows).raw(_KEY)


def test_a_damaged_full_copy_raises_patch_error_naming_the_value() -> None:
    blob = bytearray(compress(_text(10_000)))
    blob[-1] ^= 0xFF  # breaks the content checksum

    with pytest.raises(PatchError, match=r"channel='m'.*does not decompress"):
        _stored(FULL_PREFIX + "msgpack", bytes(blob), None).raw(_KEY)


def test_a_patch_on_a_damaged_full_copy_raises_patch_error() -> None:
    base_raw = _text(50_000)
    patch = make_patch(base_raw, base_raw + b" appended")
    assert patch is not None
    full = bytearray(compress(base_raw))
    full[-1] ^= 0xFF
    rows: _Rows = {
        _KEY: Encoded(PATCH_PREFIX + "msgpack", patch, "1"),
        _BASE_KEY: Encoded(FULL_PREFIX + "msgpack", bytes(full), None),
    }

    with pytest.raises(PatchError, match=r"version='1'.*does not decompress"):
        Stored(rows).raw(_KEY)


def test_frame_len_reads_the_head_rehydrate_selects() -> None:
    lengths = {
        int(n)
        for v in vars(_sql).values()
        if isinstance(v, str)
        for n in re.findall(r"FROM 1 FOR (\d+)", v)
    }
    assert len(lengths) == 1, lengths
    head = lengths.pop()
    for size in (300, 70_000, 3_000_000):
        raw = _text(size)
        patch = make_patch(raw, raw + b"x")
        assert patch is not None

        assert frame_len(compress(raw)[:head]) == len(raw)
        assert frame_len(patch[:head]) == len(raw) + 1


def test_frame_len_of_a_frame_that_records_no_size_raises_patch_error() -> None:
    # a streamed frame, which this saver never writes
    compressor = zstd.ZstdCompressor()
    frame = compressor.compress(b"a" * 1_000) + compressor.flush()

    with pytest.raises(PatchError, match="records no content size"):
        frame_len(frame)


def test_frame_len_of_bytes_that_are_no_frame_raises_patch_error() -> None:
    with pytest.raises(PatchError, match="no zstd frame header"):
        frame_len(b"not a zstd frame header")


def test_a_value_and_base_past_the_window_are_a_full_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    raw = base_raw + b" appended"
    monkeypatch.setattr(_patch, "WINDOW", base.raw_len + len(raw) - 1)

    typ, _, base_version = encode(
        "msgpack", raw, base, "2", config=DEFAULT_PATCH_CONFIG
    )

    assert (typ, base_version) == (FULL_PREFIX + "msgpack", None)


def test_a_patched_value_of_more_than_half_the_window_reads_back() -> None:
    # its frame asks the reader for a window as large as the value
    base, raw = bytes(1000), bytes(_patch.WINDOW // 2 + 1)
    patch = make_patch(base, raw)
    assert patch is not None

    prefix = zstd.ZstdDict(base, is_raw=True)
    assert decode(PATCH_PREFIX + "msgpack", patch, prefix, "a value")[1] == raw


def test_a_read_decodes_a_shared_base_once_and_keeps_others_only_in_keep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    rows: _Rows = {
        _BASE_KEY: Encoded(FULL_PREFIX + "msgpack", compress(base_raw), None)
    }
    for v in ("2", "3"):
        rows["t", "", "m", v] = encode(
            "msgpack", base_raw + v.encode() * 50, base, v, config=DEFAULT_PATCH_CONFIG
        )
    decoded: list[str] = []

    def counting(typ: str, blob: bytes, base: zstd.ZstdDict | None, where: str):
        decoded.append(where)
        return decode(typ, blob, base, where)

    monkeypatch.setattr(_patch, "decode", counting)
    for keep, per_value in (((), 2), (rows, 1)):
        decoded.clear()
        stored = Stored(rows, keep=keep)
        for _ in range(2):
            assert stored.raw(("t", "", "m", "2"))[1].endswith(b"2" * 50)
            assert stored.raw(("t", "", "m", "3"))[1].endswith(b"3" * 50)

        assert sum("version='1'" in w for w in decoded) == 1
        assert [sum(f"version='{v}'" in w for w in decoded) for v in "23"] == [
            per_value,
            per_value,
        ]


def test_a_kept_base_read_first_returns_the_bytes_it_decoded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_raw = _text(50_000)
    base = Base.from_raw("1", base_raw, 12_000)
    rows: _Rows = {
        _BASE_KEY: Encoded(FULL_PREFIX + "msgpack", compress(base_raw), None),
        ("t", "", "m", "2"): encode(
            "msgpack", base_raw + b"2" * 50, base, "2", config=DEFAULT_PATCH_CONFIG
        ),
    }
    decoded: list[tuple[str, bytes]] = []

    def recording(typ: str, blob: bytes, base: zstd.ZstdDict | None, where: str):
        result = decode(typ, blob, base, where)
        if "version='1'" in where:
            decoded.append(result)
        return result

    monkeypatch.setattr(_patch, "decode", recording)
    stored = Stored(rows, keep=rows)

    # ZstdDict.dict_content hands back a new copy of the base on each access
    assert stored.raw(_BASE_KEY)[1] is decoded[0][1]


def test_the_cache_evicts_the_least_recently_used_base_past_its_bound() -> None:
    size = MIN_COMPRESS_BYTES
    cache = BaseCache(bound=2 * size + size // 2, min_base_bytes=MIN_COMPRESS_BYTES)
    cache.put(("t", "", "a"), Base.from_raw("1", b"a" * size, 10))
    cache.put(("t", "", "b"), Base.from_raw("1", b"b" * size, 10))
    cache.get(("t", "", "a"))

    cache.put(("t", "", "c"), Base.from_raw("1", b"c" * size, 10))

    assert cache.get(("t", "", "b")) is None
    assert cache.get(("t", "", "a")) is not None
    assert cache.held == 2 * size


def test_a_patch_counts_on_the_base_it_was_made_against_only() -> None:
    cache = BaseCache(bound=MIN_COMPRESS_BYTES, min_base_bytes=MIN_COMPRESS_BYTES)
    key = ("t", "", "a")
    cache.count_patch(key, "1", 5)  # none held
    cache.put(key, Base.from_raw("1", b"a" * MIN_COMPRESS_BYTES, 10))

    for version, size in (("1", 5), ("0", 70), ("1", 7), ("1", 8)):
        cache.count_patch(key, version, size)

    held = cache.get(key)
    assert held is not None
    assert held.repeats == (5, 2 + 3)
    assert cache.scope_bases("t", "") == {"a": held}
    assert cache.held == MIN_COMPRESS_BYTES


def test_a_patch_as_small_as_the_first_starts_the_count_again() -> None:
    counted = Repeats().plus(5).plus(9)

    assert counted == (5, 4)
    assert counted.plus(5) == (5, 0)
    assert counted.plus(4) == (5, 0)


def test_a_base_whose_row_was_rewritten_keeps_its_count() -> None:
    raw = b"a" * MIN_COMPRESS_BYTES
    base = replace(Base.from_raw("1", raw, 10, xid="7"), repeats=Repeats(5, 4))

    assert base.on_new_row(raw, "8") == replace(base, xid="8")


def test_the_cache_counts_only_bound_evictions() -> None:
    size = MIN_COMPRESS_BYTES
    cache = BaseCache(bound=2 * size + size // 2, min_base_bytes=MIN_COMPRESS_BYTES)
    cache.put(("t", "", "a"), Base.from_raw("1", b"a" * size, 10))
    cache.put(("t", "", "a"), Base.from_raw("2", b"a" * size, 10))  # a replacement
    cache.drop(("t", "", "a"))  # a drop
    cache.put(("t", "", "b"), Base.from_raw("1", b"b" * size, 10))
    cache.put(("t", "", "c"), Base.from_raw("1", b"c" * size, 10))
    assert cache.evictions == 0

    cache.put(("t", "", "d"), Base.from_raw("1", b"d" * size, 10))

    assert cache.evictions == 1


def test_the_cache_refuses_a_negative_bound() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        BaseCache(bound=-1, min_base_bytes=MIN_COMPRESS_BYTES)


def test_zero_bound_cache_never_holds_bases_and_oversized_put_drops_prior() -> None:
    zero = BaseCache(bound=0, min_base_bytes=MIN_COMPRESS_BYTES)
    zero.put(("t", "", "a"), Base.from_raw("1", b"a" * MIN_COMPRESS_BYTES, 10))
    assert (zero.get(("t", "", "a")), zero.held) == (None, 0)

    cache = BaseCache(bound=MIN_COMPRESS_BYTES * 2, min_base_bytes=MIN_COMPRESS_BYTES)
    cache.put(("t", "", "a"), Base.from_raw("1", b"a" * MIN_COMPRESS_BYTES, 10))
    assert cache.held == MIN_COMPRESS_BYTES
    # Replacing with an oversized or undersized base drops the previous entry cleanly.
    cache.put(("t", "", "a"), Base.from_raw("2", b"b" * (MIN_COMPRESS_BYTES * 3), 10))
    assert (cache.get(("t", "", "a")), cache.held) == (None, 0)
    cache.put(("t", "", "a"), Base.from_raw("3", b"c" * MIN_COMPRESS_BYTES, 10))
    cache.put(("t", "", "a"), Base.from_raw("4", b"d" * (MIN_COMPRESS_BYTES - 1), 10))
    assert (cache.get(("t", "", "a")), cache.held) == (None, 0)


def test_the_cache_holds_no_base_larger_than_its_bound() -> None:
    cache = BaseCache(bound=MIN_COMPRESS_BYTES, min_base_bytes=MIN_COMPRESS_BYTES)
    other = Base.from_raw("1", b"b" * MIN_COMPRESS_BYTES, 10)
    cache.put(("t", "", "b"), other)

    cache.put(("t", "", "a"), Base.from_raw("1", b"a" * (MIN_COMPRESS_BYTES + 1), 10))

    assert cache.get(("t", "", "a")) is None
    # refused outright: it evicts nothing to make room it could never have
    assert cache.get(("t", "", "b")) is other
    assert (cache.held, cache.evictions) == (MIN_COMPRESS_BYTES, 0)


def test_the_cache_holds_no_base_too_small_to_patch_against() -> None:
    # zstd refuses a prefix under 8 bytes, and a patch on a tiny base is never kept
    cache = BaseCache(bound=1_000, min_base_bytes=MIN_COMPRESS_BYTES)

    cache.put(("t", "", "a"), Base.from_raw("1", b"a" * (MIN_COMPRESS_BYTES - 1), 10))

    assert (cache.get(("t", "", "a")), cache.held) == (None, 0)


def test_dropping_threads_drops_their_bases_in_every_namespace() -> None:
    cache = BaseCache(bound=10_000, min_base_bytes=MIN_COMPRESS_BYTES)
    one, two, three, four = (
        Base.from_raw("1", c * MIN_COMPRESS_BYTES, 10) for c in (b"1", b"2", b"3", b"4")
    )
    cache.put(("t1", "", "m"), one)
    cache.put(("t2", "", "m"), two)
    cache.put(("t1", "child", "m"), three)
    cache.put(("t3", "", "m"), four)

    cache.drop_threads({"t1", "t3"})

    assert [
        cache.get(k) for k in (("t1", "", "m"), ("t1", "child", "m"), ("t3", "", "m"))
    ] == [None, None, None]
    assert cache.get(("t2", "", "m")) == two
    assert cache.held == MIN_COMPRESS_BYTES


def test_dropping_a_thread_drops_every_channel_of_its_scope_after_an_eviction() -> None:
    cache = BaseCache(bound=3 * MIN_COMPRESS_BYTES, min_base_bytes=MIN_COMPRESS_BYTES)
    bases = [
        Base.from_raw("1", c * MIN_COMPRESS_BYTES, 10) for c in (b"1", b"2", b"3", b"4")
    ]
    cache.put(("t1", "", "m1"), bases[0])
    cache.put(("t1", "", "m2"), bases[1])
    cache.put(("t2", "", "m3"), bases[2])
    cache.put(("t1", "", "m4"), bases[3])  # evicts ("t1", "", "m1")

    cache.drop_threads({"t1"})

    assert [cache.get(("t1", "", c)) for c in ("m1", "m2", "m4")] == [None, None, None]
    assert cache.held == MIN_COMPRESS_BYTES


class _CountingDict(dict[tuple[str, str], dict[str, Base]]):
    """Counts the scopes every scan of the cache's scope index visits."""

    visits = 0

    def __iter__(self) -> Iterator[tuple[str, str]]:
        for key in super().__iter__():
            self.visits += 1
            yield key


def test_dropping_many_threads_reads_the_scope_index_once() -> None:
    # a prune of many threads runs on the event loop: one pass over the (thread, ns)
    # scopes, not one per thread and not one per held base
    cache = BaseCache(bound=1 << 20, min_base_bytes=MIN_COMPRESS_BYTES)
    for i in range(100):
        for channel in ("m", "n"):
            cache.put(
                (f"t{i}", "", channel),
                Base.from_raw("1", b"x" * MIN_COMPRESS_BYTES, 10),
            )
    counting = _CountingDict(cache._by_scope)
    cache._by_scope = counting

    cache.drop_threads({f"t{i}" for i in range(50)})

    assert counting.visits == 100
    assert cache.get(("t0", "", "m")) is None
    assert cache.get(("t50", "", "n")) is not None


def test_dropping_empty_thread_set_does_not_scan_the_cache() -> None:
    cache = BaseCache(bound=1 << 20, min_base_bytes=MIN_COMPRESS_BYTES)
    cache.put(("t1", "", "m"), Base.from_raw("1", b"x" * MIN_COMPRESS_BYTES, 10))
    counting = _CountingDict(cache._by_scope)
    cache._by_scope = counting

    cache.drop_threads(set())

    assert counting.visits == 0


def test_clearing_the_cache_drops_every_base() -> None:
    cache = BaseCache(bound=10_000, min_base_bytes=MIN_COMPRESS_BYTES)
    cache.put(("t1", "", "m"), Base.from_raw("1", b"1" * MIN_COMPRESS_BYTES, 10))
    cache.put(("t2", "", "m"), Base.from_raw("1", b"2" * MIN_COMPRESS_BYTES, 10))

    cache.clear()

    assert (cache.get(("t1", "", "m")), cache.get(("t2", "", "m")), cache.held) == (
        None,
        None,
        0,
    )


def test_decode_rejects_unrecognized_opc_type_tag() -> None:
    with pytest.raises(PatchError, match="unrecognized stored encoding"):
        decode("opc:future:msgpack", b"bytes", None, "test row")


def test_stored_self_referencing_patch_reports_base_is_itself_a_patch() -> None:
    key = ("t1", "", "m", "1")
    stored = Stored({key: Encoded(f"{PATCH_PREFIX}msgpack", b"patch", "1")})
    with pytest.raises(PatchError, match="base is itself a patch"):
        stored.raw(key)


def test_stored_raw_unkept_base_populates_dict_and_patch_reuses_it() -> None:
    raw_v1 = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw_v2 = raw_v1 + b"tail-delta"
    enc_v1 = encode("msgpack", raw_v1, None, version="1", config=DEFAULT_PATCH_CONFIG)
    base = Base.from_raw("1", raw_v1, len(enc_v1.blob))
    enc_v2 = encode("msgpack", raw_v2, base, version="2", config=DEFAULT_PATCH_CONFIG)
    assert enc_v2.base_version == "1"

    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    stored = Stored({k1: enc_v1, k2: enc_v2}, keep=())

    assert stored.raw(k1) == ("msgpack", raw_v1)
    held = stored._bases[k1]
    assert held is not None
    assert held.raw_len == len(raw_v1)
    assert k1 not in stored._decoded
    assert stored.raw(k2) == ("msgpack", raw_v2)


def test_a_base_zstd_refuses_as_a_prefix_stays_readable_when_a_patch_kept_it() -> None:
    """This saver writes no patch on so short a base; a damaged side row can name one."""
    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    rows: _Rows = {
        k1: Encoded("msgpack", b"7 bytes", None),
        k2: Encoded(PATCH_PREFIX + "msgpack", b"patch", "1"),
    }

    for keep in ((), rows):
        base_first = Stored(rows, keep=keep)
        for _ in range(2):
            with pytest.raises(ValueError, match="eight bytes"):
                base_first.raw(k1)

        patch_first = Stored(rows, keep=keep)
        for _ in range(2):
            with pytest.raises(ValueError, match="eight bytes"):
                patch_first.raw(k2)
        if keep:
            assert patch_first.raw(k1) == ("msgpack", b"7 bytes")
        else:
            with pytest.raises(ValueError, match="eight bytes"):
                patch_first.raw(k1)


def test_stored_reuses_cached_base_dict_for_patch_without_decompressing_base() -> None:
    raw_v1 = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw_v2 = raw_v1 + b"tail-delta"
    enc_v1 = encode("msgpack", raw_v1, None, version="1", config=DEFAULT_PATCH_CONFIG)
    base = Base.from_raw("1", raw_v1, len(enc_v1.blob))
    enc_v2 = encode("msgpack", raw_v2, base, version="2", config=DEFAULT_PATCH_CONFIG)
    assert enc_v2.base_version == "1"

    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    stored = Stored({k1: enc_v1, k2: enc_v2}, cached_bases={k1: base})

    assert stored.raw(k2) == ("msgpack", raw_v2)
    # _bases[k1] stays None because the DB base blob was never decompressed
    assert stored._bases[k1] is None


def test_stored_falls_back_to_db_base_when_cached_base_is_stale() -> None:
    raw_v1 = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw_v2 = raw_v1 + b"tail-delta"
    enc_v1 = encode("msgpack", raw_v1, None, version="1", config=DEFAULT_PATCH_CONFIG)
    real_base = Base.from_raw("1", raw_v1, len(enc_v1.blob))
    enc_v2 = encode(
        "msgpack", raw_v2, real_base, version="2", config=DEFAULT_PATCH_CONFIG
    )
    assert enc_v2.base_version == "1"

    stale_raw = b"".join(f"stale-{i:04d}-other!!;".encode() for i in range(400))
    stale_base = Base.from_raw("1", stale_raw, len(enc_v1.blob))

    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    stored = Stored({k1: enc_v1, k2: enc_v2}, cached_bases={k1: stale_base})

    assert stored.raw(k2) == ("msgpack", raw_v2)
    # Fell back to decompressing the DB base row and built its dictionary
    assert stored._bases[k1] is not None


def test_stored_missing_base_row_raises_even_when_cached() -> None:
    raw_v1 = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw_v2 = raw_v1 + b"tail-delta"
    enc_v1 = encode("msgpack", raw_v1, None, version="1", config=DEFAULT_PATCH_CONFIG)
    base = Base.from_raw("1", raw_v1, len(enc_v1.blob))
    enc_v2 = encode("msgpack", raw_v2, base, version="2", config=DEFAULT_PATCH_CONFIG)
    assert enc_v2.base_version == "1"

    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    stored = Stored({k2: enc_v2}, cached_bases={k1: base})

    with pytest.raises(PatchError, match="base row was not found"):
        stored.raw(k2)


def test_stored_wire_skipped_stale_base_raises_stale_cached_base_error() -> None:
    from open_postgres_checkpointer._patch import StaleCachedBaseError

    raw_v1 = b"".join(f"item-{i:04d}-payload;".encode() for i in range(400))
    raw_v2 = raw_v1 + b"tail-delta"
    enc_v1 = encode("msgpack", raw_v1, None, version="1", config=DEFAULT_PATCH_CONFIG)
    real_base = Base.from_raw("1", raw_v1, len(enc_v1.blob))
    enc_v2 = encode(
        "msgpack", raw_v2, real_base, version="2", config=DEFAULT_PATCH_CONFIG
    )
    assert enc_v2.base_version == "1"

    stale_raw = b"".join(f"stale-{i:04d}-other!!;".encode() for i in range(400))
    stale_base = Base.from_raw("1", stale_raw, len(enc_v1.blob))

    k1 = ("t1", "", "m", "1")
    k2 = ("t1", "", "m", "2")
    # Wire-skipped base row carries empty placeholder bytes and is named in skipped_bases
    stored = Stored(
        {k1: Encoded(enc_v1.typ, b"", None), k2: enc_v2},
        cached_bases={k1: stale_base},
        skipped_bases={k1},
    )

    with pytest.raises(StaleCachedBaseError):
        stored.raw(k2)


def test_a_row_without_bytes_that_no_held_copy_explains_reads_as_an_empty_value() -> (
    None
):
    """A serde may store NULL for a value; a read that skipped nothing sees that too."""
    key = ("t1", "", "m", "1")
    stored = Stored({key: Encoded("null", b"", None)}, skipped_bases={key})

    assert stored.raw(key) == ("null", b"")


def test_base_cache_scope_bases_tracks_puts_evictions_drops_and_clears() -> None:
    b1 = Base.from_raw("1", b"a" * MIN_COMPRESS_BYTES, 10)
    b2 = Base.from_raw("2", b"b" * MIN_COMPRESS_BYTES, 10)
    b3 = Base.from_raw("3", b"c" * MIN_COMPRESS_BYTES, 10)
    cache = BaseCache(bound=MIN_COMPRESS_BYTES * 2, min_base_bytes=MIN_COMPRESS_BYTES)

    assert cache.scope_bases("t1", "") == {}
    cache.put(("t1", "", "m1"), b1)
    cache.put(("t1", "", "m2"), b2)
    assert cache.scope_bases("t1", "") == {"m1": b1, "m2": b2}

    # Evicting ("t1", "", "m1") updates _by_scope
    cache.put(("t2", "", "m3"), b3)
    assert cache.scope_bases("t1", "") == {"m2": b2}
    assert cache.scope_bases("t2", "") == {"m3": b3}

    cache.drop_threads({"t1"})
    assert cache.scope_bases("t1", "") == {}
    assert cache.scope_bases("t2", "") == {"m3": b3}

    cache.clear()
    assert cache.scope_bases("t2", "") == {}


# ── PatchConfig ─────────────────────────────────────────────────────────────────────────


def test_patch_config_defaults_and_validation() -> None:
    assert (
        PatchConfig(
            min_compress_bytes=MIN_COMPRESS_BYTES,
            min_patch_bytes=MIN_PATCH_BYTES,
            patch_fraction=PATCH_FRACTION,
            compression_level=3,
        )
        == DEFAULT_PATCH_CONFIG
    )
    assert DEFAULT_PATCH_CONFIG.min_base_bytes == MIN_COMPRESS_BYTES
    # zstd refuses prefixes under 8 bytes even when min_compress_bytes is lower
    assert PatchConfig(min_compress_bytes=0, min_patch_bytes=0).min_base_bytes == 8
    assert PatchConfig(min_compress_bytes=4, min_patch_bytes=8).min_base_bytes == 8
    # int patch_fraction=1 is normalized to float 1.0
    one = PatchConfig(patch_fraction=1)
    assert one.patch_fraction == 1.0
    assert type(one.patch_fraction) is float

    for bad_kwargs, pattern in (
        ({"min_compress_bytes": -1}, "min_compress_bytes"),
        ({"min_compress_bytes": True}, "min_compress_bytes"),
        # no floor above True's value of 1, so only its type can refuse it
        ({"min_compress_bytes": 0, "min_patch_bytes": True}, "min_patch_bytes"),
        ({"min_compress_bytes": 2048, "min_patch_bytes": 1024}, "min_patch_bytes"),
        ({"patch_fraction": 0.0}, "patch_fraction"),
        ({"patch_fraction": -0.1}, "patch_fraction"),
        ({"patch_fraction": 1.01}, "patch_fraction"),
        ({"patch_fraction": float("nan")}, "patch_fraction"),
        ({"patch_fraction": float("inf")}, "patch_fraction"),
        ({"patch_fraction": True}, "patch_fraction"),
        ({"min_compress_bytes": 256.5}, "min_compress_bytes"),
        ({"min_compress_bytes": None}, "min_compress_bytes"),
        ({"min_patch_bytes": 1024.5}, "min_patch_bytes"),
        ({"min_patch_bytes": None}, "min_patch_bytes"),
        ({"patch_fraction": None}, "patch_fraction"),
        ({"patch_fraction": "0.5"}, "patch_fraction"),
        ({"compression_level": 0}, "compression_level"),
        ({"compression_level": -1}, "compression_level"),
        ({"compression_level": 23}, "compression_level"),
        ({"compression_level": True}, "compression_level"),
        ({"compression_level": 3.0}, "compression_level"),
        ({"compression_level": None}, "compression_level"),
    ):
        with pytest.raises(ValueError, match=pattern):
            PatchConfig(**bad_kwargs)  # type: ignore[arg-type]


def test_encode_respects_custom_patch_config() -> None:
    small_rep = b"alpha-beta-gamma-" * 10  # 170 bytes (< 256, >= 128)
    assert (
        encode("msgpack", small_rep, None, version="1", config=DEFAULT_PATCH_CONFIG).typ
        == "msgpack"
    )
    low_compress = PatchConfig(min_compress_bytes=128, min_patch_bytes=512)
    enc_small = encode("msgpack", small_rep, None, version="1", config=low_compress)
    assert enc_small.typ == FULL_PREFIX + "msgpack"
    assert decode(enc_small.typ, enc_small.blob, None, "small") == (
        "msgpack",
        small_rep,
    )

    # Custom min_patch_bytes: 700-byte append patches under min_patch_bytes=512, not 1024.
    base_raw = _text(650)
    enc_base = encode("msgpack", base_raw, None, version="1", config=low_compress)
    base = Base.from_raw("1", base_raw, len(enc_base.blob))
    grown = base_raw + b" trailing edit"
    assert (
        encode(
            "msgpack", grown, base, version="2", config=DEFAULT_PATCH_CONFIG
        ).base_version
        is None
    )
    patched = encode("msgpack", grown, base, version="2", config=low_compress)
    assert patched.base_version == "1"
    assert patched.typ == PATCH_PREFIX + "msgpack"
    assert decode(patched.typ, patched.blob, base.prefix, "grown") == ("msgpack", grown)

    # Custom patch_fraction: a ~35% change is rejected at 0.25 but accepted at 0.50.
    base_large = _text(8000)
    enc_large = encode(
        "msgpack", base_large, None, version="1", config=DEFAULT_PATCH_CONFIG
    )
    large_base = Base.from_raw("1", base_large, len(enc_large.blob))
    rng = random.Random(42)
    extra = rng.randbytes(int(len(enc_large.blob) * 0.35))
    mid_raw = base_large + extra
    at_default = encode(
        "msgpack", mid_raw, large_base, version="2", config=DEFAULT_PATCH_CONFIG
    )
    at_half = encode(
        "msgpack",
        mid_raw,
        large_base,
        version="2",
        config=PatchConfig(patch_fraction=0.50),
    )
    assert at_default.base_version is None
    assert at_half.base_version == "1"
    assert decode(at_half.typ, at_half.blob, large_base.prefix, "mid") == (
        "msgpack",
        mid_raw,
    )


@pytest.mark.parametrize("fraction", [5e-324, sys.float_info.min])
def test_the_smallest_patch_fraction_stores_a_full_copy(fraction: float) -> None:
    """``PatchConfig`` accepts any fraction above 0. One this small keeps no patch, so the
    value is stored whole; dividing a length by it must not overflow."""
    config = PatchConfig(patch_fraction=fraction)
    base_raw = _text(8000)
    base = Base.from_raw("1", base_raw, len(compress(base_raw)))
    grown = base_raw + b" one more word"

    stored = encode("msgpack", grown, base, version="2", config=config)

    assert stored.typ == FULL_PREFIX + "msgpack"
    assert decode(stored.typ, stored.blob, None, "grown") == ("msgpack", grown)


def test_compression_level_sets_full_copies_and_leaves_patches_alone() -> None:
    raw = _text(20_000)
    grown = raw + b" one more turn " + _text(500)
    # ADR-0053: the level-3 frame every release before `compression_level` wrote
    level_3 = zstd.compress(
        raw,
        options={
            zstd.CompressionParameter.compression_level: 3,
            zstd.CompressionParameter.checksum_flag: 1,
        },
    )
    base = Base.from_raw("1", raw, len(level_3))
    default_patch = encode(
        "msgpack", grown, base, version="2", config=DEFAULT_PATCH_CONFIG
    )
    assert default_patch.base_version == "1"

    sizes: dict[int, int] = {}
    for level in (1, 3, 19, 22):
        config = PatchConfig(compression_level=level)
        full = encode("msgpack", raw, None, version="1", config=config)
        assert decode(full.typ, full.blob, None, "full") == ("msgpack", raw)
        sizes[level] = len(full.blob)
        patch = encode("msgpack", grown, base, version="2", config=config)
        assert patch == default_patch

    default = encode("msgpack", raw, None, version="1", config=DEFAULT_PATCH_CONFIG)
    assert default == Encoded(FULL_PREFIX + "msgpack", level_3, None)
    assert sizes[1] > sizes[3] > sizes[19] >= sizes[22]


def test_base_cache_and_stored_as_base_respect_min_base_bytes() -> None:
    cache = BaseCache(bound=4096, min_base_bytes=128)
    small = Base.from_raw("1", b"a" * 160, 40)
    tiny = Base.from_raw("2", b"b" * 64, 64)
    cache.put(("t1", "", "m"), small)
    assert cache.get(("t1", "", "m")) is small
    cache.put(("t1", "", "m"), tiny)
    assert cache.get(("t1", "", "m")) is None

    k = ("t1", "", "m", "1")
    raw = b"a" * 160
    stored = Stored({k: Encoded("msgpack", raw, None)})
    assert stored.as_base(k, 4096, min_base_bytes=MIN_COMPRESS_BYTES) is None
    built = stored.as_base(k, 4096, min_base_bytes=128)
    assert built is not None
    assert built.raw_len == 160
