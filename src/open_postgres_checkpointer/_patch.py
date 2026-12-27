"""Patch storage: zstd full copies, zstd patches against a full copy, and the writer's bases.

A stored value is one of:

- the serde's own bytes under the serde's own type, as upstream writes it (values below
  :data:`MIN_COMPRESS_BYTES`, values zstd does not shrink, and everything in full-copies mode);
- a full copy compressed by the saver, type ``opc:zstd:<serde type>``;
- a patch (values of :data:`MIN_PATCH_BYTES` and up), type ``opc:zstd-patch:<serde type>``:
  the value compressed with its base's bytes as a zstd prefix, and read back with them as
  one. ``opc_blob_patch`` names the base, which is always a full copy
  (one of the two kinds above), so a read applies at most one patch per value.

Every frame carries zstd's content checksum, so a patch applied to any bytes other than its
base's fails the checksum instead of returning a wrong value.
"""

from __future__ import annotations

import math
import sys
from collections import OrderedDict
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Final, NamedTuple, TypeGuard, cast

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd

from open_postgres_checkpointer._errors import CheckpointerError, PatchError

if TYPE_CHECKING:
    from collections.abc import Collection, Iterable, Mapping
    from collections.abc import Set as AbstractSet

#: Below this a zstd frame costs more than it saves; such a value stays in upstream's form.
MIN_COMPRESS_BYTES: Final = 256
#: Below this a value is never patched: its side row and index cost more than the patch
#: saves.
MIN_PATCH_BYTES: Final = 1024
#: A text of at least this many characters is stored as a value of its own; a shorter one
#: stays in the checkpoint, where it costs less than a row of its own (ADR-0096).
MIN_TEXT_CHARS: Final = 1024
#: Bounds a patch two ways. A patch is kept only when it is at most this fraction of its
#: base's stored size. A base may be at most 1 / this (4 times) the value's size
#: (:func:`max_base_len`), since every read of the value decodes the whole base.
PATCH_FRACTION: Final = 0.25
#: The zstd level of every patch and pending write, and the default for full copies.
COMPRESSION_LEVEL: Final = 3
#: The highest level zstd has; its windows still fit the default decompression limit.
_MAX_COMPRESSION_LEVEL: Final = 22
#: zstd refuses raw prefix dictionaries shorter than 8 bytes.
_MIN_PREFIX_BYTES: Final = 8


@dataclass(frozen=True, slots=True)
class PatchConfig:
    """Write-side compression and patching thresholds, and the zstd level, for the saver.

    Every read decodes stored values from their type tags regardless of the writer's
    configuration, so changing these settings never breaks reads of existing rows.
    """

    min_compress_bytes: int = MIN_COMPRESS_BYTES
    """Minimum serialized byte length to attempt zstd compression on blobs and pending
    writes (default 256)."""
    min_patch_bytes: int = MIN_PATCH_BYTES
    """Minimum serialized byte length to attempt patching against a base (default 1024).
    Must be at least ``min_compress_bytes``."""
    patch_fraction: float = PATCH_FRACTION
    """Maximum patch size as a fraction of its base's stored size, in ``(0, 1]`` (default
    0.25). Also bounds how much larger a base may be than the value (at most
    ``1 / patch_fraction`` times the value's raw size)."""
    compression_level: int = COMPRESSION_LEVEL
    """zstd level, 1 to 22, of the full copies a put stores (default 3). A higher level
    stores less and compresses slower: `aput` waits for it on a codec thread of the
    saver, which its other puts and reads share. Patches do not depend on it, and the
    saver's pending writes stay at level 3
    ([ADR-0053](adr/0053-full-copy-compression-level.md))."""

    def __post_init__(self) -> None:
        if (
            # not isinstance: bool is an int
            type(self.min_compress_bytes) is not int or self.min_compress_bytes < 0
        ):
            msg = (
                "min_compress_bytes must be a non-negative integer; "
                f"got {self.min_compress_bytes!r}"
            )
            raise ValueError(msg)
        if (
            type(self.min_patch_bytes) is not int
            or self.min_patch_bytes < self.min_compress_bytes
        ):
            msg = (
                f"min_patch_bytes ({self.min_patch_bytes!r}) must be an integer "
                f"at least min_compress_bytes ({self.min_compress_bytes!r})"
            )
            raise ValueError(msg)
        if (
            not isinstance(cast("object", self.patch_fraction), (int, float))
            or isinstance(self.patch_fraction, bool)
            or not math.isfinite(self.patch_fraction)
            or not 0.0 < self.patch_fraction <= 1.0
        ):
            msg = (
                "patch_fraction must be a finite number in (0, 1]; "
                f"got {self.patch_fraction!r}"
            )
            raise ValueError(msg)
        if (
            type(self.compression_level) is not int
            or not 1 <= self.compression_level <= _MAX_COMPRESSION_LEVEL
        ):
            msg = (
                f"compression_level must be an integer from 1 to {_MAX_COMPRESSION_LEVEL}; "
                f"got {self.compression_level!r}"
            )
            raise ValueError(msg)
        if type(self.patch_fraction) is not float:
            object.__setattr__(self, "patch_fraction", float(self.patch_fraction))

    @property
    def min_base_bytes(self) -> int:
        """Smallest raw full copy eligible to be held or fetched as a patch base."""
        return max(_MIN_PREFIX_BYTES, self.min_compress_bytes)


#: Default write-side patching and compression thresholds.
DEFAULT_PATCH_CONFIG: Final = PatchConfig()
#: Default bound on base bytes held per saver, counted as the serde's bytes of each base.
DEFAULT_BASE_CACHE_BYTES: Final = 64 * 1024 * 1024


#: Every type tag of ours starts with this; upstream's never do.
OUR_PREFIX: Final = "opc:"
#: The type tag of a patch and of a full copy the saver compressed: this prefix, then the
#: serde's own type.
PATCH_PREFIX: Final = OUR_PREFIX + "zstd-patch:"
FULL_PREFIX: Final = OUR_PREFIX + "zstd:"


def refuse_reserved_type(typ: str) -> None:
    """Refuse a serde type tag in our prefix before it is written: stored, it could not be
    read back, and while `rehydrate` has patching off the database would refuse its put
    every time."""
    if typ.startswith(OUR_PREFIX):
        msg = (
            f"the serde returned type {typ!r}, which starts with the prefix {OUR_PREFIX!r} "
            "reserved for this saver's own stored encodings; use a serde whose type tags "
            "do not"
        )
        raise CheckpointerError(msg)


#: The largest window a patch is made with and read back with; a base and value that
#: together exceed it are stored as a full copy.
_WINDOW_LOG: Final = 28
WINDOW: Final = 1 << _WINDOW_LOG
#: Precomputed options for every saver-compressed full copy and pending write, by level.
_FULL_OPTIONS: Final[dict[int, dict[int, int]]] = {
    level: {
        zstd.CompressionParameter.compression_level: level,
        zstd.CompressionParameter.checksum_flag: 1,
    }
    for level in range(1, _MAX_COMPRESSION_LEVEL + 1)
}
#: Precomputed patch compression options keyed by window_log (10.._WINDOW_LOG).
_PATCH_OPTIONS: Final[dict[int, dict[int, int]]] = {
    w: {
        zstd.CompressionParameter.compression_level: COMPRESSION_LEVEL,
        zstd.CompressionParameter.strategy: zstd.Strategy.dfast,
        zstd.CompressionParameter.window_log: w,
        zstd.CompressionParameter.enable_long_distance_matching: 1,
        zstd.CompressionParameter.hash_log: 17,
        zstd.CompressionParameter.chain_log: 17,
        zstd.CompressionParameter.checksum_flag: 1,
    }
    for w in range(10, _WINDOW_LOG + 1)
}
#: Options for every patch decompression.
_DECODE_PATCH_OPTIONS: Final[dict[int, int]] = {
    zstd.DecompressionParameter.window_log_max: _WINDOW_LOG,
}


def compress(raw: bytes, level: int = COMPRESSION_LEVEL) -> bytes:
    """A full copy: one zstd frame with its content size and checksum."""
    return zstd.compress(raw, options=_FULL_OPTIONS[level])


def max_base_len(raw_len: int, patch_fraction: float) -> int:
    """The largest base a value of ``raw_len`` bytes is patched against: one that fits
    zstd's window with the value and is at most ``1 / patch_fraction`` times the value."""
    # int() last: a tiny fraction makes the quotient infinite
    return int(min(WINDOW - raw_len, raw_len / patch_fraction))


def make_patch(base: bytes | Base, raw: bytes) -> bytes | None:
    """``raw`` compressed against ``base``; None when the two do not fit zstd's window."""
    if isinstance(base, Base):
        prefix = base.prefix.as_prefix
        base_len = base.raw_len
    else:
        prefix = zstd.ZstdDict(base, is_raw=True).as_prefix
        base_len = len(base)
    window_needed = base_len + len(raw)
    if window_needed > WINDOW:
        return None
    # The base is a prefix, not a dictionary: at this strategy zstd loads only the last
    # 2^24 - 2 bytes of a dictionary, so a larger base's head would go unmatched.
    # Long-distance matching finds the base anywhere in the window, so small fixed tables
    # suffice. One-shot compress records the content size in the frame.
    # Note: libzstd clears ZSTD_CCtx_refPrefix after FLUSH_FRAME, so a prefix compressor
    # cannot be reused across frames.
    return zstd.compress(
        raw,
        # the smallest window that holds base and value; zstd's minimum is 2^10
        options=_PATCH_OPTIONS[max(10, (window_needed - 1).bit_length())],
        zstd_dict=prefix,
    )


def frame_len(head: bytes) -> int:
    """A frame's decompressed size, read from its header (every frame of ours records it).

    Raises :class:`PatchError` when ``head`` is no frame header or records no size.
    """
    try:
        # the stub types it int, but a streamed frame (never ours) records no size
        size = cast("int | None", zstd.get_frame_info(head).decompressed_size)
    except zstd.ZstdError as e:
        msg = f"a stored value has no zstd frame header ({e})"
        raise PatchError(msg) from e
    if size is None:
        msg = "a stored zstd frame records no content size, so this saver did not write it"
        raise PatchError(msg)
    return size


def full_len(typ: str, blob: bytes) -> int:
    """The serde's byte count for a stored full copy, read without decompressing it."""
    if typ.startswith(FULL_PREFIX):
        return frame_len(blob)
    return len(blob)


def raw_len(typ: str, blob: bytes) -> int:
    """The serde's byte count for a stored value, also a patch, read without decompressing it;
    of a damaged one its stored size."""
    if typ.startswith(OUR_PREFIX):
        try:
            return frame_len(blob)
        except PatchError:
            pass
    return len(blob)


def rows_size(
    rows: Iterable[Mapping[str, Any]], typ: str = "type", blob: str = "blob"
) -> int:
    """The serialized bytes of the stored values in two columns of a statement's rows."""
    return sum(raw_len(r[typ], r[blob]) for r in rows if r[blob] is not None)


def decode(
    typ: str, blob: bytes, base: zstd.ZstdDict | None, where: str
) -> tuple[str, bytes]:
    """The serde's ``(type, bytes)`` for a stored value; ``base`` holds a patch's base's bytes.

    ``where`` names the value in an error. Raises :class:`PatchError` when a patch has no
    base or does not apply to the base's bytes, or a full copy does not decompress.
    """
    if typ.startswith(PATCH_PREFIX):
        if base is None:
            msg = f"{where} is a patch, but its base row was not found"
            raise PatchError(msg)
        # decoding with the base as a prefix also reads patches made against it as a
        # raw-content dictionary, without copying the base again
        try:
            raw = zstd.decompress(
                blob,
                zstd_dict=base.as_prefix,
                options=_DECODE_PATCH_OPTIONS,
            )
        except zstd.ZstdError as e:
            msg = f"{where}: the patch does not apply to its base ({e})"
            raise PatchError(msg) from e
        return typ[len(PATCH_PREFIX) :], raw
    if typ.startswith(FULL_PREFIX):
        try:
            raw = zstd.decompress(blob)
        except zstd.ZstdError as e:
            msg = f"{where}: the stored full copy does not decompress ({e})"
            raise PatchError(msg) from e
        return typ[len(FULL_PREFIX) :], raw
    if typ.startswith(OUR_PREFIX):
        msg = f"{where}: unrecognized stored encoding {typ!r}"
        raise PatchError(msg)
    return typ, blob


class StaleCachedBaseError(Exception):
    """Raised internally when a cached base is not the stored one: its row has another
    `xmin`, or a patch on it fails zstd's content checksum. The caller drops it and fetches
    the row from Postgres."""


#: (thread_id, checkpoint_ns, channel, version): one stored value's key.
Key = tuple[str, str, str, str]


class Stored:
    """The stored rows one read fetched.

    ``rows`` maps a key to its stored row; the row's ``base_version`` is set only for a
    patch, and the base's own row must be among ``rows``. Each base the patches name
    is decompressed once per read and held as one zstd dictionary, which also gives the
    base's own bytes. Other values stay decoded only when in ``keep``, so a page holds the
    stored bytes of its values and decoded only those in ``keep``.
    """

    def __init__(
        self,
        rows: dict[Key, Encoded],
        *,
        keep: Collection[Key] = (),
        cached_bases: Mapping[Key, Base] | None = None,
        skipped_bases: AbstractSet[Key] | None = None,
    ) -> None:
        self.rows = rows
        self._keep = keep
        self._cached_bases: Mapping[Key, Base] = cached_bases or {}
        self._skipped_bases: AbstractSet[Key] = skipped_bases or frozenset()
        # the serde's (type, bytes) of each key in keep, once decoded
        self._decoded: dict[Key, tuple[str, bytes]] = {}
        # each base a patch names, built on first use
        self._bases: dict[Key, Base | None] = {
            (*key[:3], row.base_version): None
            for key, row in rows.items()
            if row.base_version is not None
        }

    def base_key(self, key: Key) -> Key:
        """The full copy ``key``'s value rests on: its base for a patch, else itself."""
        base_version = self.rows[key].base_version
        return key if base_version is None else (*key[:3], base_version)

    def raw(self, key: Key) -> tuple[str, bytes]:
        """The serde's ``(type, bytes)`` for ``key``. Kept for the next call when ``key``
        is in ``keep``."""
        if (cached := self._decoded.get(key)) is not None:
            return cached
        typ, blob, _ = self.rows[key]
        if typ.startswith(PATCH_PREFIX):
            decoded = self._patched(key)
        elif key in self._skipped_bases and key in self._cached_bases:
            held = self._cached_bases[key]
            decoded = typ.removeprefix(FULL_PREFIX), held.prefix.dict_content
        elif (base := self._bases.get(key)) is not None:
            # A patch on this page already built the base; reuse its bytes rather than
            # decompressing the blob a second time.
            decoded = typ.removeprefix(FULL_PREFIX), base.prefix.dict_content
        else:
            decoded = decode(typ, blob, None, _where(key))
            if key in self._bases:
                # built from raw: dict_content copies the bytes at each access
                self._bases[key] = Base.from_raw(key[3], decoded[1], len(blob))
        if key in self._keep:
            self._decoded[key] = decoded
        return decoded

    def _patched(self, key: Key) -> tuple[str, bytes]:
        """The serde's ``(type, bytes)`` of the patch at ``key``."""
        typ, blob, base_version = self.rows[key]
        where = _where(key)
        if base_version is None:
            msg = f"{where} is a patch, but opc_blob_patch names no base for it"
            raise PatchError(msg)
        base_key = (*key[:3], base_version)
        base_row = self.rows.get(base_key)
        if base_row is None:
            # base row was not fetched; decode raises PatchError
            return decode(typ, blob, None, where)
        if base_row.typ.startswith(PATCH_PREFIX):
            msg = f"{where} is a patch whose base is itself a patch"
            raise PatchError(msg)
        base = self._bases[base_key]
        if base is None and (held := self._cached_bases.get(base_key)) is not None:
            # Decode against the held base, without decompressing the stored one. Every patch
            # carries a zstd checksum: if the held base went stale (e.g. a synthetic version
            # reused after an external delete), use the database's own row instead, or have it
            # fetched when it came without its bytes, so a stale cache never returns a wrong
            # value.
            try:
                return decode(typ, blob, held.prefix, where)
            except PatchError:
                if base_key in self._skipped_bases:
                    raise StaleCachedBaseError(base_key) from None
        if base is None:
            if base_key in self._skipped_bases:
                raise StaleCachedBaseError(base_key)
            # Not `raw`: when zstd refuses a base under 8 bytes as a prefix, a kept one must
            # already be in `_decoded`, where it stays readable.
            decoded = decode(base_row.typ, base_row.blob, None, _where(base_key))
            if base_key in self._keep:
                self._decoded[base_key] = decoded
            base = Base.from_raw(base_version, decoded[1], len(base_row.blob))
            self._bases[base_key] = base
        return decode(typ, blob, base.prefix, where)

    def as_base(
        self,
        key: Key,
        bound: int,
        *,
        min_base_bytes: int,
    ) -> Base | None:
        """Build a :class:`Base` for full copy ``key`` if its size fits ``bound``, or return
        the one a patch on this read used."""
        if (base := self._bases.get(key)) is not None:
            return base if min_base_bytes <= base.raw_len <= bound else None
        _, raw = self.raw(key)
        if not min_base_bytes <= len(raw) <= bound:
            return None
        return Base.from_raw(key[3], raw, len(self.rows[key].blob))


def _where(key: Key) -> str:
    """How an error message names the value stored at ``key``."""
    thread_id, checkpoint_ns, channel, version = key
    return (
        f"stored value (thread_id={thread_id!r}, checkpoint_ns={checkpoint_ns!r}, "
        f"channel={channel!r}, version={version!r})"
    )


def where_write(thread_id: str, row: Mapping[str, Any]) -> str:
    """How an error message names the pending write in ``row``, a row of ``thread_id``'s."""
    return (
        f"pending write (thread_id={thread_id!r}, "
        + f"checkpoint_ns={row['checkpoint_ns']!r}, "
        + f"checkpoint_id={row['checkpoint_id']!r}, "
        + f"task_id={row['task_id']!r}, idx={row['idx']!r})"
    )


class Encoded(NamedTuple):
    """A value's stored row: what :func:`encode` makes and a read gets back. A NamedTuple
    so callers can unpack it positionally."""

    typ: str
    """The serde's type, prefixed with ``FULL_PREFIX`` for a compressed full copy or
    ``PATCH_PREFIX`` for a patch."""
    blob: bytes
    base_version: str | None
    """The version of the full copy a patch applies to; None for anything else."""


def encode(
    typ: str,
    raw: bytes,
    base: Base | None,
    version: str,
    *,
    config: PatchConfig,
) -> Encoded:
    """How to store the serde's ``(typ, raw)`` at ``version``. The first that applies:

    1. under ``config.min_compress_bytes``: ``(typ, raw)`` as is, as upstream stores it;
    2. a patch against ``base``, when a base is given and passes the checks below. The patch
       is at most ``config.patch_fraction`` of the base's stored size, and what the patches
       on the base are counted to repeat is no more than that size (:class:`Repeats`);
    3. a full copy compressed at ``config.compression_level``, when that is smaller than
       ``raw``;
    4. ``(typ, raw)`` as is.
    """
    if len(raw) < config.min_compress_bytes:
        return Encoded(typ, raw, None)
    if (
        base is not None
        and len(raw) >= config.min_patch_bytes
        # a version patched against itself would be a row whose base is the row
        and base.version != version
        # A value far smaller than its base (a summary, a trimmed window) patches to
        # almost nothing, but every read of it would decode the whole base, and the base
        # would stay stored.
        and base.raw_len <= max_base_len(len(raw), config.patch_fraction)
    ):
        patch = make_patch(base, raw)
        if (
            patch is not None
            and len(patch) <= config.patch_fraction * base.stored_len
            and base.repeats.plus(len(patch)).total <= base.stored_len
        ):
            return Encoded(PATCH_PREFIX + typ, patch, base.version)
    full = compress(raw, config.compression_level)
    # an encrypting serde's output does not compress; upstream's form is then smaller
    if len(full) < len(raw):
        return Encoded(FULL_PREFIX + typ, full, None)
    return Encoded(typ, raw, None)


class Repeats(NamedTuple):
    """How many bytes the patches on one base store again (ADR-0090).

    A patch on a value that grows holds all that was added since the base, so it repeats the
    patches before it. The first patch holds one step's change; what a later one is larger by
    counts as repeated. After a patch no larger than the first the count starts again: the
    value is as near to the base as it was then, so a new base would mostly save nothing.
    """

    first: int = 0
    """The size of the first patch; 0 before it."""
    total: int = 0

    def plus(self, patch_len: int) -> Repeats:
        """The count with one more patch, of ``patch_len`` bytes."""
        if not self.first:
            return Repeats(patch_len)
        if patch_len <= self.first:
            return Repeats(self.first)
        return Repeats(self.first, self.total + patch_len - self.first)


_NO_REPEATS: Final = Repeats()

#: A text stored as a value of its own: its version and its `hash`, which tells it from one
#: a caller changed without giving it a new version.
TextId = tuple[str, int]


#: A text, number or boolean that is stored encrypted: its version, its type and its `hash`.
ScalarId = tuple[str, type, int]

#: The checkpoints whose encrypted scalars a saver remembers: a few hundred bytes for each. One
#: that is forgotten costs the next put on it a read.
_SCALARS_HELD: Final = 4096


def is_scalar(value: object) -> TypeGuard[str | float]:
    """Whether ``value`` is a text, number or boolean, as JSON gives one back."""
    return type(value) in {str, int, float, bool}


def scalar_id(version: str, value: str | float) -> ScalarId:
    """``True``, ``1`` and ``1.0`` are equal and have one `hash`, so the type counts too. So
    have ``-1`` and ``-2``, but not their texts."""
    return version, type(value), hash(value if isinstance(value, str) else repr(value))


@dataclass(frozen=True, slots=True)
class Base:
    """A full copy the writer patches against: its version, raw-prefix ``ZstdDict``, serde
    byte count and stored size.

    Holding the ``ZstdDict`` directly avoids copying the base bytes into a new dictionary
    on every patched ``aput`` while keeping resident size at 1x ``raw_len``.
    """

    version: str
    prefix: zstd.ZstdDict
    raw_len: int
    stored_len: int
    """The length of the stored blob, compressed or not."""
    xid: str | None = None
    """The `xmin` of the stored row: the transaction that wrote it. Another process can
    store another row under the same version, but that one has another `xmin`. None until the
    row is stored, and the database accepts no patch on such a base (ADR-0080)."""
    repeats: Repeats = _NO_REPEATS
    """Of the patches this saver has stored on it since it holds the base."""
    text: TextId | None = None
    """The channel's latest text the saver knows to be stored as a value of its own, this
    copy or a patch on it (ADR-0096)."""

    @classmethod
    def from_raw(
        cls, version: str, raw: bytes, stored_len: int, xid: str | None = None
    ) -> Base:
        """Build a :class:`Base` from raw serde bytes (call on the codec thread)."""
        return cls(version, zstd.ZstdDict(raw, is_raw=True), len(raw), stored_len, xid)

    def on_new_row(self, raw: bytes, xid: str | None) -> Base | None:
        """This base in the row that replaced its own; None when that holds another value.

        ``compact`` rewrites a row and keeps its value. The base then keeps its
        ``stored_len``, which decides which values become patches on it.
        """
        return replace(self, xid=xid) if raw == self.prefix.dict_content else None


#: A channel of one thread and namespace: ``(thread_id, checkpoint_ns, channel)``.
ChannelKey = tuple[str, str, str]
#: ``(thread_id, checkpoint_ns, checkpoint_id)``
CheckpointKey = tuple[str, str, str]


class BaseCache:
    """The latest full copy per ``(thread_id, checkpoint_ns, channel)``, bounded by bytes.

    Holds base bytes (via raw-prefix ``ZstdDict``) only, never compressors. ``held`` counts
    the bytes held; when it passes ``bound``, the least recently used bases go first.
    Neither a base larger than ``bound`` (so ``bound`` is a real limit) nor one below
    ``min_base_bytes`` is held at all. Used from the event loop only, which is also the one
    thread that writes the ``hits``, ``misses`` and ``evictions`` counters, so they need no
    lock.

    For an encrypting serializer it also holds, per checkpoint, which texts, numbers and
    booleans are stored (`scalars`, ADR-0100), whatever ``bound`` is.
    """

    def __init__(self, bound: int, *, min_base_bytes: int) -> None:
        if bound < 0:
            msg = f"base_cache_bytes must be non-negative; got {bound!r}"
            raise ValueError(msg)
        self.bound = bound
        self._min_base_bytes = min_base_bytes
        self.held = 0
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self._bases: OrderedDict[ChannelKey, Base] = OrderedDict()
        # O(1) lookup of cached bases per (thread_id, checkpoint_ns) for warm reads.
        self._by_scope: dict[tuple[str, str], dict[str, Base]] = {}
        self._scalars: OrderedDict[CheckpointKey, Mapping[str, ScalarId]] = (
            OrderedDict()
        )

    def get(self, key: ChannelKey) -> Base | None:
        """The base held for ``key``, now the most recently used; None when none is held."""
        base = self._bases.get(key)
        if base is not None:
            self._bases.move_to_end(key)
        return base

    def text(self, key: ChannelKey) -> TextId | None:
        """The text known to be stored for ``key``, if any."""
        base = self._bases.get(key)
        return None if base is None else base.text

    def scope_bases(self, thread_id: str, checkpoint_ns: str) -> dict[str, Base]:
        """Snapshot of cached ``{channel: Base}`` for ``(thread_id, checkpoint_ns)``."""
        scoped = self._by_scope.get((thread_id, checkpoint_ns))
        return dict(scoped) if scoped else {}

    def put(self, key: ChannelKey, base: Base) -> None:
        """Hold ``base`` for ``key``. It replaces the old base even when it is not held."""
        self.drop(key)
        # zstd refuses a prefix under 8 bytes, and a patch on a tiny base is never kept
        if not self._min_base_bytes <= base.raw_len <= self.bound:
            return
        self._bases[key] = base
        self._by_scope.setdefault((key[0], key[1]), {})[key[2]] = base
        self.held += base.raw_len
        while self.held > self.bound:
            old_key, old = self._bases.popitem(last=False)
            self._remove_scope_key(old_key)
            self.held -= old.raw_len
            self.evictions += 1

    def count_patch(
        self,
        key: ChannelKey,
        version: str,
        patch_len: int,
        text: TextId | None = None,
    ) -> None:
        """Count a stored patch on the base held for ``key``, if that is ``version``.
        ``text`` is the value it stores, if a text."""
        base = self._bases.get(key)
        if base is not None and base.version == version:
            repeats = base.repeats.plus(patch_len)
            self._hold(key, replace(base, repeats=repeats, text=text))

    def note_text(self, key: ChannelKey, version: str, text: TextId | None) -> None:
        """Note the text stored on the base held for ``key``, if that is ``version``."""
        base = self._bases.get(key)
        if base is not None and base.version == version:
            self._hold(key, replace(base, text=text))

    def scalars(self, key: CheckpointKey) -> Mapping[str, ScalarId] | None:
        """The encrypted scalars known to be stored for a checkpoint's versions, by channel;
        None when that is not known."""
        return self._scalars.get(key)

    def note_scalars(self, key: CheckpointKey, ids: Mapping[str, ScalarId]) -> None:
        """Remember what `scalars` returns for ``key``."""
        self._scalars[key] = ids
        self._scalars.move_to_end(key)
        if len(self._scalars) > _SCALARS_HELD:
            self._scalars.popitem(last=False)

    def _hold(self, key: ChannelKey, base: Base) -> None:
        self._bases[key] = self._by_scope[key[0], key[1]][key[2]] = base

    def drop(self, key: ChannelKey) -> None:
        """Forget the base held for ``key``, if any."""
        old = self._bases.pop(key, None)
        if old is not None:
            self._remove_scope_key(key)
            self.held -= old.raw_len

    def _remove_scope_key(self, key: ChannelKey) -> None:
        scope = (key[0], key[1])
        scoped = self._by_scope.get(scope)
        if scoped is not None:
            scoped.pop(key[2], None)
            if not scoped:
                del self._by_scope[scope]

    def drop_threads(self, thread_ids: AbstractSet[str]) -> None:
        """Forget every base and scalar held for a thread in ``thread_ids``."""
        if not thread_ids:
            return
        for scope in [s for s in self._by_scope if s[0] in thread_ids]:
            for channel in list(self._by_scope[scope]):
                self.drop((*scope, channel))
        for key in [k for k in self._scalars if k[0] in thread_ids]:
            del self._scalars[key]

    def clear(self) -> None:
        """Forget every base, and every scalar."""
        self._scalars.clear()
        self._bases.clear()
        self._by_scope.clear()
        self.held = 0
