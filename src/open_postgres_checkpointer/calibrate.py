"""``calibrate``: recommend ``PatchConfig`` and ``base_cache_bytes`` from a Postgres corpus.

Reads a bounded sample of threads from an existing ``langgraph-checkpoint-postgres`` or
``open-postgres-checkpointer`` database (strictly read-only — no writes, DDL, or table
locks), decodes any existing ``opc:`` rows back to raw serde bytes, replays each channel's
history through the real zstd compressor and patcher across a grid of thresholds, and
accounts for ``opc_blob_patch`` heap and index overhead in PostgreSQL.

On the command line:

```bash
opc-calibrate [--max-threads N] [--max-bytes N] [--active-threads N] [--json] [CONNINFO]
# or: python -m open_postgres_checkpointer.calibrate [OPTIONS] [CONNINFO]
```
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, Final, Literal, LiteralString, cast

import psycopg
from psycopg import AsyncConnection
from psycopg.rows import dict_row, tuple_row

from open_postgres_checkpointer import _connection, _patch, _sql
from open_postgres_checkpointer._errors import CheckpointerError
from open_postgres_checkpointer._migrations import check_calibrate_schema

if TYPE_CHECKING:
    from collections.abc import Sequence, Set

    from psycopg.rows import DictRow

DEFAULT_MAX_THREADS: Final = 100
"""Default cap on distinct threads sampled when ``thread_ids`` is not given."""
DEFAULT_MAX_BYTES: Final = 128 * 1024 * 1024
"""Default cap on decoded raw bytes sampled (128 MiB), spread across the selected
threads (unused budget from smaller threads is redistributed to earlier and later cut
threads, so a corpus fitting under the cap is read whole regardless of thread order).
When a thread is cut by its share, its blobs and pending writes are trimmed to their
common checkpoint prefix."""
DEFAULT_ACTIVE_THREADS: Final = 64
"""Default expected hot/concurrent threads per saver process, used to size
``base_cache_bytes``."""

#: Candidate thresholds evaluated during calibration.
MIN_COMPRESS_CANDIDATES: Final[tuple[int, ...]] = (
    64,
    128,
    256,
    512,
    1024,
    2048,
    4096,
)
MIN_PATCH_CANDIDATES: Final[tuple[int, ...]] = (
    256,
    512,
    1024,
    2048,
    4096,
    8192,
    16384,
)
PATCH_FRACTION_CANDIDATES: Final[tuple[float, ...]] = (0.15, 0.25, 0.35, 0.50)

#: The largest base the simulation considers (the saver's own bound is ``max_base_len``);
#: conservative, so the simulation can only under-count patches.
_MAX_PATCHABLE_BASE_BYTES: Final = _patch.WINDOW // 2
#: Clean MiB tiers for ``recommended_base_cache_bytes`` (16 MiB .. 1 GiB).
_CACHE_TIERS_MIB: Final[tuple[int, ...]] = (16, 32, 64, 128, 256, 512, 1024)
_MIB: Final = 1024 * 1024
#: A sampled value stored in more bytes than this is fetched on its own, once the byte cap
#: has room for it, not along with its batch.
_INLINE_VALUE_BYTES: Final = 64 * 1024
#: Channels the text report lists; ``--json`` lists every one.
_BREAKDOWN_TOP: Final = 10

#: Prebuilt candidate grid: every valid (min_compress_bytes, min_patch_bytes, patch_fraction).
_GRID: Final[tuple[_patch.PatchConfig, ...]] = tuple(
    _patch.PatchConfig(mc, mp, pf)
    for mc in MIN_COMPRESS_CANDIDATES
    for mp in MIN_PATCH_CANDIDATES
    if mp >= mc
    for pf in PATCH_FRACTION_CANDIDATES
)
#: Ordered band upper boundaries for compression break-even analysis.
_BAND_BOUNDS: Final[tuple[int, ...]] = (0, *MIN_COMPRESS_CANDIDATES)


def _varlena(text: str) -> int:
    """PostgreSQL varlena storage bytes for a non-null ``text`` value."""
    n = len(text.encode("utf-8"))
    return (1 + n) if n <= 126 else (4 + n)


def _align8(n: int) -> int:
    """Round ``n`` up to PostgreSQL's 8-byte ``MAXIMUM_ALIGNOF`` boundary."""
    return (n + 7) & ~7


def _estimate_side_row_bytes(
    thread_id: str,
    checkpoint_ns: str,
    channel: str,
    version: str,
    base_version: str,
) -> int:
    """Estimated PostgreSQL disk bytes for one ``opc_blob_patch`` row plus its two B-tree
    index entries (``opc_blob_patch_pkey`` and ``opc_blob_patch_base`` at 90% fillfactor)."""
    t = _varlena(thread_id)
    ns = _varlena(checkpoint_ns)
    ch = _varlena(channel)
    ver = _varlena(version)
    base = _varlena(base_version)
    # 24-byte HeapTupleHeaderData + 5 NOT NULL text columns + 4-byte line pointer.
    heap = _align8(24 + t + ns + ch + ver + base) + 4
    # 8-byte IndexTupleData + 4 key columns + 4-byte line pointer, scaled by ~1/0.9 fillfactor.
    pk_idx = (_align8(8 + t + ns + ch + ver) + 4) * 10 // 9
    base_idx = (_align8(8 + t + ns + ch + base) + 4) * 10 // 9
    return heap + pk_idx + base_idx


def _percentile(values: Sequence[int], pct: float) -> int:
    """Nearest-rank percentile of a non-empty or empty sequence of byte counts."""
    if not values:
        return 0
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def _format_bytes(n: int) -> str:
    """Compact human-readable byte formatting."""
    if n < 1024:
        return f"{n} B"
    value = float(n)
    for unit in ("KiB", "MiB"):
        value /= 1024.0
        if value < 1024.0:
            return f"{value:.2f} {unit}" if value < 10.0 else f"{value:.1f} {unit}"
    value /= 1024.0
    return f"{value:.2f} GiB" if value < 10.0 else f"{value:.1f} GiB"


def _breakdown_lines(groups: Sequence[ChannelBytes]) -> list[str]:
    """Text lines for the per-namespace totals and the top channels by stored bytes."""
    if not groups:
        return []
    raw_total = sum(g.raw_bytes for g in groups) or 1
    stored_total = sum(g.stored_bytes for g in groups) or 1
    lines = [
        "",
        "Bytes by namespace (stored = projected under the recommended config):",
    ]
    for ns in ("root", "subgraph"):
        raw = sum(g.raw_bytes for g in groups if g.namespace == ns)
        stored = sum(g.stored_bytes for g in groups if g.namespace == ns)
        lines.append(
            f"  {ns:<9} raw {_format_bytes(raw):>10} ({raw / raw_total:6.1%}), "
            + f"stored {_format_bytes(stored):>10} ({stored / stored_total:6.1%})"
        )
    lines.append(f"Top {min(len(groups), _BREAKDOWN_TOP)} channels by stored bytes:")
    lines.extend(
        f"  {g.table:<6} {g.namespace:<8} {g.channel:<24} {g.rows:>7} rows "
        + f"raw {_format_bytes(g.raw_bytes):>10}, stored {_format_bytes(g.stored_bytes):>10}"
        for g in groups[:_BREAKDOWN_TOP]
    )
    if len(groups) > _BREAKDOWN_TOP:
        lines.append(f"  (+{len(groups) - _BREAKDOWN_TOP} more in --json)")
    return lines


@dataclass(frozen=True, slots=True)
class StorageEstimate:
    """Projected PostgreSQL storage for the sampled corpus under one ``PatchConfig``."""

    config: _patch.PatchConfig
    blob_bytes: int
    """Projected bytes in ``checkpoint_blobs`` (blob payloads plus ``opc:`` type-tag delta)."""
    side_row_bytes: int
    """Estimated heap and B-tree index bytes in ``opc_blob_patch`` for patched rows."""
    write_bytes: int
    """Projected bytes in ``checkpoint_writes`` (payloads plus ``opc:zstd:`` type-tag delta)."""
    plain_blobs: int
    """Blobs stored in plain upstream format."""
    compressed_blobs: int
    """Blobs stored as zstd-compressed full copies (``opc:zstd:``)."""
    patched_blobs: int
    """Blobs stored as zstd patches (``opc:zstd-patch:``)."""
    plain_writes: int
    """Pending writes stored in plain upstream format."""
    compressed_writes: int
    """Pending writes stored as zstd-compressed values (``opc:zstd:``)."""

    @property
    def total_bytes(self) -> int:
        """Total projected bytes across blobs, patch side rows/indexes, and pending writes."""
        return self.blob_bytes + self.side_row_bytes + self.write_bytes

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        return {"total_bytes": self.total_bytes, **asdict(self)}


@dataclass(frozen=True, slots=True)
class ChannelBytes:
    """Sampled bytes of one channel in one table and namespace kind."""

    table: Literal["blobs", "writes"]
    """``"blobs"`` for ``checkpoint_blobs`` rows, ``"writes"`` for ``checkpoint_writes`` rows."""
    namespace: Literal["root", "subgraph"]
    """``"root"`` for the empty ``checkpoint_ns``, ``"subgraph"`` for any other."""
    channel: str
    """The channel name."""
    rows: int
    """Sampled rows of this channel."""
    raw_bytes: int
    """Decoded serde bytes of those rows (what upstream's saver stores)."""
    stored_bytes: int
    """Projected stored bytes under ``recommended_config``, including ``opc_blob_patch``
    side rows of its patches."""


@dataclass(frozen=True, slots=True)
class CorpusStats:
    """Summary of the sampled PostgreSQL corpus analyzed by ``calibrate``."""

    source_format: Literal["upstream", "opc"]
    """Whether the database had ``opc_blob_patch`` (``"opc"``) or only upstream tables."""
    threads_sampled: int
    """Number of threads analyzed."""
    has_more_threads: bool
    """Whether additional threads existed beyond ``max_threads``."""
    checkpoints_sampled: int
    """Number of checkpoint rows read across sampled threads."""
    blobs_sampled: int
    """Number of non-empty blob rows analyzed."""
    writes_sampled: int
    """Number of pending write rows analyzed."""
    raw_blob_bytes: int
    """Total decoded serde bytes across sampled blobs."""
    raw_write_bytes: int
    """Total decoded serde bytes across sampled pending writes."""
    truncated_by_bytes: bool
    """Whether ``max_bytes`` cut one or more sampled threads or left selected threads
    unread."""
    p50_blob_bytes: int
    """Median decoded blob size in bytes."""
    p95_blob_bytes: int
    """95th-percentile decoded blob size in bytes."""
    max_blob_bytes: int
    """Largest decoded blob size in bytes."""
    p95_thread_base_bytes: int
    """95th percentile over threads (under the recommended config) of the bases one thread
    holds at once: the root namespace's, plus the largest total over subgraph namespaces
    active at the same time, each from its first checkpoint to its last."""
    max_single_base_bytes: int
    """Largest single patchable base encountered (at most 128 MiB)."""
    oversized_blobs: int
    """Blobs larger than 128 MiB, which calibration never uses as a patch base."""
    blobs_truncated_by_bytes: bool = False
    """Whether ``max_bytes`` left blob rows of a sampled thread unread."""
    writes_truncated_by_bytes: bool = False
    """Whether ``max_bytes`` left pending-write rows of a sampled thread unread."""
    threads_skipped_by_bytes: int = 0
    """Selected threads left unread because ``max_bytes`` was spent."""
    channel_bytes: tuple[ChannelBytes, ...] = ()
    """Sampled bytes per table, namespace kind and channel, largest ``stored_bytes``
    first; ``stored_bytes`` sums to ``recommended_estimate.total_bytes``."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-friendly dictionary."""
        return asdict(self)


@dataclass(frozen=True, slots=True)
class CalibrationReport:
    """Calibration results and recommended saver settings for a PostgreSQL corpus."""

    recommended_config: _patch.PatchConfig
    """Recommended [`PatchConfig`][open_postgres_checkpointer.PatchConfig] for this corpus."""
    recommended_base_cache_bytes: int
    """Recommended ``base_cache_bytes`` per saver process."""
    corpus: CorpusStats
    """Summary statistics of the sampled threads."""
    upstream_bytes: int
    """Total plain bytes upstream's saver stores for the sampled corpus."""
    default_estimate: StorageEstimate
    """Projected storage under ``DEFAULT_PATCH_CONFIG``."""
    recommended_estimate: StorageEstimate
    """Projected storage under ``recommended_config``."""
    candidates: tuple[StorageEstimate, ...]
    """Evaluated configurations at the selected ``min_compress_bytes`` (sorted by total bytes)."""
    notes: tuple[str, ...]
    """Explanations and operational caveats derived from the corpus."""

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full calibration report to a JSON-friendly dictionary."""
        return {
            "recommended_config": asdict(self.recommended_config),
            "recommended_base_cache_bytes": self.recommended_base_cache_bytes,
            "upstream_bytes": self.upstream_bytes,
            "default_estimate": self.default_estimate.to_dict(),
            "recommended_estimate": self.recommended_estimate.to_dict(),
            "corpus": self.corpus.to_dict(),
            "candidates": [c.to_dict() for c in self.candidates],
            "notes": list(self.notes),
        }

    def format_text(self) -> str:
        """Render a human-readable calibration summary for terminal display."""
        c = self.corpus
        cfg = self.recommended_config
        rec = self.recommended_estimate
        dfl = self.default_estimate

        def _ratio(est_bytes: int) -> str:
            if self.upstream_bytes == 0 or est_bytes == 0:
                return "n/a"
            return f"{self.upstream_bytes / est_bytes:.2f}x smaller"

        more_suffix = "+" if c.has_more_threads else ""
        cut: list[str] = []
        if c.blobs_truncated_by_bytes:
            cut.append("blobs")
        if c.writes_truncated_by_bytes:
            cut.append("writes")
        if c.threads_skipped_by_bytes:
            cut.append(f"{c.threads_skipped_by_bytes} threads unread")
        detail = f": {', '.join(cut)}" if cut else ""
        trunc_suffix = (
            f" (capped by --max-bytes{detail})" if c.truncated_by_bytes else ""
        )
        sampled_line = (
            f"Sampled corpus:  {c.threads_sampled}{more_suffix} threads, "
            + f"{c.checkpoints_sampled} checkpoints, {c.blobs_sampled} blobs, "
            + f"{c.writes_sampled} writes{trunc_suffix}"
        )
        volume_line = (
            f"Decoded volume:  {_format_bytes(self.upstream_bytes)} "
            + f"(blobs {_format_bytes(c.raw_blob_bytes)}, "
            + f"writes {_format_bytes(c.raw_write_bytes)})"
        )
        sizes_line = (
            f"Blob sizes:      p50={_format_bytes(c.p50_blob_bytes)}, "
            + f"p95={_format_bytes(c.p95_blob_bytes)}, "
            + f"max={_format_bytes(c.max_blob_bytes)}"
        )
        dfl_line = (
            f"  OPC defaults:     {_format_bytes(dfl.total_bytes)} "
            + f"({_ratio(dfl.total_bytes)}) "
            + f"[blobs={_format_bytes(dfl.blob_bytes)}, "
            + f"side_rows={_format_bytes(dfl.side_row_bytes)}, "
            + f"writes={_format_bytes(dfl.write_bytes)}; "
            + f"patched={dfl.patched_blobs}, full={dfl.compressed_blobs}, "
            + f"plain={dfl.plain_blobs}]"
        )
        rec_line = (
            f"  OPC recommended:  {_format_bytes(rec.total_bytes)} "
            + f"({_ratio(rec.total_bytes)}) "
            + f"[blobs={_format_bytes(rec.blob_bytes)}, "
            + f"side_rows={_format_bytes(rec.side_row_bytes)}, "
            + f"writes={_format_bytes(rec.write_bytes)}; "
            + f"patched={rec.patched_blobs}, full={rec.compressed_blobs}, "
            + f"plain={rec.plain_blobs}]"
        )
        cache_line = (
            f"  base_cache_bytes = {self.recommended_base_cache_bytes}  "
            + f"# {_format_bytes(self.recommended_base_cache_bytes)}"
        )
        lines = [
            "Open Postgres Checkpointer — Calibration Report",
            "=" * 47,
            f"Source format:   {c.source_format}",
            sampled_line,
            volume_line,
            sizes_line,
            *_breakdown_lines(c.channel_bytes),
            "",
            "Projected storage (sampled corpus):",
            f"  Upstream (plain): {_format_bytes(self.upstream_bytes)}",
            dfl_line,
            rec_line,
            "",
            "Recommended configuration:",
            "  from open_postgres_checkpointer import AsyncOpenPostgresCheckpointer, PatchConfig",
            "  patch_config = PatchConfig(",
            f"      min_compress_bytes={cfg.min_compress_bytes},",
            f"      min_patch_bytes={cfg.min_patch_bytes},",
            f"      patch_fraction={cfg.patch_fraction},",
            "  )",
            cache_line,
        ]
        if self.notes:
            lines.append("")
            lines.append("Notes:")
            lines.extend(f"  - {note}" for note in self.notes)
        return "\n".join(lines)


@dataclass(slots=True)
class _BandStats:
    """Compression statistics for raw values inside one size band ``[lo, hi)``."""

    count: int = 0
    raw_bytes: int = 0
    net_saved_bytes: int = 0


#: A ``ChannelBytes`` key: table, namespace kind, channel.
_GroupKey = tuple[Literal["blobs", "writes"], Literal["root", "subgraph"], str]


@dataclass(slots=True)
class _ConfigAcc:
    """Mutable byte and row accumulators for one ``PatchConfig`` across streamed threads."""

    blob_bytes: int = 0
    side_row_bytes: int = 0
    plain_blobs: int = 0
    compressed_blobs: int = 0
    patched_blobs: int = 0
    max_single_base_bytes: int = 0
    thread_base_bytes: list[int] = field(default_factory=list)
    group_bytes: Counter[_GroupKey] = field(default_factory=Counter[_GroupKey])


@dataclass(slots=True)
class _WriteAcc:
    """Mutable pending-write accumulators for one ``min_compress_bytes`` threshold."""

    write_bytes: int = 0
    plain_writes: int = 0
    compressed_writes: int = 0
    group_bytes: Counter[_GroupKey] = field(default_factory=Counter[_GroupKey])


def _namespace_kind(checkpoint_ns: str) -> Literal["root", "subgraph"]:
    return "root" if checkpoint_ns == "" else "subgraph"


def _namespace_spans(
    checkpoint_rows: Sequence[Mapping[str, Any]],
) -> dict[str, tuple[str, str]]:
    """The first and last checkpoint id of each namespace; ids are time-ordered."""
    spans: dict[str, tuple[str, str]] = {}
    for cp in checkpoint_rows:
        ns, cp_id = str(cp["checkpoint_ns"]), str(cp["checkpoint_id"])
        first, last = spans.get(ns, (cp_id, cp_id))
        spans[ns] = (min(first, cp_id), max(last, cp_id))
    return spans


def _peak_base_bytes(
    held: Mapping[str, int], spans: Mapping[str, tuple[str, str]]
) -> int:
    """The most base bytes one thread needs at once: the root namespace's, plus the
    largest total over subgraph namespaces whose spans overlap.

    A finished subgraph call gets no further put, so calls made one after another do not
    add up. A namespace with no checkpoint to date it always counts.
    """
    always = 0
    changes: list[tuple[str, bool, int]] = []
    for ns, size in held.items():
        span = spans.get(ns)
        if not ns or span is None:
            always += size
        else:
            # False sorts first: a span starting on another's last id overlaps it
            changes += [(span[0], False, size), (span[1], True, -size)]
    peak = running = 0
    for _, _, change in sorted(changes):
        running += change
        peak = max(peak, running)
    return always + peak


def _band_index(raw_len: int) -> int:
    """Index into ``_BAND_BOUNDS`` such that ``_BAND_BOUNDS[i] <= raw_len < _BAND_BOUNDS[i+1]``."""
    idx = 0
    for i, bound in enumerate(_BAND_BOUNDS):
        if raw_len >= bound:
            idx = i
        else:
            break
    return idx


def _select_min_compress_bytes(
    bands: Sequence[_BandStats],
    estimates: Sequence[StorageEstimate],
) -> tuple[int, list[str]]:
    """Choose ``min_compress_bytes`` from per-band net compression economics and full-grid
    patch economics.

    Starts at default ``256`` and moves only when observed data justifies it:
    - lowers below 256 when a lower band saves >= 10% net AND >= 0.5% of total raw bytes;
    - raises above 256 across contiguous observed bands with < 3% net full-copy savings
      (never jumping over unobserved bands), capped at the highest threshold whose best
      achievable total storage (including patching) remains within 1% of any lower
      threshold so individually incompressible but patchable values keep patching.
    """
    notes: list[str] = []
    total_raw = sum(b.raw_bytes for b in bands)
    if total_raw == 0:
        return _patch.MIN_COMPRESS_BYTES, notes

    default_idx = _BAND_BOUNDS.index(_patch.MIN_COMPRESS_BYTES)
    chosen_idx = default_idx

    # Check if lowering below 256 yields substantial savings on small values.
    for idx in range(default_idx - 1, 0, -1):
        band = bands[idx]
        if (
            band.count > 0
            and band.raw_bytes > 0
            and band.net_saved_bytes / band.raw_bytes >= 0.10
            and band.net_saved_bytes / total_raw >= 0.005
        ):
            chosen_idx = idx
        else:
            break

    # Otherwise check if bands at/above 256 fail to compress meaningfully.
    if chosen_idx == default_idx:
        for idx in range(default_idx, len(_BAND_BOUNDS) - 1):
            band = bands[idx]
            if band.count == 0:
                break
            if (
                band.net_saved_bytes <= 0
                or band.net_saved_bytes / band.raw_bytes < 0.03
            ):
                chosen_idx = idx + 1
            else:
                break

    chosen = _BAND_BOUNDS[chosen_idx]

    # Do not raise min_compress_bytes past a threshold that forfeits > 1% of total savings
    # (for example, individually incompressible values that patch well across checkpoints).
    if chosen > _patch.MIN_COMPRESS_BYTES and estimates:
        best_by_mc: dict[int, int] = {}
        for est in estimates:
            mc = est.config.min_compress_bytes
            if mc <= chosen:
                prev = best_by_mc.get(mc)
                if prev is None or est.total_bytes < prev:
                    best_by_mc[mc] = est.total_bytes
        best_overall = min(best_by_mc.values())
        if best_overall > 0 and best_by_mc[chosen] > best_overall * 1.01:
            chosen = max(
                mc for mc, total in best_by_mc.items() if total <= best_overall * 1.01
            )

    top_band = bands[-1]
    if (
        top_band.count > 0
        and top_band.raw_bytes > 0
        and top_band.net_saved_bytes / top_band.raw_bytes < 0.01
        and chosen == MIN_COMPRESS_CANDIDATES[-1]
    ):
        notes.append(
            "Payloads appear incompressible (< 1% zstd reduction even at 4 KiB+), "
            + "typical of encrypted or pre-compressed data; raising min_compress_bytes "
            + "avoids futile compression work."
        )
    elif chosen != _patch.MIN_COMPRESS_BYTES:
        direction = "lowered" if chosen < _patch.MIN_COMPRESS_BYTES else "raised"
        notes.append(
            f"min_compress_bytes {direction} from {_patch.MIN_COMPRESS_BYTES} to {chosen} "
            + "based on measured zstd savings after the 9-byte opc:zstd: tag overhead."
        )
    return chosen, notes


def _select_patch_config(
    estimates: Sequence[StorageEstimate],
    chosen_mc: int,
) -> tuple[StorageEstimate, list[str]]:
    """Choose the best ``(min_patch_bytes, patch_fraction)`` at ``chosen_mc``.

    Keeps the baseline ``(max(1024, chosen_mc), 0.25)`` whenever it is within 1% of the
    minimum projected total bytes; otherwise picks the near-optimal candidate with the
    smallest deviation from defaults.
    """
    notes: list[str] = []
    filtered = [e for e in estimates if e.config.min_compress_bytes == chosen_mc]
    baseline_mp = max(_patch.MIN_PATCH_BYTES, chosen_mc)
    baseline_pf = _patch.PATCH_FRACTION
    baseline = next(
        e
        for e in filtered
        if e.config.min_patch_bytes == baseline_mp
        and e.config.patch_fraction == baseline_pf
    )
    best_bytes = min(e.total_bytes for e in filtered)
    if best_bytes == 0:
        return baseline, notes

    near_opt = [e for e in filtered if e.total_bytes <= best_bytes * 1.01]
    if baseline in near_opt:
        return baseline, notes

    chosen = min(
        near_opt,
        key=lambda e: (
            abs(e.config.patch_fraction - baseline_pf),
            e.config.patch_fraction,
            abs(e.config.min_patch_bytes - baseline_mp),
            -e.config.min_patch_bytes,
            e.total_bytes,
        ),
    )
    if chosen.config.min_patch_bytes != baseline_mp:
        direction = (
            "raised" if chosen.config.min_patch_bytes > baseline_mp else "lowered"
        )
        notes.append(
            f"min_patch_bytes {direction} from {baseline_mp} to "
            + f"{chosen.config.min_patch_bytes} after accounting for opc_blob_patch "
            + "heap and index overhead."
        )
    if chosen.config.patch_fraction != baseline_pf:
        notes.append(
            f"patch_fraction adjusted from {baseline_pf} to "
            + f"{chosen.config.patch_fraction}, reducing projected storage from "
            + f"{_format_bytes(baseline.total_bytes)} to {_format_bytes(chosen.total_bytes)}."
        )
    return chosen, notes


def _select_base_cache_bytes(
    *,
    p95_thread_base_bytes: int,
    max_single_base_bytes: int,
    active_threads: int,
    oversized_blobs: int,
) -> tuple[int, list[str]]:
    """Size ``base_cache_bytes`` to fit both the largest patchable base and ``active_threads``
    hot threads' p95 base working set."""
    notes: list[str] = []
    working_set = active_threads * p95_thread_base_bytes
    target = max(working_set, max_single_base_bytes)
    if target == 0:
        recommended = _patch.DEFAULT_BASE_CACHE_BYTES
    else:
        recommended = 0
        for tier_mib in _CACHE_TIERS_MIB:
            tier_bytes = tier_mib * _MIB
            if tier_bytes >= target:
                recommended = tier_bytes
                break
        if recommended == 0:
            step = 128 * _MIB
            recommended = ((target + step - 1) // step) * step

    if recommended > _patch.DEFAULT_BASE_CACHE_BYTES:
        notes.append(
            f"base_cache_bytes raised to {_format_bytes(recommended)} "
            + f"(p95 thread base {_format_bytes(p95_thread_base_bytes)} x "
            + f"{active_threads} active threads = {_format_bytes(working_set)}; "
            + f"largest patchable base {_format_bytes(max_single_base_bytes)}). "
            + "Consider setting MALLOC_MMAP_THRESHOLD_=131072 to keep glibc RSS tight."
        )
    elif target > 0 and recommended < _patch.DEFAULT_BASE_CACHE_BYTES:
        notes.append(
            f"base_cache_bytes can be tightened to {_format_bytes(recommended)} for "
            + f"{active_threads} active threads (p95 thread base "
            + f"{_format_bytes(p95_thread_base_bytes)}); the 64 MiB default is also fine "
            + "since BaseCache allocates lazily."
        )
    if oversized_blobs > 0:
        notes.append(
            f"{oversized_blobs} blob(s) exceed 128 MiB (half of zstd's 256 MiB window): "
            + "each can only be patched against a smaller base, and calibration never "
            + "uses one as a base, so base_cache_bytes is not sized for them."
        )
    return recommended, notes


class _Calibrator:
    """Streaming corpus simulator that evaluates the full candidate grid one thread at a time."""

    def __init__(self, *, active_threads: int) -> None:
        self._active_threads = active_threads
        self._bands = [_BandStats() for _ in _BAND_BOUNDS]
        self._write_acc: dict[int, _WriteAcc] = {
            mc: _WriteAcc() for mc in MIN_COMPRESS_CANDIDATES
        }
        self._cfg_acc: dict[_patch.PatchConfig, _ConfigAcc] = {
            cfg: _ConfigAcc() for cfg in _GRID
        }
        self.threads_sampled = 0
        self.checkpoints_sampled = 0
        self.blobs_sampled = 0
        self.writes_sampled = 0
        self.raw_blob_bytes = 0
        self.raw_write_bytes = 0
        self.oversized_blobs = 0
        self._blob_sizes: list[int] = []
        self._group_rows: Counter[_GroupKey] = Counter()
        self._group_raw_bytes: Counter[_GroupKey] = Counter()

    def _record_group(self, key: _GroupKey, raw_len: int) -> None:
        self._group_rows[key] += 1
        self._group_raw_bytes[key] += raw_len

    def _record_band(self, raw_len: int, comp_len: int) -> None:
        band = self._bands[_band_index(raw_len)]
        band.count += 1
        band.raw_bytes += raw_len
        if comp_len < raw_len:
            band.net_saved_bytes += raw_len - (comp_len + len(_patch.FULL_PREFIX))

    def process_thread(
        self,
        thread_id: str,
        checkpoint_rows: Sequence[Mapping[str, Any]],
        blob_rows: Sequence[Mapping[str, Any]],
        write_rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Decode and simulate one thread, returning its decoded raw bytes."""
        if not checkpoint_rows and not blob_rows and not write_rows:
            return 0
        self.threads_sampled += 1
        self.checkpoints_sampled += len(checkpoint_rows)
        thread_raw_bytes = 0

        # 1. Decode pending writes and accumulate write totals for each min_compress_bytes.
        for r in write_rows:
            where = (
                f"pending write (thread_id={thread_id!r}, "
                f"checkpoint_ns={r['checkpoint_ns']!r}, "
                f"checkpoint_id={r['checkpoint_id']!r}, "
                f"task_id={r['task_id']!r}, idx={r['idx']!r})"
            )
            _, raw = _patch.decode(r["type"], r["blob"], None, where)
            raw_len = len(raw)
            thread_raw_bytes += raw_len
            self.writes_sampled += 1
            self.raw_write_bytes += raw_len
            comp_len = (
                len(_patch.compress(raw))
                if raw_len >= MIN_COMPRESS_CANDIDATES[0]
                else raw_len
            )
            self._record_band(raw_len, comp_len)
            write_group: _GroupKey = (
                "writes",
                _namespace_kind(r["checkpoint_ns"]),
                str(r["channel"]),
            )
            self._record_group(write_group, raw_len)
            for mc, wacc in self._write_acc.items():
                if raw_len >= mc and comp_len < raw_len:
                    write_len = comp_len + len(_patch.FULL_PREFIX)
                    wacc.compressed_writes += 1
                else:
                    write_len = raw_len
                    wacc.plain_writes += 1
                wacc.write_bytes += write_len
                wacc.group_bytes[write_group] += write_len

        # 2. Decode blobs (resolving any existing OPC patches/compressed copies via Stored).
        stored_rows: dict[_patch.Key, _patch.Encoded] = {
            (thread_id, r["checkpoint_ns"], r["channel"], r["version"]): _patch.Encoded(
                r["type"], r["blob"], r["base_version"]
            )
            for r in blob_rows
        }
        stored = _patch.Stored(stored_rows)
        decoded_blobs: dict[tuple[str, str, str], tuple[bytes, int]] = {}
        for key in stored_rows:
            _, raw = stored.raw(key)
            raw_len = len(raw)
            thread_raw_bytes += raw_len
            self.blobs_sampled += 1
            self.raw_blob_bytes += raw_len
            self._blob_sizes.append(raw_len)
            if raw_len > _MAX_PATCHABLE_BASE_BYTES:
                self.oversized_blobs += 1
            comp_len = (
                len(_patch.compress(raw))
                if raw_len >= MIN_COMPRESS_CANDIDATES[0]
                else raw_len
            )
            self._record_band(raw_len, comp_len)
            self._record_group(("blobs", _namespace_kind(key[1]), key[2]), raw_len)
            decoded_blobs[(key[1], key[2], key[3])] = (raw, comp_len)

        # 3. Reconstruct per-(checkpoint_ns, channel) write histories in checkpoint order.
        histories: dict[tuple[str, str], list[tuple[str, bytes, int]]] = {}
        emitted: set[tuple[str, str, str]] = set()
        for cp in checkpoint_rows:
            ns = str(cp["checkpoint_ns"])
            cv = cp["channel_versions"]
            if not isinstance(cv, Mapping):
                continue
            for channel, version_obj in cast("Mapping[Any, Any]", cv).items():
                ver = str(version_obj)
                triple = (ns, str(channel), ver)
                if triple in emitted:
                    continue
                entry = decoded_blobs.get(triple)
                if entry is None:
                    continue
                emitted.add(triple)
                histories.setdefault((ns, str(channel)), []).append(
                    (ver, entry[0], entry[1])
                )
        # Include any blobs not referenced by a checkpoint (e.g. pruned/orphaned rows).
        for (ns, channel, ver), (raw, comp_len) in decoded_blobs.items():
            if (ns, channel, ver) not in emitted:
                histories.setdefault((ns, channel), []).append((ver, raw, comp_len))

        # 4. Replay every channel history across the candidate grid, caching zstd patches.
        thread_active_bases: dict[_patch.PatchConfig, Counter[str]] = {
            cfg: Counter() for cfg in _GRID
        }
        for (ns, channel), steps in histories.items():
            cacheable = not channel.startswith("__")
            prefix_cache: dict[int, _patch.Base] = {}
            patch_cache: dict[tuple[int, int], int | None] = {}
            side_cache: dict[tuple[str, str], int] = {}
            group: _GroupKey = ("blobs", _namespace_kind(ns), channel)

            for cfg in _GRID:
                acc = self._cfg_acc[cfg]
                stored_before = acc.blob_bytes + acc.side_row_bytes
                base_idx: int | None = None
                base_ver = ""
                base_raw_len = 0
                base_stored_len = 0

                for idx, (ver, raw, comp_len) in enumerate(steps):
                    raw_len = len(raw)
                    if raw_len < cfg.min_compress_bytes:
                        acc.blob_bytes += raw_len
                        acc.plain_blobs += 1
                        base_idx = None
                        continue

                    patched = False
                    if (
                        cacheable
                        and base_idx is not None
                        and raw_len >= cfg.min_patch_bytes
                        and base_ver != ver
                        and base_raw_len
                        <= _patch.max_base_len(raw_len, cfg.patch_fraction)
                    ):
                        pair = (base_idx, idx)
                        if pair not in patch_cache:
                            base_obj = prefix_cache.get(base_idx)
                            if base_obj is None:
                                b_ver, b_raw, _ = steps[base_idx]
                                base_obj = _patch.Base.from_raw(
                                    b_ver, b_raw, base_stored_len
                                )
                                prefix_cache[base_idx] = base_obj
                            patch_bytes = _patch.make_patch(base_obj, raw)
                            patch_cache[pair] = (
                                None if patch_bytes is None else len(patch_bytes)
                            )
                        patch_len = patch_cache[pair]
                        if (
                            patch_len is not None
                            and patch_len <= cfg.patch_fraction * base_stored_len
                        ):
                            side_key = (ver, base_ver)
                            if side_key not in side_cache:
                                side_cache[side_key] = _estimate_side_row_bytes(
                                    thread_id, ns, channel, ver, base_ver
                                )
                            acc.blob_bytes += patch_len + len(_patch.PATCH_PREFIX)
                            acc.side_row_bytes += side_cache[side_key]
                            acc.patched_blobs += 1
                            patched = True

                    if patched:
                        continue

                    if comp_len < raw_len:
                        stored_len = comp_len
                        acc.blob_bytes += comp_len + len(_patch.FULL_PREFIX)
                        acc.compressed_blobs += 1
                    else:
                        stored_len = raw_len
                        acc.blob_bytes += raw_len
                        acc.plain_blobs += 1

                    if (
                        cacheable
                        and cfg.min_base_bytes <= raw_len <= _MAX_PATCHABLE_BASE_BYTES
                    ):
                        base_idx = idx
                        base_ver = ver
                        base_raw_len = raw_len
                        base_stored_len = stored_len
                        if raw_len > acc.max_single_base_bytes:
                            acc.max_single_base_bytes = raw_len
                    else:
                        base_idx = None

                acc.group_bytes[group] += (
                    acc.blob_bytes + acc.side_row_bytes - stored_before
                )
                if base_idx is not None:
                    thread_active_bases[cfg][ns] += base_raw_len

        spans = _namespace_spans(checkpoint_rows)
        for cfg, held in thread_active_bases.items():
            self._cfg_acc[cfg].thread_base_bytes.append(_peak_base_bytes(held, spans))

        return thread_raw_bytes

    def build_report(
        self,
        *,
        source_format: Literal["upstream", "opc"],
        has_more_threads: bool,
        truncated_by_bytes: bool,
        blobs_truncated_by_bytes: bool = False,
        writes_truncated_by_bytes: bool = False,
        threads_skipped_by_bytes: int = 0,
    ) -> CalibrationReport:
        """Assemble the final ``CalibrationReport`` from accumulated statistics."""
        estimates: dict[_patch.PatchConfig, StorageEstimate] = {}
        for cfg, acc in self._cfg_acc.items():
            wacc = self._write_acc[cfg.min_compress_bytes]
            estimates[cfg] = StorageEstimate(
                config=cfg,
                blob_bytes=acc.blob_bytes,
                side_row_bytes=acc.side_row_bytes,
                write_bytes=wacc.write_bytes,
                plain_blobs=acc.plain_blobs,
                compressed_blobs=acc.compressed_blobs,
                patched_blobs=acc.patched_blobs,
                plain_writes=wacc.plain_writes,
                compressed_writes=wacc.compressed_writes,
            )

        upstream_bytes = self.raw_blob_bytes + self.raw_write_bytes
        notes: list[str] = []
        if self.blobs_sampled == 0 and self.writes_sampled == 0:
            chosen_est = estimates[_patch.DEFAULT_PATCH_CONFIG]
            notes.append(
                "No stored blobs or pending writes were found in the sampled threads; "
                + "keeping default settings."
            )
        else:
            all_estimates = list(estimates.values())
            chosen_mc, mc_notes = _select_min_compress_bytes(self._bands, all_estimates)
            notes.extend(mc_notes)
            chosen_est, patch_notes = _select_patch_config(all_estimates, chosen_mc)
            notes.extend(patch_notes)

        rec_cfg = chosen_est.config
        rec_acc = self._cfg_acc[rec_cfg]
        p95_thread_base = _percentile(rec_acc.thread_base_bytes, 95.0)
        max_single_base = rec_acc.max_single_base_bytes
        recommended_cache, cache_notes = _select_base_cache_bytes(
            p95_thread_base_bytes=p95_thread_base,
            max_single_base_bytes=max_single_base,
            active_threads=self._active_threads,
            oversized_blobs=self.oversized_blobs,
        )
        notes.extend(cache_notes)

        if self.blobs_sampled > 0 and chosen_est.patched_blobs == 0:
            notes.append(
                "No blobs were patched in the sample (threads may have single-step "
                + "histories, small values, or high per-step churn)."
            )

        candidates = tuple(
            sorted(
                (
                    est
                    for est in estimates.values()
                    if est.config.min_compress_bytes == rec_cfg.min_compress_bytes
                ),
                key=lambda e: (
                    e.total_bytes,
                    e.config.min_patch_bytes,
                    e.config.patch_fraction,
                ),
            )
        )

        rec_stored = (
            rec_acc.group_bytes
            + self._write_acc[rec_cfg.min_compress_bytes].group_bytes
        )
        channel_bytes = sorted(
            (
                ChannelBytes(
                    table=key[0],
                    namespace=key[1],
                    channel=key[2],
                    rows=self._group_rows[key],
                    raw_bytes=raw,
                    stored_bytes=rec_stored[key],
                )
                for key, raw in self._group_raw_bytes.items()
            ),
            key=lambda g: (
                -g.stored_bytes,
                -g.raw_bytes,
                g.table,
                g.namespace,
                g.channel,
            ),
        )

        corpus = CorpusStats(
            source_format=source_format,
            threads_sampled=self.threads_sampled,
            has_more_threads=has_more_threads,
            checkpoints_sampled=self.checkpoints_sampled,
            blobs_sampled=self.blobs_sampled,
            writes_sampled=self.writes_sampled,
            raw_blob_bytes=self.raw_blob_bytes,
            raw_write_bytes=self.raw_write_bytes,
            truncated_by_bytes=truncated_by_bytes,
            p50_blob_bytes=_percentile(self._blob_sizes, 50.0),
            p95_blob_bytes=_percentile(self._blob_sizes, 95.0),
            max_blob_bytes=max(self._blob_sizes, default=0),
            p95_thread_base_bytes=p95_thread_base,
            max_single_base_bytes=max_single_base,
            oversized_blobs=self.oversized_blobs,
            blobs_truncated_by_bytes=blobs_truncated_by_bytes,
            writes_truncated_by_bytes=writes_truncated_by_bytes,
            threads_skipped_by_bytes=threads_skipped_by_bytes,
            channel_bytes=tuple(channel_bytes),
        )
        return CalibrationReport(
            recommended_config=rec_cfg,
            recommended_base_cache_bytes=recommended_cache,
            corpus=corpus,
            upstream_bytes=upstream_bytes,
            default_estimate=estimates[_patch.DEFAULT_PATCH_CONFIG],
            recommended_estimate=chosen_est,
            candidates=candidates,
            notes=tuple(notes),
        )


def _row_raw_bytes(row: Mapping[str, Any]) -> int:
    """Decoded payload length of one fetched blob or pending-write row."""
    blob: bytes = row["blob"]
    return (
        _patch.frame_len(blob)
        if row["type"].startswith(_patch.OUR_PREFIX)
        else len(blob)
    )


def _drop_dangling_patches(
    blob_rows: Sequence[Mapping[str, Any]],
) -> list[Mapping[str, Any]]:
    """Drop patches whose base fell past a cut (bases are full copies, so one pass
    suffices)."""
    fetched = {(r["checkpoint_ns"], r["channel"], r["version"]) for r in blob_rows}
    return [
        r
        for r in blob_rows
        if r["base_version"] is None
        or (r["checkpoint_ns"], r["channel"], r["base_version"]) in fetched
    ]


def _align_thread_cut(
    checkpoint_rows: Sequence[Mapping[str, Any]],
    blob_rows: Sequence[Mapping[str, Any]],
    write_rows: Sequence[Mapping[str, Any]],
    *,
    next_blob: Mapping[str, Any] | None,
    next_write: Mapping[str, Any] | None,
    blob_channels: Set[tuple[str, str]],
) -> tuple[Sequence[Mapping[str, Any]], Sequence[Mapping[str, Any]], bool, bool]:
    """Drop dangling patches and trim a cut thread's blobs and writes to their shared
    checkpoint prefix.

    When ``--max-bytes`` cuts one cursor before the end of the thread, the other cursor may
    have read far ahead of it, skewing writes-vs-blobs shares in ``channel_bytes`` and in
    the totals driving ``recommended_config``. Uses ``checkpoint_rows`` (ordered by
    ``checkpoint_ns, checkpoint_id ASC``) and the first unread row peeked by each cursor to
    keep every checkpoint before the first unread row on either side, preserving
    intermediate writes on sparse-blob / ``DeltaChannel`` threads and uncut namespaces.

    ``blob_channels`` holds every ``(checkpoint_ns, channel)`` of the thread stored as a
    non-empty blob; only those can advance the blob cursor. Inline primitive channels in
    ``channel_versions`` (counters, branch markers) are not in it, so they never mark an
    uncut namespace as having unread blobs, while a namespace whose blobs all lie past the
    cut is still trimmed.
    """
    blobs_cut = next_blob is not None
    writes_cut = next_write is not None
    if not (blobs_cut or writes_cut):
        return blob_rows, write_rows, False, False

    blobs: Sequence[Mapping[str, Any]] = (
        _drop_dangling_patches(blob_rows) if blobs_cut else blob_rows
    )
    writes: Sequence[Mapping[str, Any]] = write_rows
    if not checkpoint_rows:
        return blobs, writes, blobs_cut, writes_cut

    first_cp: dict[tuple[str, str, str], str] = {}
    first_unread_blob_cp: dict[str, str] = {}
    blob_cut_key = (
        (next_blob["version"], next_blob["checkpoint_ns"], next_blob["channel"])
        if next_blob is not None
        else None
    )
    for cp in checkpoint_rows:
        ns: str = cp["checkpoint_ns"]
        cp_id: str = cp["checkpoint_id"]
        cv = cp["channel_versions"]
        if not isinstance(cv, Mapping):
            continue
        for channel, version_obj in cast("Mapping[Any, Any]", cv).items():
            ch = str(channel)
            ver = str(version_obj)
            first_cp.setdefault((ns, ch, ver), cp_id)
            if (
                blob_cut_key is not None
                and ns not in first_unread_blob_cp
                and (ns, ch) in blob_channels
                and (ver, ns, ch) >= blob_cut_key
            ):
                first_unread_blob_cp[ns] = cp_id

    if next_write is not None:
        # CALIBRATE_THREAD_WRITES_SQL orders by checkpoint_id ASC. When the cut fell
        # between checkpoints, keep every blob before next_write's checkpoint (preserving
        # sparse-write intermediate checkpoints); when it split one checkpoint, keep that
        # checkpoint's blobs too.
        next_write_cp: str = next_write["checkpoint_id"]
        same_cp = bool(writes) and writes[-1]["checkpoint_id"] == next_write_cp
        kept_blobs = [
            r
            for r in blobs
            if (cp := first_cp.get((r["checkpoint_ns"], r["channel"], r["version"])))
            is None
            or (cp <= next_write_cp if same_cp else cp < next_write_cp)
        ]
        if len(kept_blobs) < len(blobs):
            blobs = _drop_dangling_patches(kept_blobs)
            blobs_cut = True

    if first_unread_blob_cp:
        kept_writes = [
            w
            for w in writes
            if (unread_cp := first_unread_blob_cp.get(w["checkpoint_ns"])) is None
            or w["checkpoint_id"] < unread_cp
        ]
        if len(kept_writes) < len(writes):
            writes = kept_writes
            writes_cut = True

    return blobs, writes, blobs_cut, writes_cut


async def _fetch_rows(
    conn: AsyncConnection[Any],
    query: LiteralString,
    params: Mapping[str, Any],
) -> list[DictRow]:
    async with conn.cursor(binary=True, row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall()


async def _fetch_budgeted_rows(
    conn: AsyncConnection[Any],
    query: LiteralString,
    value_query: LiteralString,
    params: Mapping[str, Any],
    budget: int,
) -> tuple[list[DictRow], int, DictRow | None]:
    """Fetch one thread's blob or pending-write rows until their decoded bytes reach
    ``budget``, returning the rows, their decoded bytes, and the first unread row (``None``
    when the cursor reached the end)."""
    rows: list[DictRow] = []
    total = 0
    # A named (server-side) cursor needs a transaction on this autocommit connection;
    # calls run one after another, so they never hold two cursors of this name at once.
    async with conn.transaction():
        # one snapshot, so a value the cursor left out is still there when asked for
        await conn.execute(_sql.SNAPSHOT_SQL)
        async with (
            conn.cursor(
                name="opc_calibrate_blobs", binary=True, row_factory=dict_row
            ) as cur,
            conn.cursor(binary=True, row_factory=dict_row) as values,
        ):
            await cur.execute(query, {**params, "inline": _INLINE_VALUE_BYTES})
            while batch := await cur.fetchmany(16):
                for i, row in enumerate(batch):
                    if row["blob"] is None:
                        await values.execute(value_query, {**params, **row})
                        value = cast("DictRow", await values.fetchone())
                        row["blob"] = value["blob"]
                    rows.append(row)
                    total += _row_raw_bytes(row)
                    if total >= budget:
                        # the first unread row is used for its key only
                        if i + 1 < len(batch):
                            return rows, total, batch[i + 1]
                        tail = await cur.fetchmany(1)
                        return rows, total, (tail[0] if tail else None)
            return rows, total, None


@dataclass(frozen=True, slots=True)
class _DeferredThread:
    """A thread cut during pass 1, held until unused budget from smaller threads is known."""

    thread_id: str
    checkpoints: list[DictRow]
    blobs: Sequence[Mapping[str, Any]]
    writes: Sequence[Mapping[str, Any]]
    blobs_cut: bool
    writes_cut: bool
    budget: int


async def _fetch_thread_sample(
    conn: AsyncConnection[Any],
    blobs_sql: LiteralString,
    params: Mapping[str, Any],
    checkpoint_rows: Sequence[Mapping[str, Any]],
    budget: int,
) -> tuple[Sequence[Mapping[str, Any]], Sequence[Mapping[str, Any]], bool, bool]:
    """Fetch one thread's pending writes and blobs within ``budget`` and align them to
    their shared checkpoint prefix if either cursor was cut."""
    # Writes first, capped at half of this thread's share, so blobs cannot spend the whole
    # share before any write is read; blobs take the rest, and writes cut at half are read
    # again with whatever the blobs left.
    write_rows, write_bytes, next_write = await _fetch_budgeted_rows(
        conn,
        _sql.CALIBRATE_THREAD_WRITES_SQL,
        _sql.CALIBRATE_WRITE_VALUE_SQL,
        params,
        budget // 2,
    )
    blob_rows, blob_bytes, next_blob = await _fetch_budgeted_rows(
        conn,
        blobs_sql,
        _sql.CALIBRATE_BLOB_VALUE_SQL,
        params,
        budget - write_bytes,
    )
    if (
        next_write is not None
        and next_blob is None
        and budget - blob_bytes > write_bytes
    ):
        write_rows, _, next_write = await _fetch_budgeted_rows(
            conn,
            _sql.CALIBRATE_THREAD_WRITES_SQL,
            _sql.CALIBRATE_WRITE_VALUE_SQL,
            params,
            budget - blob_bytes,
        )
    blob_channels: set[tuple[str, str]] = set()
    if next_blob is not None:
        rows = await _fetch_rows(conn, _sql.CALIBRATE_THREAD_BLOB_CHANNELS_SQL, params)
        blob_channels = {(r["checkpoint_ns"], r["channel"]) for r in rows}
    return _align_thread_cut(
        checkpoint_rows,
        blob_rows,
        write_rows,
        next_blob=next_blob,
        next_write=next_write,
        blob_channels=blob_channels,
    )


async def _sample_threads_by_query(
    conn: AsyncConnection[Any],
    query: str,
    max_threads: int,
) -> tuple[list[str], bool]:
    """Run an operator-supplied read-only SQL query returning one ``thread_id`` column.

    Executes inside ``SET TRANSACTION READ ONLY`` via a server-side cursor so PostgreSQL
    refuses writes/DDL and stops fetching once ``max_threads`` distinct thread IDs have
    been collected.
    """
    seen: dict[str, None] = {}
    has_more = False
    checked_cols = False
    async with conn.transaction():
        await conn.execute("SET TRANSACTION READ ONLY")
        async with conn.cursor(
            name="opc_calibrate_sample", row_factory=tuple_row
        ) as cur:
            # Operator-supplied read-only SELECT; PostgreSQL enforces READ ONLY above.
            await cur.execute(cast("LiteralString", query))
            while True:
                batch = await cur.fetchmany(500)
                if not checked_cols:
                    checked_cols = True
                    if cur.description is None or len(cur.description) != 1:
                        cols = 0 if cur.description is None else len(cur.description)
                        msg = (
                            "thread_query must return exactly 1 column (thread_id); "
                            f"got {cols}"
                        )
                        raise ValueError(msg)
                if not batch:
                    break
                for row in batch:
                    val = row[0]
                    if val is None:
                        continue
                    tid = str(val)
                    if tid not in seen:
                        if len(seen) >= max_threads:
                            has_more = True
                            break
                        seen[tid] = None
                if has_more:
                    break
    return list(seen), has_more


async def calibrate(
    conn_string: str = "",
    *,
    max_threads: int = DEFAULT_MAX_THREADS,
    max_bytes: int = DEFAULT_MAX_BYTES,
    active_threads: int = DEFAULT_ACTIVE_THREADS,
    thread_ids: Sequence[str] | None = None,
    thread_query: str | None = None,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CalibrationReport:
    """Analyze an existing PostgreSQL checkpoint corpus and recommend saver settings.

    Strictly read-only: works on both upstream ``langgraph-checkpoint-postgres`` databases
    (prior to adoption) and already-adopted ``open-postgres-checkpointer`` databases.

    Args:
        conn_string: libpq connection string or URI (default ``""``, using ``PG*``
            environment variables or ``.pgpass``).
        max_threads: Maximum distinct threads to sample when ``thread_ids`` is omitted
            (also caps distinct threads collected from ``thread_query``; default 100).
        max_bytes: Maximum decoded payload bytes to sample across threads (default 128 MiB).
            Spread across the selected threads, with any unused budget from smaller threads
            redistributed to earlier and later cut threads so a corpus fitting under
            ``max_bytes`` is read whole regardless of thread order while keeping memory a
            small multiple of ``max_bytes`` plus the two largest values. Within each
            thread's share, pending writes get at least half and whatever blobs leave
            unused; when a thread is cut, blobs and pending writes are trimmed to their
            common checkpoint prefix.
        active_threads: Expected concurrent/hot threads held in one saver process, used to
            size ``recommended_base_cache_bytes`` (default 64).
        thread_ids: Optional explicit sequence of thread IDs to analyze instead of sampling.
            Mutually exclusive with ``thread_query``.
        thread_query: Optional read-only SQL ``SELECT`` (or ``WITH ... SELECT``) query
            returning a single column of ``thread_id`` values — for example to filter by
            date range, checkpoint metadata/agent, a random subsample, or a join against
            application tables. Executed inside ``SET TRANSACTION READ ONLY`` via a
            server-side cursor, deduplicated, and bounded by ``max_threads``.
            Mutually exclusive with ``thread_ids``.
        conn_kwargs: Extra keyword arguments passed to ``psycopg.AsyncConnection.connect``
            (for example ``{"prepare_threshold": None}`` behind an older PgBouncer).
            ``autocommit=False`` is refused with ``PoolConfigError``.

    Returns:
        A [`CalibrationReport`][open_postgres_checkpointer.calibrate.CalibrationReport]
        with ``recommended_config`` (a [`PatchConfig`][open_postgres_checkpointer.PatchConfig]),
        ``recommended_base_cache_bytes``, corpus statistics, and storage projections.

    Raises:
        TypeError: ``thread_ids`` is a single string instead of a sequence.
        ValueError: ``max_threads``, ``max_bytes``, or ``active_threads`` is less than 1,
            both ``thread_ids`` and ``thread_query`` are passed, or ``thread_query`` is
            empty or does not return exactly one column.
        PoolConfigError: ``conn_kwargs`` sets ``autocommit=False``.
        MigrationError: no LangGraph checkpoint tables exist or the database schema is newer
            than this saver knows.
        PatchError: an existing OPC patch row in the sampled corpus cannot be decoded.
    """
    if isinstance(thread_ids, str):
        msg = "thread_ids must be a sequence of thread IDs, not a str"
        raise TypeError(msg)
    if thread_ids is not None and thread_query is not None:
        msg = "thread_ids and thread_query cannot both be given"
        raise ValueError(msg)
    cleaned_query: str | None = None
    if thread_query is not None:
        cleaned_query = thread_query.strip().rstrip(";").strip()
        if not cleaned_query:
            msg = "thread_query must be a non-empty SQL query"
            raise ValueError(msg)
    if max_threads < 1:
        msg = f"max_threads must be at least 1; got {max_threads!r}"
        raise ValueError(msg)
    if max_bytes < 1:
        msg = f"max_bytes must be at least 1; got {max_bytes!r}"
        raise ValueError(msg)
    if active_threads < 1:
        msg = f"active_threads must be at least 1; got {active_threads!r}"
        raise ValueError(msg)

    merged_conn_kwargs = _connection.merge_conn_kwargs(conn_string, conn_kwargs or {})
    calibrator = _Calibrator(active_threads=active_threads)

    async with await AsyncConnection.connect(conn_string, **merged_conn_kwargs) as conn:
        has_opc = await check_calibrate_schema(conn)
        source_format: Literal["upstream", "opc"] = "opc" if has_opc else "upstream"
        blobs_sql = (
            _sql.CALIBRATE_THREAD_BLOBS_OPC_SQL
            if has_opc
            else _sql.CALIBRATE_THREAD_BLOBS_UPSTREAM_SQL
        )

        has_more_threads = False
        if thread_ids is not None:
            sampled_ids = list(dict.fromkeys(str(t) for t in thread_ids))
        elif cleaned_query is not None:
            sampled_ids, has_more_threads = await _sample_threads_by_query(
                conn, cleaned_query, max_threads
            )
        else:
            rows = await _fetch_rows(
                conn, _sql.CALIBRATE_SAMPLE_THREADS_SQL, {"limit": max_threads + 1}
            )
            if not rows:
                rows = await _fetch_rows(
                    conn,
                    _sql.CALIBRATE_SAMPLE_BLOB_THREADS_SQL,
                    {"limit": max_threads + 1},
                )
            has_more_threads = len(rows) > max_threads
            sampled_ids = [str(r["thread_id"]) for r in rows[:max_threads]]

        sampled_raw_bytes = 0
        pass1_bytes = 0
        truncated_by_bytes = blobs_truncated = writes_truncated = False
        threads_skipped = 0
        deferred: deque[_DeferredThread] = deque()
        for idx, tid in enumerate(sampled_ids):
            params = {"thread_id": tid}
            checkpoint_rows = await _fetch_rows(
                conn, _sql.CALIBRATE_THREAD_CHECKPOINTS_SQL, params
            )
            # Budget against finalized uncut bytes divided by every unresolved thread
            # (deferred + remaining) so later large threads never take budget reserved for
            # earlier deferred threads; pass1_bytes only guards the tiny-cap early break.
            unresolved = len(deferred) + len(sampled_ids) - idx
            thread_budget = max(1, (max_bytes - sampled_raw_bytes) // unresolved)
            (
                aligned_blobs,
                aligned_writes,
                blobs_cut,
                writes_cut,
            ) = await _fetch_thread_sample(
                conn, blobs_sql, params, checkpoint_rows, thread_budget
            )
            if blobs_cut or writes_cut:
                est_bytes = sum(_row_raw_bytes(r) for r in aligned_blobs) + sum(
                    _row_raw_bytes(r) for r in aligned_writes
                )
                deferred.append(
                    _DeferredThread(
                        thread_id=tid,
                        checkpoints=checkpoint_rows,
                        blobs=aligned_blobs,
                        writes=aligned_writes,
                        blobs_cut=blobs_cut,
                        writes_cut=writes_cut,
                        budget=thread_budget,
                    )
                )
                pass1_bytes += est_bytes
            else:
                thread_bytes = await asyncio.to_thread(
                    calibrator.process_thread,
                    tid,
                    checkpoint_rows,
                    aligned_blobs,
                    aligned_writes,
                )
                sampled_raw_bytes += thread_bytes
                pass1_bytes += thread_bytes
            if pass1_bytes >= max_bytes and (
                idx + 1 < len(sampled_ids) or has_more_threads
            ):
                truncated_by_bytes = True
                threads_skipped = len(sampled_ids) - idx - 1
                break

        # Pass 2: water-fill unused budget left by smaller threads across deferred cut
        # threads in rounds until every thread that can fit finishes uncut or no share
        # grows further (0 extra DB queries when all threads are large).
        while deferred and threads_skipped == 0:
            round_budget = (max_bytes - sampled_raw_bytes) // len(deferred)
            if not any(round_budget > item.budget for item in deferred):
                break
            next_deferred: deque[_DeferredThread] = deque()
            progressed = False
            while deferred:
                item = deferred.popleft()
                if round_budget <= item.budget:
                    next_deferred.append(item)
                    continue
                # Release previous round's rows before re-fetching with the larger share.
                tid, checkpoint_rows = item.thread_id, item.checkpoints
                del item
                (
                    aligned_blobs,
                    aligned_writes,
                    blobs_cut,
                    writes_cut,
                ) = await _fetch_thread_sample(
                    conn,
                    blobs_sql,
                    {"thread_id": tid},
                    checkpoint_rows,
                    round_budget,
                )
                if not blobs_cut and not writes_cut:
                    sampled_raw_bytes += await asyncio.to_thread(
                        calibrator.process_thread,
                        tid,
                        checkpoint_rows,
                        aligned_blobs,
                        aligned_writes,
                    )
                    progressed = True
                else:
                    next_deferred.append(
                        _DeferredThread(
                            thread_id=tid,
                            checkpoints=checkpoint_rows,
                            blobs=aligned_blobs,
                            writes=aligned_writes,
                            blobs_cut=blobs_cut,
                            writes_cut=writes_cut,
                            budget=round_budget,
                        )
                    )
            deferred = next_deferred
            if not progressed:
                break

        while deferred:
            item = deferred.popleft()
            blobs_truncated |= item.blobs_cut
            writes_truncated |= item.writes_cut
            truncated_by_bytes |= item.blobs_cut or item.writes_cut
            sampled_raw_bytes += await asyncio.to_thread(
                calibrator.process_thread,
                item.thread_id,
                item.checkpoints,
                item.blobs,
                item.writes,
            )

        if sampled_raw_bytes >= max_bytes and has_more_threads:
            truncated_by_bytes = True

    return calibrator.build_report(
        source_format=source_format,
        has_more_threads=has_more_threads,
        truncated_by_bytes=truncated_by_bytes,
        blobs_truncated_by_bytes=blobs_truncated,
        writes_truncated_by_bytes=writes_truncated,
        threads_skipped_by_bytes=threads_skipped,
    )


def calibrate_sync(
    conn_string: str = "",
    *,
    max_threads: int = DEFAULT_MAX_THREADS,
    max_bytes: int = DEFAULT_MAX_BYTES,
    active_threads: int = DEFAULT_ACTIVE_THREADS,
    thread_ids: Sequence[str] | None = None,
    thread_query: str | None = None,
    conn_kwargs: Mapping[str, Any] | None = None,
) -> CalibrationReport:
    """Synchronous wrapper for [`calibrate`][open_postgres_checkpointer.calibrate.calibrate].

    Runs [`calibrate`][open_postgres_checkpointer.calibrate.calibrate] on a fresh event loop
    built with the selector loop factory psycopg requires on Windows. Call from synchronous
    code with no running event loop; inside an async context, await ``calibrate`` directly.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        msg = (
            "calibrate_sync() cannot be called from a running event loop; "
            + "await calibrate() instead"
        )
        raise RuntimeError(msg)
    with asyncio.Runner(loop_factory=_connection.new_event_loop) as runner:
        return runner.run(
            calibrate(
                conn_string,
                max_threads=max_threads,
                max_bytes=max_bytes,
                active_threads=active_threads,
                thread_ids=thread_ids,
                thread_query=thread_query,
                conn_kwargs=conn_kwargs,
            )
        )


def main(argv: Sequence[str] | None = None) -> None:
    """The command line: ``opc-calibrate`` or ``python -m open_postgres_checkpointer.calibrate``."""
    prog = (
        "python -m open_postgres_checkpointer.calibrate"
        if sys.argv[0].endswith("calibrate.py")
        else None
    )
    parser = argparse.ArgumentParser(
        prog=prog,
        description=(
            "Analyze an existing Postgres LangGraph checkpoint corpus and recommend "
            "PatchConfig and base_cache_bytes settings."
        ),
    )
    parser.add_argument(
        "conninfo",
        nargs="?",
        default="",
        help=(
            "a libpq connection string or URI; omit to use PG* environment variables "
            "or .pgpass (avoids putting credentials in process arguments)"
        ),
    )
    parser.add_argument(
        "--max-threads",
        type=int,
        default=DEFAULT_MAX_THREADS,
        help="maximum distinct threads to sample (default: %(default)s)",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=DEFAULT_MAX_BYTES,
        help=(
            "maximum decoded payload bytes to sample, spread across selected threads "
            "(unused share from smaller threads is redistributed); cut threads trim blobs "
            "and pending writes to their common checkpoint prefix "
            "(default: %(default)s, 128 MiB)"
        ),
    )
    parser.add_argument(
        "--active-threads",
        type=int,
        default=DEFAULT_ACTIVE_THREADS,
        help=(
            "expected concurrent/hot threads per saver process, used to size "
            "base_cache_bytes (default: %(default)s)"
        ),
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--thread-id",
        action="append",
        dest="thread_ids",
        help="analyze specific thread ID(s) instead of sampling (repeatable)",
    )
    selection.add_argument(
        "--thread-query",
        default=None,
        metavar="SQL",
        help=(
            "read-only SQL SELECT returning one thread_id column (e.g. filter by date "
            "range, metadata/agent, random subsample, or join with app tables)"
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="emit the full calibration report as JSON",
    )
    args = parser.parse_args(argv)
    if args.max_threads < 1:
        parser.error("--max-threads must be at least 1")
    if args.max_bytes < 1:
        parser.error("--max-bytes must be at least 1")
    if args.active_threads < 1:
        parser.error("--active-threads must be at least 1")

    try:
        report = calibrate_sync(
            args.conninfo,
            max_threads=args.max_threads,
            max_bytes=args.max_bytes,
            active_threads=args.active_threads,
            thread_ids=args.thread_ids,
            thread_query=args.thread_query,
        )
    except (CheckpointerError, psycopg.Error, ValueError) as e:
        sys.stderr.write(f"calibrate: {e}\n")
        sys.exit(1)
    except KeyboardInterrupt:
        sys.stderr.write("calibrate: interrupted\n")
        sys.exit(130)

    if args.as_json:
        sys.stdout.write(f"{json.dumps(report.to_dict(), indent=2)}\n")
    else:
        sys.stdout.write(f"{report.format_text()}\n")


if __name__ == "__main__":
    main()
