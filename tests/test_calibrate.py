"""Unit tests for calibration simulation, recommendation heuristics, and the CLI."""

from __future__ import annotations

import asyncio
import dataclasses
import io
import json
import random
import sys
from typing import Any

import psycopg
import pytest

from open_postgres_checkpointer import (
    DEFAULT_PATCH_CONFIG,
    PoolConfigError,
    _patch,
)
from open_postgres_checkpointer import calibrate as calibrate_module
from open_postgres_checkpointer.calibrate import (
    DEFAULT_ACTIVE_THREADS,
    DEFAULT_MAX_BYTES,
    DEFAULT_MAX_THREADS,
    CalibrationReport,
    CorpusStats,
    StorageEstimate,
    _Calibrator,
    _estimate_side_row_bytes,
    _select_base_cache_bytes,
    calibrate,
)


def _make_thread(
    thread_id: str,
    channel: str,
    payloads: list[bytes],
    *,
    checkpoint_ns: str = "",
    writes: list[bytes] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    checkpoints: list[dict[str, Any]] = []
    blobs: list[dict[str, Any]] = []
    for step, raw in enumerate(payloads, start=1):
        ver = f"{step:032d}.0.0000000000000000"
        checkpoints.append(
            {
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": f"{step:012d}",
                "channel_versions": {channel: ver},
            }
        )
        blobs.append(
            {
                "checkpoint_ns": checkpoint_ns,
                "channel": channel,
                "version": ver,
                "type": "msgpack",
                "blob": raw,
                "base_version": None,
            }
        )
    write_rows = [
        {
            "checkpoint_ns": checkpoint_ns,
            "checkpoint_id": "000000000001",
            "task_id": "task-1",
            "idx": idx,
            "channel": channel,
            "type": "msgpack",
            "blob": raw,
        }
        for idx, raw in enumerate(writes or ())
    ]
    return checkpoints, blobs, write_rows


_VOCAB = [f"token{i:04d}" for i in range(4000)]


def _chat_payload(turns: int, turn_words: int = 80, seed: int = 0) -> bytes:
    """Deterministic growing chat-like payload with distinct natural-language-like prose per turn."""
    rng = random.Random(seed)
    parts: list[str] = []
    for i in range(turns):
        words = " ".join(rng.choices(_VOCAB, k=turn_words))
        parts.append(f'{{"role":"user","turn":{i},"content":"{words}"}}')
    return ("[" + ",".join(parts) + "]").encode("utf-8")


# ── Side-row estimation and base-cache sizing ───────────────────────────────────────────


def test_side_row_bytes_scales_with_key_lengths() -> None:
    short = _estimate_side_row_bytes(
        "t1", "", "messages", "000000000001", "000000000000"
    )
    typical = _estimate_side_row_bytes(
        "550e8400-e29b-41d4-a716-446655440000",
        "",
        "messages",
        "00000000000000000000000000000002.0.1234567890123456",
        "00000000000000000000000000000001.0.9876543210987654",
    )
    long_ns = _estimate_side_row_bytes(
        "550e8400-e29b-41d4-a716-446655440000",
        "subgraph:" + "a" * 160,  # > 126 bytes exercises 4-byte varlena header
        "messages",
        "00000000000000000000000000000002.0.1234567890123456",
        "00000000000000000000000000000001.0.9876543210987654",
    )
    assert 150 < short < typical < long_ns
    assert 350 <= typical <= 500


def test_base_cache_sizing_tiers_and_notes() -> None:
    mib = 1024 * 1024
    # Empty working set -> default 64 MiB
    size, notes = _select_base_cache_bytes(
        p95_thread_base_bytes=0,
        max_single_base_bytes=0,
        active_threads=64,
        oversized_blobs=0,
    )
    assert size == _patch.DEFAULT_BASE_CACHE_BYTES
    assert not notes

    # Small workload -> tightens to 16 MiB
    size, notes = _select_base_cache_bytes(
        p95_thread_base_bytes=20_000,
        max_single_base_bytes=30_000,
        active_threads=64,
        oversized_blobs=0,
    )
    assert size == 16 * mib
    assert any("tightened" in n for n in notes)

    # Large working set -> raises above 64 MiB with allocator note
    size, notes = _select_base_cache_bytes(
        p95_thread_base_bytes=2 * mib,
        max_single_base_bytes=3 * mib,
        active_threads=64,
        oversized_blobs=2,
    )
    assert size == 128 * mib
    assert any("MALLOC_MMAP_THRESHOLD_" in n for n in notes)
    assert any("2 blob(s) exceed 128 MiB" in n for n in notes)

    # Very large target (> 1 GiB) rounds up to 128 MiB multiple
    size, _ = _select_base_cache_bytes(
        p95_thread_base_bytes=21 * mib,
        max_single_base_bytes=21 * mib,
        active_threads=64,
        oversized_blobs=0,
    )
    assert size == 1408 * mib  # 64 x 21 = 1344, between two multiples


# ── Corpus simulation and recommendation rules ──────────────────────────────────────────


def test_empty_corpus_keeps_defaults_and_renders() -> None:
    cal = _Calibrator(active_threads=64)
    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_config == DEFAULT_PATCH_CONFIG
    assert report.recommended_base_cache_bytes == _patch.DEFAULT_BASE_CACHE_BYTES
    assert report.upstream_bytes == 0
    assert report.default_estimate.total_bytes == 0
    assert any("No stored blobs" in n for n in report.notes)
    text = report.format_text()
    assert "Calibration Report" in text
    assert "n/a" in text
    parsed = json.loads(json.dumps(report.to_dict()))
    assert parsed["recommended_config"]["min_compress_bytes"] == 256
    assert parsed["recommended_config"]["compression_level"] == 3


def test_growing_chat_corpus_achieves_large_savings_and_keeps_defaults() -> None:
    cal = _Calibrator(active_threads=64)
    for t in range(2):
        payloads = [
            _chat_payload(step, turn_words=90, seed=t) for step in range(1, 201)
        ]
        cps, blobs, writes = _make_thread(f"chat-{t}", "messages", payloads)
        cal.process_thread(f"chat-{t}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_estimate.patched_blobs > 100
    assert report.recommended_estimate.total_bytes < report.upstream_bytes * 0.15
    assert report.recommended_config == DEFAULT_PATCH_CONFIG
    assert "PatchConfig(" in report.format_text()


def test_thread_with_no_rows_is_not_counted() -> None:
    payloads = [_chat_payload(step, turn_words=90) for step in range(1, 11)]
    cps, blobs, writes = _make_thread("real", "messages", payloads)

    alone = _Calibrator(active_threads=64)
    alone.process_thread("real", cps, blobs, writes)
    with_missing = _Calibrator(active_threads=64)
    with_missing.process_thread("real", cps, blobs, writes)
    with_missing.process_thread("missing", [], [], [])

    report = with_missing.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    alone_report = alone.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.corpus.threads_sampled == 1
    assert (
        report.corpus.p95_thread_base_bytes == alone_report.corpus.p95_thread_base_bytes
    )


def test_tiny_repetitive_corpus_lowers_min_compress_bytes() -> None:
    cal = _Calibrator(active_threads=64)
    # 180-byte highly repetitive JSON payloads (< 256, >= 128)
    payload = (
        b'{"status":"running","retries":0,"node":"planner","pad":"' + b"A" * 120 + b'"}'
    )
    assert 128 <= len(payload) < 256
    for t in range(5):
        cps, blobs, writes = _make_thread(
            f"tiny-{t}", "state", [payload] * 10, writes=[payload] * 10
        )
        cal.process_thread(f"tiny-{t}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_config.min_compress_bytes == 128
    assert report.recommended_estimate.total_bytes < report.default_estimate.total_bytes


def test_incompressible_corpus_raises_min_compress_bytes() -> None:
    rng = random.Random(1234)
    cal = _Calibrator(active_threads=64)
    # Random high-entropy bytes across every band from 256 B up to 8 KiB
    sizes = [320, 700, 1400, 2600, 6000]
    for t in range(4):
        payloads = [rng.randbytes(sz) for sz in sizes]
        cps, blobs, writes = _make_thread(f"enc-{t}", "cipher", payloads)
        cal.process_thread(f"enc-{t}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_config.min_compress_bytes == 4096
    assert report.recommended_config.min_patch_bytes >= 4096
    assert any("incompressible" in n for n in report.notes)


def test_incompressible_but_patchable_values_do_not_disable_patching() -> None:
    """Individually incompressible values that repeat/append across steps must not have
    patching disabled by raising min_compress_bytes above their size."""
    rng = random.Random(2026)
    cal = _Calibrator(active_threads=64)
    # Populate every band below 4096 with individually incompressible random bytes,
    # where the 1400 B and 2600 B channels evolve with tiny 32-byte appends across steps.
    base_320 = rng.randbytes(320)
    base_700 = rng.randbytes(700)
    base_1400 = rng.randbytes(1400)
    base_2600 = rng.randbytes(2600)
    for t in range(3):
        for ch, base_raw in (
            ("c320", base_320),
            ("c700", base_700),
            ("c1400", base_1400),
            ("c2600", base_2600),
        ):
            payloads = [base_raw + f"-step-{i:04d}".encode() for i in range(12)]
            cps, blobs, writes = _make_thread(f"bin-{t}-{ch}", ch, payloads)
            cal.process_thread(f"bin-{t}-{ch}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_estimate.patched_blobs > 0
    assert (
        report.recommended_estimate.total_bytes
        <= report.default_estimate.total_bytes * 1.01
    )
    assert report.recommended_config.min_compress_bytes <= 1024


def test_small_values_with_long_namespace_raise_min_patch_bytes() -> None:
    """When patch side-row + index overhead exceeds blob savings on ~1.2 KB values,
    calibration raises min_patch_bytes past 1024."""
    rng = random.Random(7)
    cal = _Calibrator(active_threads=64)
    # Long subgraph namespace (~180B) makes each opc_blob_patch row + 2 indexes ~950 bytes.
    long_ns = "supervisor:11111111-2222-3333-4444-555555555555|" + "child:" * 22
    base_bytes = (
        b'{"records":['
        + b",".join(
            f'{{"id":{i},"v":"{rng.randbytes(4).hex()}"}}'.encode() for i in range(45)
        )
        + b"]}"
    )
    assert 1024 <= len(base_bytes) < 2048

    for t in range(6):
        # Small incremental edits (~20B) on ~1.3 KB values: full zstd is ~450B,
        # patch is ~40B, saving ~410B of blob while paying ~950B in opc_blob_patch!
        payloads = [base_bytes + f"/*{i}*/".encode() for i in range(15)]
        cps, blobs, writes = _make_thread(
            f"sub-{t}", "state", payloads, checkpoint_ns=long_ns
        )
        cal.process_thread(f"sub-{t}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_config.min_patch_bytes >= 2048
    assert report.recommended_estimate.total_bytes < report.default_estimate.total_bytes


def test_moderate_step_growth_raises_patch_fraction() -> None:
    """When each step adds ~32% of the base's compressed size, patch_fraction=0.25 rejects
    every patch and rewrites full copies, whereas patch_fraction=0.35/0.50 patches cleanly."""
    rng = random.Random(99)
    cal = _Calibrator(active_threads=64)
    base_raw = rng.randbytes(12_000)
    # Each step appends ~3,800 incompressible bytes (~32% of base_raw's stored size):
    # too large for 0.25, comfortably within 0.35/0.50, and much smaller than full 15.8 KB+!
    for t in range(4):
        payloads = [base_raw]
        cur = base_raw
        for _ in range(4):
            cur = cur + rng.randbytes(3_800)
            payloads.append(cur)
        cps, blobs, writes = _make_thread(f"grow-{t}", "chunks", payloads)
        cal.process_thread(f"grow-{t}", cps, blobs, writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.recommended_config.patch_fraction > 0.25
    assert (
        report.recommended_estimate.patched_blobs
        > report.default_estimate.patched_blobs
    )
    assert report.recommended_estimate.total_bytes < report.default_estimate.total_bytes


def test_internal_channels_are_never_patched_and_orphaned_blobs_are_counted() -> None:
    cal = _Calibrator(active_threads=64)
    payloads = [_chat_payload(step, turn_words=80) for step in range(1, 6)]
    cps, blobs, _ = _make_thread("t-int", "__start__", payloads)
    # Add an orphaned blob not referenced by any checkpoint
    blobs.append(
        {
            "checkpoint_ns": "",
            "channel": "orphan",
            "version": "999",
            "type": "msgpack",
            "blob": b"x" * 2048,
            "base_version": None,
        }
    )
    cal.process_thread("t-int", cps, blobs, [])
    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    assert report.corpus.blobs_sampled == 6
    assert report.default_estimate.patched_blobs == 0


def test_the_default_estimate_is_what_the_saver_stores_for_a_long_chat() -> None:
    payloads = [_chat_payload(step, turn_words=90) for step in range(1, 201)]
    cps, blobs, writes = _make_thread("t", "messages", payloads)
    cache = _patch.BaseCache(_patch.DEFAULT_BASE_CACHE_BYTES, min_base_bytes=256)
    key = ("t", "", "messages")
    stored: list[_patch.Encoded] = []
    for row in blobs:
        version, raw = row["version"], row["blob"]
        enc = _patch.encode(
            row["type"], raw, cache.get(key), version, config=DEFAULT_PATCH_CONFIG
        )
        if enc.base_version is None:
            cache.put(key, _patch.Base.from_raw(version, raw, len(enc.blob)))
        else:
            cache.count_patch(key, enc.base_version, len(enc.blob))
        stored.append(enc)

    cal = _Calibrator(active_threads=64)
    cal.process_thread("t", cps, blobs, writes)
    estimate = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    ).default_estimate

    assert estimate.patched_blobs == sum(e.base_version is not None for e in stored)
    tags = sum(len(e.typ) - len(b["type"]) for e, b in zip(stored, blobs, strict=True))
    assert estimate.blob_bytes == sum(len(e.blob) for e in stored) + tags


def test_opc_encoded_corpus_matches_plain_upstream_simulation() -> None:
    """Calibrating an OPC database (patches + compressed full copies + compressed writes)
    decodes back to raw serde bytes and yields identical results to upstream plain rows."""
    payloads = [_chat_payload(step, turn_words=80) for step in range(1, 15)]
    pending = [_chat_payload(4, turn_words=40)]
    cps, plain_blobs, plain_writes = _make_thread(
        "t-same", "messages", payloads, writes=pending
    )

    # Encode the exact same rows as OPC would store them
    opc_blobs: list[dict[str, Any]] = []
    base: _patch.Base | None = None
    for row in plain_blobs:
        enc = _patch.encode(
            row["type"],
            row["blob"],
            base,
            row["version"],
            config=_patch.DEFAULT_PATCH_CONFIG,
        )
        opc_blobs.append(
            {
                **row,
                "type": enc.typ,
                "blob": enc.blob,
                "base_version": enc.base_version,
            }
        )
        if enc.base_version is None and len(row["blob"]) >= _patch.MIN_COMPRESS_BYTES:
            base = _patch.Base.from_raw(row["version"], row["blob"], len(enc.blob))
    opc_writes: list[dict[str, Any]] = []
    for w in plain_writes:
        enc_w = _patch.encode(
            w["type"], w["blob"], None, version="", config=_patch.DEFAULT_PATCH_CONFIG
        )
        opc_writes.append({**w, "type": enc_w.typ, "blob": enc_w.blob})

    cal_up = _Calibrator(active_threads=64)
    cal_up.process_thread("t-same", cps, plain_blobs, plain_writes)
    rep_up = cal_up.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )

    cal_opc = _Calibrator(active_threads=64)
    cal_opc.process_thread("t-same", cps, opc_blobs, opc_writes)
    rep_opc = cal_opc.build_report(
        source_format="opc", has_more_threads=False, truncated_by_bytes=False
    )

    assert rep_opc.upstream_bytes == rep_up.upstream_bytes
    assert rep_opc.default_estimate == rep_up.default_estimate
    assert rep_opc.recommended_estimate == rep_up.recommended_estimate
    assert rep_opc.recommended_config == rep_up.recommended_config
    assert rep_opc.recommended_base_cache_bytes == rep_up.recommended_base_cache_bytes


def test_breakdown_puts_a_subgraph_channel_holding_most_bytes_first() -> None:
    """A thread whose bytes sit mostly in one subgraph channel names that channel first,
    and the breakdown accounts for every sampled and projected byte."""
    cal = _Calibrator(active_threads=64)
    root_cps, root_blobs, root_writes = _make_thread(
        "t-mix",
        "messages",
        [_chat_payload(step, turn_words=20) for step in range(1, 4)],
        writes=[_chat_payload(1, turn_words=20)],
    )
    rng = random.Random(7)
    sub_cps, sub_blobs, _ = _make_thread(
        "t-mix",
        "notes",
        [rng.randbytes(64 * 1024) for _ in range(4)],
        checkpoint_ns="planner:6f1c",
    )
    cal.process_thread("t-mix", root_cps + sub_cps, root_blobs + sub_blobs, root_writes)

    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )

    groups = report.corpus.channel_bytes
    assert [(g.table, g.namespace, g.channel) for g in groups] == [
        ("blobs", "subgraph", "notes"),
        ("blobs", "root", "messages"),
        ("writes", "root", "messages"),
    ]
    assert groups[0].rows == 4
    assert sum(g.raw_bytes for g in groups) == report.upstream_bytes
    assert (
        sum(g.stored_bytes for g in groups) == report.recommended_estimate.total_bytes
    )


_BASE = 64 * 1024


def _working_set(*namespaces: tuple[str, int, int]) -> int:
    """The p95 thread base of one thread whose ``(checkpoint_ns, first, last)`` namespaces
    each end holding one incompressible base of ``_BASE`` bytes, and whose checkpoint ids
    start at ``first`` and end at ``last``."""
    rng = random.Random(7)
    checkpoints: list[dict[str, Any]] = []
    blobs: list[dict[str, Any]] = []
    for ns, first, last in namespaces:
        cps, ns_blobs, _ = _make_thread(
            "t", "messages", [rng.randbytes(_BASE)] * 2, checkpoint_ns=ns
        )
        for cp, at in zip(cps, (first, last), strict=True):
            cp["checkpoint_id"] = f"{at:012d}"
        checkpoints += cps
        blobs += ns_blobs
    cal = _Calibrator(active_threads=64)
    cal.process_thread("t", checkpoints, blobs, [])
    report = cal.build_report(
        source_format="upstream", has_more_threads=False, truncated_by_bytes=False
    )
    return report.corpus.p95_thread_base_bytes


def test_a_thread_without_subgraphs_holds_the_root_base() -> None:
    assert _working_set(("", 1, 2)) == _BASE


def test_finished_subgraph_calls_do_not_add_up() -> None:
    calls = [(f"child:{i}", 10 * i, 10 * i + 5) for i in range(1, 41)]
    assert _working_set(("", 1, 500), *calls) == 2 * _BASE


def test_parallel_subgraph_calls_add_up() -> None:
    calls = [(f"child:{i}", 10 + i, 50 + i) for i in range(4)]
    assert _working_set(("", 1, 500), *calls) == 5 * _BASE


def test_a_reused_subgraph_namespace_counts_for_as_long_as_it_is_used() -> None:
    """A ``checkpointer=True`` subgraph keeps one namespace, with no task id, across
    turns, so it is held beside every call made between its first and last put."""
    calls = [(f"child:{i}", 10 * i, 10 * i + 5) for i in range(1, 11)]
    assert _working_set(("", 1, 500), ("notes", 2, 400), *calls) == 3 * _BASE


def test_the_root_base_counts_beside_a_later_subgraph_call() -> None:
    assert _working_set(("", 1, 2), ("child:1", 10, 11)) == 2 * _BASE


def test_text_report_names_what_the_cap_cut_and_the_top_channels() -> None:
    base = _dummy_report()
    group = calibrate_module.ChannelBytes(
        table="writes",
        namespace="subgraph",
        channel="messages",
        rows=3,
        raw_bytes=6000,
        stored_bytes=900,
    )
    corpus = dataclasses.replace(
        base.corpus,
        truncated_by_bytes=True,
        blobs_truncated_by_bytes=True,
        writes_truncated_by_bytes=True,
        threads_skipped_by_bytes=99,
        channel_bytes=(group,),
    )

    text = dataclasses.replace(base, corpus=corpus).format_text()

    assert "(capped by --max-bytes: blobs, writes, 99 threads unread)" in text
    assert "Top 1 channels by stored bytes:" in text
    assert "writes subgraph messages" in text


def test_align_thread_cut_trims_to_shared_checkpoint_prefix() -> None:
    """``_align_thread_cut`` keeps blobs and pending writes on the same checkpoint prefix
    for blob-heavy, write-heavy, sparse-blob (DeltaChannel), and multi-namespace cuts."""
    align = calibrate_module._align_thread_cut
    cps = [
        {
            "checkpoint_ns": "",
            "checkpoint_id": f"{i:04d}",
            "channel_versions": {"m": f"{i:04d}"},
        }
        for i in range(1, 11)
    ]
    blobs = [
        {
            "checkpoint_ns": "",
            "channel": "m",
            "version": f"{i:04d}",
            "type": "msgpack",
            "blob": b"x",
            "base_version": None,
        }
        for i in range(1, 11)
    ]
    writes = [
        {
            "checkpoint_ns": "",
            "checkpoint_id": f"{i:04d}",
            "task_id": "t",
            "idx": 0,
            "channel": "m",
            "type": "msgpack",
            "blob": b"w",
        }
        for i in range(1, 11)
    ]

    # 1. Blob-heavy cut (blobs 0001..0003 fetched, next_blob is 0004): trims writes to < 0004.
    b_out, w_out, b_cut, w_cut = align(
        cps[:6],
        blobs[:3],
        writes[:6],
        next_blob=blobs[3],
        next_write=None,
        blob_channels={("", "m")},
    )
    assert [r["version"] for r in b_out] == ["0001", "0002", "0003"]
    assert [r["checkpoint_id"] for r in w_out] == ["0001", "0002", "0003"]
    assert b_cut is True
    assert w_cut is True

    # 2. Write-heavy cut on sparse/DeltaChannel blobs (snapshots at 0001 and 0006, writes
    # cut with next_write at 0005): drops blob at 0006 without trimming writes 0002..0004.
    sparse_blobs = [blobs[0], blobs[5]]
    b_out, w_out, b_cut, w_cut = align(
        cps[:6],
        sparse_blobs,
        writes[:4],
        next_blob=None,
        next_write=writes[4],
        blob_channels=set(),
    )
    assert [r["version"] for r in b_out] == ["0001"]
    assert [r["checkpoint_id"] for r in w_out] == ["0001", "0002", "0003", "0004"]
    assert b_cut is True
    assert w_cut is True

    # 3. Sparse-blob / DeltaChannel thread under a blob cut (snapshots at 0001 and 0006,
    # next_blob is 0006): intermediate writes 0002..0005 between last read and first unread
    # snapshot are preserved, and writes at/after 0006 are trimmed.
    b_out, w_out, b_cut, w_cut = align(
        cps,
        [blobs[0]],
        writes,
        next_blob=blobs[5],
        next_write=None,
        blob_channels={("", "m")},
    )
    assert [r["version"] for r in b_out] == ["0001"]
    assert [r["checkpoint_id"] for r in w_out] == [
        "0001",
        "0002",
        "0003",
        "0004",
        "0005",
    ]
    assert b_cut is True
    assert w_cut is True

    # When no writes exist at/after the first unread snapshot, writes_cut stays False.
    _, w_out, b_cut, w_cut = align(
        cps,
        [blobs[0]],
        writes[:5],
        next_blob=blobs[5],
        next_write=None,
        blob_channels={("", "m")},
    )
    assert [r["checkpoint_id"] for r in w_out] == [
        "0001",
        "0002",
        "0003",
        "0004",
        "0005",
    ]
    assert b_cut is True
    assert w_cut is False

    # 4. Multi-namespace blob cut: a subgraph whose blobs finished before next_blob keeps
    # all its writes (even past root's cutoff checkpoint), while namespaces with versions
    # >= next_blob are trimmed at their first unread checkpoint.
    sub_cps = [
        *cps[:6],
        {
            "checkpoint_ns": "sub:done",
            "checkpoint_id": "0002",
            "channel_versions": {"m": "0001"},
        },
        {
            "checkpoint_ns": "sub:done",
            "checkpoint_id": "0005",
            # "count" is an inline primitive channel (never stored in checkpoint_blobs)
            # whose version exceeds next_blob; it must not falsely mark sub:done as cut.
            "channel_versions": {"m": "0002", "count": "0005"},
        },
        {
            "checkpoint_ns": "sub:cut",
            "checkpoint_id": "0003",
            "channel_versions": {"m": "0003"},
        },
        {
            "checkpoint_ns": "sub:cut",
            "checkpoint_id": "0004",
            "channel_versions": {"m": "0004"},
        },
    ]
    sub_blobs = [
        *blobs[:3],  # root 0001..0003; next_blob is root 0004
        {**blobs[0], "checkpoint_ns": "sub:done", "version": "0001"},
        {**blobs[1], "checkpoint_ns": "sub:done", "version": "0002"},
        {**blobs[2], "checkpoint_ns": "sub:cut", "version": "0003"},
    ]
    sub_writes = [
        *writes[:6],  # root 0001..0006
        {**writes[1], "checkpoint_ns": "sub:done", "checkpoint_id": "0002"},
        {**writes[4], "checkpoint_ns": "sub:done", "checkpoint_id": "0005"},
        {**writes[2], "checkpoint_ns": "sub:cut", "checkpoint_id": "0003"},
        {**writes[3], "checkpoint_ns": "sub:cut", "checkpoint_id": "0004"},
    ]
    _, w_out, b_cut, w_cut = align(
        sub_cps,
        sub_blobs,
        sub_writes,
        next_blob=blobs[3],
        next_write=None,
        blob_channels={("", "m"), ("sub:done", "m"), ("sub:cut", "m")},
    )
    assert [(r["checkpoint_ns"], r["checkpoint_id"]) for r in w_out] == [
        ("", "0001"),
        ("", "0002"),
        ("", "0003"),
        ("sub:done", "0002"),
        ("sub:done", "0005"),
        ("sub:cut", "0003"),
    ]
    assert b_cut is True
    assert w_cut is True

    # 5. Uncut thread or missing checkpoints leaves rows untouched.
    b_out, w_out, b_cut, w_cut = align(
        cps[:6],
        blobs[:6],
        writes[:6],
        next_blob=None,
        next_write=None,
        blob_channels=set(),
    )
    assert len(b_out) == 6
    assert len(w_out) == 6
    assert b_cut is False
    assert w_cut is False
    b_out, w_out, b_cut, w_cut = align(
        [],
        blobs[:2],
        writes[:6],
        next_blob=blobs[2],
        next_write=None,
        blob_channels={("", "m")},
    )
    assert len(b_out) == 2
    assert len(w_out) == 6
    assert b_cut is True
    assert w_cut is False


def test_align_thread_cut_trims_namespace_whose_blobs_all_lie_past_the_cut() -> None:
    """#116: a subgraph none of whose blobs was read before the cut gets no writes past
    its first unread blob, so the sample holds none of its writes either."""

    def cp(ns: str, i: int) -> dict[str, Any]:
        return {
            "checkpoint_ns": ns,
            "checkpoint_id": f"{i:04d}",
            "channel_versions": {"m": f"{i:04d}"},
        }

    def write(ns: str, i: int) -> dict[str, Any]:
        return {
            "checkpoint_ns": ns,
            "checkpoint_id": f"{i:04d}",
            "task_id": "t",
            "idx": 0,
            "channel": "m",
            "type": "msgpack",
            "blob": b"w",
        }

    def blob(ns: str, i: int) -> dict[str, Any]:
        return {
            "checkpoint_ns": ns,
            "channel": "m",
            "version": f"{i:04d}",
            "type": "msgpack",
            "blob": b"x",
            "base_version": None,
        }

    _, w_out, _, w_cut = calibrate_module._align_thread_cut(
        [*(cp("", i) for i in range(1, 7)), *(cp("sub", i) for i in range(4, 9))],
        [blob("", i) for i in range(1, 4)],
        [*(write("", i) for i in range(1, 7)), *(write("sub", i) for i in range(4, 9))],
        next_blob=blob("", 4),
        next_write=None,
        blob_channels={("", "m"), ("sub", "m")},
    )

    assert [(r["checkpoint_ns"], r["checkpoint_id"]) for r in w_out] == [
        ("", "0001"),
        ("", "0002"),
        ("", "0003"),
    ]
    assert w_cut is True


# ── API validation & CLI tests ──────────────────────────────────────────────────────────


def test_calibrate_validates_arguments() -> None:
    with pytest.raises(TypeError, match="not a str"):
        asyncio.run(calibrate("postgresql://fake", thread_ids="t1"))
    with pytest.raises(ValueError, match="cannot both be given"):
        asyncio.run(
            calibrate(
                "postgresql://fake",
                thread_ids=["t1"],
                thread_query="SELECT thread_id FROM checkpoints",
            )
        )
    with pytest.raises(ValueError, match="non-empty SQL query"):
        asyncio.run(calibrate("postgresql://fake", thread_query="   ;  "))
    with pytest.raises(ValueError, match="max_threads"):
        asyncio.run(calibrate("postgresql://fake", max_threads=0))
    with pytest.raises(ValueError, match="max_bytes"):
        asyncio.run(calibrate("postgresql://fake", max_bytes=0))
    with pytest.raises(ValueError, match="active_threads"):
        asyncio.run(calibrate("postgresql://fake", active_threads=0))
    with pytest.raises(PoolConfigError, match="autocommit"):
        asyncio.run(calibrate("postgresql://fake", conn_kwargs={"autocommit": False}))


def _dummy_report() -> CalibrationReport:
    est = StorageEstimate(
        config=DEFAULT_PATCH_CONFIG,
        blob_bytes=1000,
        side_row_bytes=400,
        write_bytes=200,
        plain_blobs=1,
        compressed_blobs=1,
        patched_blobs=2,
        plain_writes=0,
        compressed_writes=1,
    )
    corpus = CorpusStats(
        source_format="upstream",
        threads_sampled=1,
        has_more_threads=False,
        checkpoints_sampled=4,
        blobs_sampled=4,
        writes_sampled=1,
        raw_blob_bytes=8000,
        raw_write_bytes=500,
        truncated_by_bytes=False,
        p50_blob_bytes=2000,
        p95_blob_bytes=3000,
        max_blob_bytes=3000,
        p95_thread_base_bytes=2000,
        max_single_base_bytes=2000,
        oversized_blobs=0,
    )
    return CalibrationReport(
        recommended_config=DEFAULT_PATCH_CONFIG,
        recommended_base_cache_bytes=16 * 1024 * 1024,
        corpus=corpus,
        upstream_bytes=8500,
        default_estimate=est,
        recommended_estimate=est,
        candidates=(est,),
        notes=("test note",),
    )


def test_cli_text_and_json_output_and_arg_forwarding(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[dict[str, Any]] = []

    async def fake_calibrate(
        conn_string: str = "",
        *,
        max_threads: int = DEFAULT_MAX_THREADS,
        max_bytes: int = DEFAULT_MAX_BYTES,
        active_threads: int = DEFAULT_ACTIVE_THREADS,
        thread_ids: Any = None,
        thread_query: str | None = None,
        conn_kwargs: Any = None,
    ) -> CalibrationReport:
        assert conn_kwargs is None
        calls.append(
            {
                "conn_string": conn_string,
                "max_threads": max_threads,
                "max_bytes": max_bytes,
                "active_threads": active_threads,
                "thread_ids": thread_ids,
                "thread_query": thread_query,
            }
        )
        return _dummy_report()

    monkeypatch.setattr(calibrate_module, "calibrate", fake_calibrate)

    calibrate_module.main(
        [
            "--max-threads",
            "25",
            "--max-bytes",
            "1048576",
            "--active-threads",
            "32",
            "--thread-id",
            "t1",
            "--thread-id",
            "t2",
        ]
    )
    text_out = capsys.readouterr().out
    assert "Calibration Report" in text_out
    assert "PatchConfig(" in text_out
    assert calls[-1] == {
        "conn_string": "",
        "max_threads": 25,
        "max_bytes": 1048576,
        "active_threads": 32,
        "thread_ids": ["t1", "t2"],
        "thread_query": None,
    }

    query = "SELECT DISTINCT thread_id FROM checkpoints WHERE metadata->>'agent' = 'a'"
    calibrate_module.main(["dbname=x", "--json", "--thread-query", query])
    json_out = json.loads(capsys.readouterr().out)
    assert json_out["upstream_bytes"] == 8500
    assert json_out["recommended_base_cache_bytes"] == 16 * 1024 * 1024
    assert calls[-1]["conn_string"] == "dbname=x"
    assert calls[-1]["thread_query"] == query

    # --thread-id and --thread-query are mutually exclusive
    with pytest.raises(SystemExit) as raised:
        calibrate_module.main(["--thread-id", "t1", "--thread-query", query])
    assert raised.value.code == 2


def test_cli_uses_psycopg_event_loop_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    made: list[asyncio.AbstractEventLoop] = []
    ran_on: list[asyncio.AbstractEventLoop] = []

    def factory() -> asyncio.AbstractEventLoop:
        made.append(asyncio.new_event_loop())
        return made[-1]

    async def records_loop(*_args: object, **_kwargs: object) -> CalibrationReport:
        ran_on.append(asyncio.get_running_loop())
        return _dummy_report()

    monkeypatch.setattr(calibrate_module._connection, "new_event_loop", factory)
    monkeypatch.setattr(calibrate_module, "calibrate", records_loop)

    calibrate_module.main(["dbname=x"])
    assert ran_on == made


def test_a_report_the_console_cannot_encode_is_printed_with_escapes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    report = dataclasses.replace(_dummy_report(), notes=("a \u2014 b",))

    def calibrated(*_: object, **__: object) -> CalibrationReport:
        return report

    monkeypatch.setattr(calibrate_module, "calibrate_sync", calibrated)
    out = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(out, encoding="latin-1"))

    calibrate_module.main(["dbname=x"])

    sys.stdout.flush()
    assert b"a \\u2014 b" in out.getvalue()


def test_calibrate_sync_forwards_its_arguments_and_returns_the_report(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, dict[str, Any]]] = []
    expected = _dummy_report()

    async def fake_calibrate(conn_string: str, **kwargs: Any) -> CalibrationReport:
        seen.append((conn_string, kwargs))
        return expected

    monkeypatch.setattr(calibrate_module, "calibrate", fake_calibrate)
    arguments: dict[str, Any] = {
        "max_threads": 5,
        "max_bytes": 4096,
        "active_threads": 7,
        "thread_ids": ["t1"],
        "thread_query": "SELECT 1",
        "conn_kwargs": {"application_name": "sync-calibrate"},
    }

    assert calibrate_module.calibrate_sync("postgresql://fake", **arguments) is expected
    assert seen == [("postgresql://fake", arguments)]


async def test_calibrate_sync_refuses_running_event_loop() -> None:
    with pytest.raises(RuntimeError, match="await calibrate"):
        calibrate_module.calibrate_sync("postgresql://fake")


def test_cli_errors_and_interrupt(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def fail_db(*_a: object, **_kw: object) -> CalibrationReport:
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(calibrate_module, "calibrate", fail_db)
    with pytest.raises(SystemExit) as raised:
        calibrate_module.main(["dbname=x"])
    assert raised.value.code == 1
    assert capsys.readouterr().err.startswith("calibrate: connection refused")

    async def fail_interrupt(*_a: object, **_kw: object) -> CalibrationReport:
        raise KeyboardInterrupt

    monkeypatch.setattr(calibrate_module, "calibrate", fail_interrupt)
    with pytest.raises(SystemExit) as raised:
        calibrate_module.main(["dbname=x"])
    assert raised.value.code == 130
    assert "interrupted" in capsys.readouterr().err

    for bad_args in (
        ["--max-threads", "0"],
        ["--max-bytes", "0"],
        ["--active-threads", "0"],
    ):
        with pytest.raises(SystemExit) as raised:
            calibrate_module.main(bad_args)
        assert raised.value.code == 2
