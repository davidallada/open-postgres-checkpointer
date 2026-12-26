---
type: gotcha
title: langgraph >=1.2.14 adds response_schema to Interrupt and drifts the frozen corpus
description: langgraph >=1.2.14 adds response_schema to Interrupt, so __interrupt__ writes grow 17 bytes and the upstream corpus stops round-tripping; recapture via generate.py, never regenerate ours/.
tags: [round-trips, serde, corpus, upstream-drift]
generated: {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z}
verified:
  - {by: okf-wiki/claude-opus-5-5, at: 2026-11-12T05:30:37Z, commit: db6537e999c3}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:32:05Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:32:10Z, commit: 64a390cebd3b}
  - {by: okf-wiki/unknown, at: 2026-12-25T22:07:56Z, commit: 7f70dac94e4e}
sources:
  - {id: s1, resource: tests/corpus/generate.py, title: Bump langgraph to 1.2.20 and recapture the upstream corpus}
  - {id: s2, resource: tests/test_corpus_files.py, title: test_blob_and_write_bodies_round_trip_byte_stable plus the legacy load-only test}
  - {id: s3, resource: tests/corpus/generate.py, title: corpus generator; regenerate at the pinned upstream versions}
  - {id: s4, resource: tests/corpus/README.md, title: Special channels — the __interrupt__ row}
  - {id: s5, resource: tests/corpus/ours/generate.py, title: "ours-corpus generator; writes only missing scenarios, opened with mode x (commit 3e1285e)"}
---

# langgraph >=1.2.14 adds response_schema to Interrupt and drifts the frozen corpus

## Symptom

After bumping langgraph past 1.2.14, `test_blob_and_write_bodies_round_trip_byte_stable` fails on the
interrupted threads: every `checkpoint_writes` row for channel `__interrupt__` re-encodes 17 bytes
longer than the frozen bytes[^s1][^s2].

## What fails

- The byte-stability guard re-serializes every corpus body with upstream's own serializer and asserts
  the bytes are identical[^s2]; the two interrupt bodies no longer are.
- Nothing warns before the bump: the corpus still looks current (README header, `provenance.json`)
  until the guard fails. The weekly `upstream-drift` workflow runs this test against the newest
  upstream so such a change shows before the pins move.

## What works

- Recapture the upstream corpus with `tests/corpus/generate.py` at the new pins (versions are in
  `provenance.json`, not in this note), keeping the byte-stability guard exactly as strict[^s1][^s3].
  That script rewrites every upstream `*.jsonl` and `provenance.json`, so review the diff.
- Never regenerate `tests/corpus/ours/` (rows this saver wrote). Its generator writes only scenarios
  whose `.jsonl` is missing, opens each file with mode `x`, and exits before starting a container
  when all exist. Overwriting `chat`, `delta` or `subgraph` turns the on-disk format guard into
  HEAD-reads-HEAD[^s5].
- The two pre-1.2.14 interrupt bodies are kept in
  `tests/corpus/legacy/interrupts_langgraph_1_2_11.jsonl` and covered by
  `test_pre_response_schema_interrupt_bodies_still_load` — load-only, because langgraph >=1.2.14
  re-encodes them with the new field; databases written before the upgrade still hold the old
  encoding and must still decode[^s1][^s2]. That matters here: the saver adopts databases upstream
  already wrote.

## Why

langgraph 1.2.14 added a `response_schema` field to `Interrupt` (`tests/corpus/README.md`; the langgraph
pin the corpus is checked against is in `pyproject.toml`), so the msgpack encoding of an `__interrupt__`
write grows 17 bytes[^s1][^s4]. The corpus freezes exact upstream bytes, so any
upstream encoding change trips the guard by design — the fix is regeneration, never loosening the
guard[^s4].

## Verify

- `tests/test_corpus_files.py` :: `test_pre_response_schema_interrupt_bodies_still_load`
- `pyproject.toml` :: `"langgraph>=1.2.20"`
- `tests/corpus/ours/generate.py` :: `target.open("x"`
