# ADR-0044 — Configurable patch thresholds (`PatchConfig`) and corpus calibration

- **Status:** Accepted
- **Date:** 2026-12-07
- **Supersedes:** [ADR-0031](0031-patch-floor.md)
- **Authors:** project maintainers

## Context

[ADR-0031](0031-patch-floor.md) introduced `MIN_PATCH_BYTES` (`1024`) alongside
`MIN_COMPRESS_BYTES` (`256`) and `PATCH_FRACTION` (`0.25`) as fixed constants tuned against
the 400-step benchmark workloads in `benchmarks/`. Real production databases vary widely in
key lengths (such as deep subgraph namespaces), payload entropy (encrypted or pre-compressed
values), channel sizes, and thread lengths:

- Short growing threads (e.g. 20–30 steps) pay more in rebase full copies than in patch
  deltas and can save double-digit disk with a higher `patch_fraction` (0.35–0.50), whereas
  100–400-step threads minimize disk at `0.25`.
- Long `checkpoint_ns` or `thread_id` keys raise `opc_blob_patch` heap and index overhead
  above ~600–900 bytes per patch, pushing the break-even `min_patch_bytes` above 1 KiB.
- High-entropy or encrypted payloads never shrink under zstd; raising `min_compress_bytes`
  avoids wasted compression CPU.
- Workloads with large active channel bases or many concurrent hot threads need a larger
  `base_cache_bytes` bound so patchable bases are not evicted or skipped.

Every read path (`decode`, `Stored`, `rehydrate`) already determines how to decode each row
solely from its stored `type` tag (`opc:zstd:` / `opc:zstd-patch:`), never from write-side
thresholds. Varying those thresholds per saver therefore preserves full read compatibility
across savers and across releases.

## Decision

1. Expose a frozen `PatchConfig` dataclass (`min_compress_bytes`, `min_patch_bytes`,
   `patch_fraction`) with defaults matching the existing constants (`256`, `1024`, `0.25`;
   `DEFAULT_PATCH_CONFIG`), accepted as an optional `patch_config` keyword argument on
   `AsyncOpenPostgresCheckpointer`, `AsyncOpenPostgresCheckpointer.from_conn_string`, and
   `OpenPostgresCheckpointer.from_conn_string`. Keep zstd's compression level fixed at 3.
2. Ship a read-only corpus calibration API (`open_postgres_checkpointer.calibrate.calibrate`)
   and CLI (`opc-calibrate` / `python -m open_postgres_checkpointer.calibrate`) that samples
   an existing upstream `langgraph-checkpoint-postgres` or `open-postgres-checkpointer`
   database (or an operator-supplied read-only `--thread-query` SQL selection), replays
   channel histories through the real zstd codec while accounting for `opc_blob_patch`
   heap and B-tree index overhead, and emits a `CalibrationReport` with a recommended
   `PatchConfig` and `base_cache_bytes`.

## Alternatives considered

- **Keep thresholds as module constants and ship report-only diagnostics** — rejected:
  operators who discover their corpus benefits from a different floor or fraction could not
  apply the recommendation without monkeypatching private module globals.
- **Pass `min_compress_bytes`, `min_patch_bytes`, `patch_fraction` as three flat kwargs** —
  rejected: a frozen `PatchConfig` validates invariants (`min_patch_bytes >=
  min_compress_bytes`, `0 < patch_fraction <= 1`) once and lets `CalibrationReport` return a
  single object callers pass directly as `patch_config=report.recommended_config`.
- **Also expose zstd `compression_level`** — rejected for now: level 3 is already a well-known
  sweet spot for write latency vs. ratio, and calibrating across levels multiplies simulation
  cost without a demonstrated need.

## Consequences

- Defaults are unchanged (`DEFAULT_PATCH_CONFIG = PatchConfig(256, 1024, 0.25)`,
  `DEFAULT_BASE_CACHE_BYTES = 64 MiB`); existing callers see identical behavior.
- `BaseCache` and base fetches clamp the minimum base floor to `max(8, min_compress_bytes)`
  so setting `min_compress_bytes < 8` never triggers zstd's 8-byte raw-prefix error.
- Calibration is strictly read-only (custom `--thread-query` runs inside
  `SET TRANSACTION READ ONLY` with a server-side cursor) and requires no OPC migrations, so
  adopters can evaluate savings and tune settings before adopting.
- Slightly wider public surface (`PatchConfig`, `DEFAULT_PATCH_CONFIG`,
  `open_postgres_checkpointer.calibrate`, `opc-calibrate`).

## References

- [ADR-0031](0031-patch-floor.md), [ADR-0032](0032-base-cache-default.md),
  [ADR-0036](0036-compressed-pending-writes.md)
- `src/open_postgres_checkpointer/_patch.py`, `src/open_postgres_checkpointer/calibrate.py`
- `tests/test_calibrate.py`, `tests/integration/test_calibrate.py`
