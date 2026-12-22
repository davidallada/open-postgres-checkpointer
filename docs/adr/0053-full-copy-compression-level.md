# ADR-0053 — The zstd level of full copies is a `PatchConfig` field

- **Status:** Accepted
- **Date:** 2026-12-21
- **Supersedes:** ADR-0045
- **Authors:** project maintainers

## Context

[ADR-0045](0045-configurable-patch-thresholds-and-calibration.md) made the patch thresholds
configurable and kept zstd's level fixed at 3, "rejected for now", for want of a demonstrated need.
[Issue #56](https://github.com/davidallada/open-postgres-checkpointer/issues/56) parked a tunable
level behind a measured CPU need and allows a parked item to be taken with spare capacity; it was
taken that way, not on a reported need.

What the level changes was measured with an uncommitted codec-only script (no database, no ledger
run, so every number here is **`inferred`**), on message lists of this repository's own text.
Full copies of a 1.06 MB value:

| Level | Stored bytes | Compress |
|---|---|---|
| 1 | 312,252 | 3.5 ms |
| 3 (default) | 274,761 | 5.6 ms |
| 6 | 249,919 | 15.1 ms |
| 9 | 243,721 | 26.5 ms |
| 19 | 225,266 | 456.9 ms |

Decompression took 1.1–1.5 ms at every level. Patches of the same kind of value did not follow the
level: from 1 to 19, sizes stayed within 5 % of level 3's and times showed no clear trend, because
a patch's strategy, window and table sizes are fixed.

## Decision

1. `PatchConfig` gets `compression_level`, an integer from 1 to 22, default 3. It sets the level of
   the full copies a put stores and of what `compact` rewrites, and nothing else.
2. Patches stay at level 3. So do the pending writes the saver stores, at any size: a call of at
   most 64 KiB compresses on the event loop, within a lag budget measured at level 3
   ([ADR-0049](0049-small-pending-writes-on-the-event-loop.md)).
3. The rest of ADR-0045 stands: the three thresholds and their defaults, `patch_config` on the
   constructors, and `opc-calibrate`, which projects and recommends at level 3.

## Alternatives considered

- **Apply the level to patches too** — rejected: it changed neither their size nor their time.
- **Apply it to pending writes, sending every call above level 3 to the codec thread** — rejected:
  it brings back the hop ADR-0049 removed, and a slow level would delay each task's writes.
- **Accept zstd's negative levels** — rejected: level -5 halved the time of level 3 and stored 72 %
  more; level 1 is there for a CPU-bound client.
- **Calibrate across levels** — rejected, as in ADR-0045: it multiplies the simulation's cost.

## Consequences

- The default writes the same bytes as before.
- No reader changes: a frame decodes the same way whatever level wrote it, in every release.
- A higher level makes `aput` slower whenever it stores a full copy, and the saver's other puts and
  reads wait behind it on the one codec thread. The cost grows with the value.
- A smaller full copy also lowers the size a patch against it may have (`patch_fraction` of the
  base's stored size), so a growing channel is stored whole a little more often.
- A config from `opc-calibrate` carries level 3. To keep another level, pass
  `dataclasses.replace(report.recommended_config, compression_level=N)`.

## References

- [ADR-0045](0045-configurable-patch-thresholds-and-calibration.md),
  [ADR-0049](0049-small-pending-writes-on-the-event-loop.md)
- `src/open_postgres_checkpointer/_patch.py` (`PatchConfig`, `encode`), `tests/test_patch.py`,
  `tests/integration/test_patch_storage.py`
