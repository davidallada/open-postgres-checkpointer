# ADR-0080 — A patch is stored only on the row it was made against

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

A saver keeps the bytes of each channel's latest full copy and patches the next value against them. The
foreign key on `opc_blob_patch` refuses a patch whose base is gone ([ADR-0008](0008-patch-placement.md)), but
goes by thread, namespace, channel and version alone. Another process can put another row under the same key:

- It deletes the thread and creates it again. LangGraph's versions can coincide, and the new row holds other
  bytes.
- It deletes the thread and copies another there. The row can hold the same value as a patch, and a patch on a
  patch cannot be read.

The `put` then succeeded, and every later `get_tuple` and `list` that met the value raised `PatchError`. Only
`get_tuple` in the saver that wrote it still worked, from the old base. The fence stops only a root `put` that carries a
token from an older generation: not one without a token, not a subgraph's, and not one whose run read the new
thread, because that read trusted the held base too when no patch needed it.

## Decision

The base cache keeps each base's `xmin`, the id of the transaction that wrote its row. A row deleted and
inserted again, or updated, has another one; `VACUUM`, freezing and row locks do not change it. We compare it
in every `put`, and in every read that fills the cache:

- **`PUT_SQL`** looks up `base_version` for the patch's side row by key and `xmin`. When the row is not there,
  the value is NULL, which the column refuses, so the whole `put` fails as it does when the foreign key refuses it.
- **`get_tuple`** returns each value's `xmin`. A held base with another one is dropped and the read is sent again
  in full, as for a base that fails its checksum. If the new row holds the same value, the held base stays,
  with the new id.

A `put` that waited for a delete still sees the deleted base in its snapshot. It sees the head row there too,
but could not lock it, so the lookup also asks that a head row it sees is one it holds.

A refused `put` first reads the base rows again. If they still hold the same bytes, which is what
`compact` leaves, it sends the same patches with the new ids. Otherwise it writes full copies, as before.

## Alternatives considered

- **Lock the base row `FOR KEY SHARE`** — rejected: exact without the head row, but every role that writes
  would need the `UPDATE` privilege on `checkpoint_blobs`.
- **Compare the bytes or a hash of the base in the `put`** — rejected: Postgres would read the whole base each time.
- **Compare its length and last bytes** — rejected: cheap, but two values can agree on both.
- **Check only in reads** — rejected: a `put` with no read before it stays wrong.
- **Always write full copies after a refusal** — rejected: a run that `compact` overtakes would store other rows
  than before.
- **A content id column on `opc_blob_patch`** — rejected: a migration for what the row already carries.

## Consequences

- Rows are stored as before in every case that could be read before. No caller sees a new error.
- A `put` reads one more row per patch, by primary key, and the head row once more. In a chat that grows with
  every save its p50 was 2.9 % and 3.9 % higher in two measurements, 50 and 110 µs, and that of `get_tuple` about
  the same (`measured` with this code, the code before it and a copy of that running in turns, a fraction of a
  second each; the copy's `put` differed by −0.8 % and +0.4 %). In the four-arm runs in `benchmarks/results/`
  (`-n3-`) both changes are smaller than the difference between two runs of the same code.
- A refused `put` takes two more round trips, or three when a base changes once more meanwhile.
- `PUT_SQL` hides the length of its arrays from the planner. Otherwise Postgres priced one lookup per patch far
  below the 10 a generic plan guesses, and planned every `put` again. A test counts the plans.
- `PUT_SQL` names `TABLE x` for `SELECT y FROM x` where `x` has one column, and `_sql.shorten` also drops the
  blanks around commas and parentheses, so that `GENERATION_0_PUT_SQL` stays under the size up to which psycopg remembers how
  it parsed a statement ([ADR-0075](0075-delta-history-client-cpu.md)): 4,036 bytes as sent, of 4,096. `PUT_SQL`
  is 3,898.
- After `compact` or `rehydrate` rewrote a base, a warm saver's next read of the thread takes one more round trip.
- `SaverStats.fk_retries` counts these refusals too.
- Where the last `ANALYZE` saw a table that fits in one page, or one row per thread, the lookup can read the
  whole table, or every row of the thread, until the next one. The foreign key's own check already does.
- **Not covered:** a version of this saver from before this change, running beside this one, as in a rolling
  deploy; and a base replaced while the `put` waits or runs, on a thread whose head row the delete left in place or
  that has none. Upstream's delete leaves it, and so do `arewind_thread`, `aprune` and `adelete_for_runs`. The delete
  and a new value at the same version must then both commit in that time.

## References

- [patch-placement.md](../design/patch-placement.md), [ADR-0017](0017-fence-scope.md),
  [ADR-0065](0065-archive-then-delete.md), which goes by `xmin` too
- `tests/integration/test_patch_failures.py`, `tests/integration/test_compact.py`
