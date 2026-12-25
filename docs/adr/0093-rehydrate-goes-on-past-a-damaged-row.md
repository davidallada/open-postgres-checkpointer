# ADR-0093 — `rehydrate` goes on past a row that does not decode

- **Status:** Proposed
- **Date:** 2026-12-25
- **Supersedes:** _none_ (extends [ADR-0087](0087-bulk-commands-go-on-past-a-thread.md)'s rule to
  `rehydrate`)
- **Authors:** project maintainers

## Context

`rehydrate` is the way back to upstream's saver ([compatibility.md](../compatibility.md)). It stopped at
the first compressed value, patch, base or pending write that did not decompress, as a disk fault or a bad
restore leaves one, and every rerun stopped at the same row. Patching was off by then, and every row after
that one stayed in our format, so one damaged value kept upstream's saver from threads that had nothing
wrong. When the zstd frame header itself was damaged, the error named no thread, and `--dry-run` failed too.

## Decision

`rehydrate` will leave a row that does not decode exactly as it is, rewrite every other row in the same run,
and then raise `PatchError` with the thread, namespace, channel and version of the row, or the checkpoint,
task and index of a pending write. The message names 20 rows and counts the rest; `opc verify` lists all.

- **What counts as damage.** A frame header that gives no size, a failed decompression or checksum, and a
  base that is damaged, missing or itself a patch. Nothing else: a lost connection, a cancel, a timeout, a
  missing privilege, a conflict or a row Postgres itself cannot read ends the run as before.
- **A damaged base** stays, and so does every patch on it. **A healthy base under a damaged patch** does
  become a plain row, though a patch still rests on it. Its value is the same, and a patch applies to its
  base's bytes, not to how they are stored: the patch reads again once its own row is restored.
- **The last check stays.** The same error gives how many side rows, values and pending writes of ours are
  left in all, as counted at the end. It does not take the named rows off: some can be gone by then, and the
  difference would hide another row that is left. The run succeeds only when no row of ours is left, so a
  damaged row that a delete took meanwhile is no failure.
- **One pass per row.** The pass over patches leaves a full copy that has a side row to the pass over full
  copies, which needs no base for it. So no row is named twice, or named and then rewritten.
- **A dry run succeeds.** It promises the rows and bytes a run would rewrite, and one damaged row does not
  change that for the others. It leaves out the rows whose header, or whose base's, is damaged or missing,
  and names them in a logged warning, which the command prints on stderr. It reads headers only, so a dry
  run without a warning does not say that every row decodes. `opc verify` does.

## Alternatives considered

- **Delete the damaged rows, or write them as an empty value** — rejected: a checkpoint would then read back
  with a channel missing, silently. Upstream's saver raises on the row we leave.
- **An option to skip damaged rows** — rejected: nobody wants the run that stops, and a row left behind
  already makes the command exit with 1.
- **Raise in the dry run** — rejected: the figure is needed most when a rollback is urgent, and a raise
  would hide it. Since the dry run cannot see damage behind a header, exit code 0 never meant that there
  is none.
- **Name every row in the message** — rejected: a bad restore can damage a whole table.

## Consequences

- One damaged row costs the threads that need it, not the rollback.
- The error comes after the work and not before it, so on a large database an operator learns of the
  damage later. `opc verify` finds it without waiting for a run.
- The scan of patches also returns one whose base row is gone. The dry run counted no such patch and said
  nothing; it now names it.
- A plain value that still has a row in `opc_blob_patch` is named too, as it has no frame. The run does not
  touch it: its type does not tell the value that was read from one stored since.

## References

- `src/open_postgres_checkpointer/rehydrate.py`, `REHYDRATE_PATCHES_SQL` in
  `src/open_postgres_checkpointer/_sql.py`, `tests/integration/test_rehydrate.py`
- [Rolling back](../rollback.md#rows-that-do-not-decode), [ADR-0010](0010-rollback-disk.md),
  [ADR-0056](0056-verify-stored-values.md)
