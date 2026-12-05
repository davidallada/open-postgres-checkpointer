# Diagrams: the data, moving

Each file is a filmstrip: one use case told as numbered frames, top to bottom, showing the actual
values, rows and tokens upstream's `AsyncPostgresSaver` and ours store and read at each moment.
Open a file in [Excalidraw](https://excalidraw.com) (File → Open, or drag it onto the canvas).
Each file ends with a `Sources:` line naming the code it was drawn from; ids, seq numbers and
message counts are illustrative unless the file's footnote says they were measured.

| | file | what moves |
|---|---|---|
| 00 | [overview](00-overview.excalidraw) | one run end to end: what crosses the saver, what each side stores, what reads back |
| 01 | [anatomy](01-anatomy.excalidraw) | a checkpoint taken apart: inline values, blobs, and our storage tiers |
| 02 | [first-put](02-first-put.excalidraw) | the first put on a new thread, CTE by CTE |
| 03 | [save-a-step](03-save-a-step.excalidraw) | a growing conversation: full copies vs base + patch, and how `encode()` decides |
| 04 | [task-writes](04-task-writes.excalidraw) | `put_writes`: task writes, interrupts, special-channel upserts |
| 05 | [load-latest](05-load-latest.excalidraw) | `get_tuple` without an id: which rows are read, how the value is rebuilt |
| 06 | [resume-after-interrupt](06-resume-after-interrupt.excalidraw) | human in the loop across process restarts |
| 07 | [time-travel-fork](07-time-travel-fork.excalidraw) | loading an old checkpoint and forking from it |
| 08 | [list-history](08-list-history.excalidraw) | `list`: paging, and each value fetched once |
| 09 | [delta-history](09-delta-history.excalidraw) | rebuilding a DeltaChannel: paged walk vs one recursive walk |
| 10 | [two-runs-collide](10-two-runs-collide.excalidraw) | the fence: two writers from one head |
| 11 | [delete-thread](11-delete-thread.excalidraw) | deleting a thread, row by row |
| 12 | [prune](12-prune.excalidraw) | `prune`: keep_latest, keep_last, DeltaChannel threads |
| 13 | [delete-for-runs](13-delete-for-runs.excalidraw) | deleting the checkpoints of chosen runs |
| 14 | [copy-thread](14-copy-thread.excalidraw) | copying a thread, patches kept as patches |
| 15 | [expire-idle-threads](15-expire-idle-threads.excalidraw) | `sweep_expired`: idle threads past a cutoff |
| 16 | [list-threads](16-list-threads.excalidraw) | listing threads from the root-latest index |
| 17 | [base-cache](17-base-cache.excalidraw) | where the writer's bases come from: cache, cold start, lost base |
| 18 | [adopt-and-rollback](18-adopt-and-rollback.excalidraw) | adopting on an upstream database, deploying, and `rehydrate` |

**Legend.** Blue ■ one message (one unit of a value) · yellow ■ what this step added · teal box a
stored full copy (base) · orange box a patch, with a dashed teal arrow to its base · lavender text
ids, versions, tokens · blue headings upstream, green ours · red refused or deleted · dimmed
unchanged since the previous frame · dashed outline held in memory, not in Postgres.
