# Corpus written by this saver

Frozen rows written by `AsyncOpenPostgresCheckpointer` itself, one JSON-lines file per scenario,
in the format of the upstream corpus one directory up (`../README.md`), plus:

- `opc_migration` lines: our own ledger (`opc_migrations`), dumped whole like `migration`;
- `patch` lines: `opc_blob_patch` rows, naming each patch's base;
- `head` lines: `opc_thread_head` rows (`touched_at` as text);
- `read` and `delta_history` lines: what a fresh saver read back when the rows were written,
  `alist` of the thread and `aget_delta_channel_history` of `messages` at each of its
  checkpoints, in order, serialized by `JsonPlusSerializer` into `type` and `blob_b64`.

| File | Thread | What it holds |
|---|---|---|
| `chat.jsonl` | `ours-chat` | a plain chat: compressed full copies, patches, compressed and plain pending writes |
| `delta.jsonl` | `ours-delta` | a `DeltaChannel` chat: compressed deltas in `checkpoint_writes`, no `messages` blob |
| `subgraph.jsonl` | `ours-subgraph` | a compiled subgraph node: patches inside `child:<id>` namespaces too |

`tests/integration/test_stored_format.py` builds each file's database at the migration versions
it records, inserts the rows, runs HEAD's `setup()`, and asserts every read equals the
recorded one. From 1.0.0rc1 on this corpus is the on-disk format's regression guard: a
failure means HEAD cannot read what a released version stored. Fix the reader; never
regenerate these files to make the test pass. A deliberate new format adds files beside
these and keeps the old ones.

To add a scenario, add it to `_SCENARIOS` in `generate.py` and run, from the repository root
(needs Docker):

```bash
uv run python -m tests.corpus.ours.generate
```

It writes only the scenarios whose `.jsonl` does not exist yet and never overwrites a file;
with every file present it exits with an error without starting a container.

`provenance.json` records the versions and server the rows were written with. Its top-level
fields cover `chat`, `delta` and `subgraph`, the scenarios written first; the generator adds a
later scenario under `scenarios` with those fields in each of its thread entries, and leaves
the existing entries as they are.
