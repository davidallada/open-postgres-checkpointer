# Upstream golden corpus

Frozen bytes written by **real upstream** `langgraph-checkpoint-postgres` (the version
in `provenance.json`) driving a real PostgreSQL 16 server, one diffable JSON-lines file per scenario in
this directory. The point: *"what does a v3 checkpoint row look like, exactly?"*
must be answerable from bytes on disk, not from memory of upstream's DDL.
It is also a regression net: the corpus tests us
against upstream *as it was on the capture date*, so if upstream changes its
on-disk shape the fixtures catch the drift (the weekly `upstream-drift` workflow
regenerates the corpus against the newest release and compares shapes).

- `generate.py` — the generator (graphs + dump). Everything here was produced by
  running it; regeneration is `uv run python tests/corpus/generate.py` (needs a
  Docker daemon for the throwaway PG16). A PR reviewer can re-run and `git diff`.
- `provenance.json` — upstream/`langgraph`/`psycopg`/server versions, capture
  timestamp, scenario → thread mapping.
- `*.jsonl` — one file per scenario. Every line is a JSON object with a `kind`
  field, `kind ∈ {migration, checkpoint, blob, write}`.

**File format.** A `checkpoint` line is the `checkpoints` row with the JSONB
columns (`checkpoint`, `metadata`) already parsed. A `blob` line is a
`checkpoint_blobs` row with the `bytea` body base64'd into `blob_b64`. A `write`
line is a `checkpoint_writes` row, `blob_b64` likewise. A `migration` line is a
`checkpoint_migrations` version. The invited reader compares these rows
column-by-column with the DDL upstream emits (the `MIGRATIONS` list in
`site-packages/langgraph/checkpoint/postgres/base.py`), or with a fresh
regeneration.

---

## Provenance (summary)

| | |
|---|---|
| upstream | `langgraph-checkpoint-postgres`, version in `provenance.json` (schema envelope `checkpoint.v = 4`) |
| langgraph | see `provenance.json` |
| server | PostgreSQL 16 (testcontainers `postgres:16`), exact build in `provenance.json` |
| captured | `provenance.json` → `generated_utc` |
| bytes inside rows | msgpack (ormsgpack) via `JsonPlusSerializer` |

Nothing in the corpus was synthesized by reading upstream's DDL; every row came
out of a live `AsyncPostgresSaver.setup()` + `StateGraph.compile(checkpointer=…)`
run in `generate.py`.

---

## The four upstream tables (DDL at the version in `provenance.json`)

```sql
CREATE TABLE checkpoints (
    thread_id            TEXT NOT NULL,
    checkpoint_ns        TEXT NOT NULL DEFAULT '',
    checkpoint_id        TEXT NOT NULL,        -- uuid6 (time-ordered, see below)
    parent_checkpoint_id TEXT,                 -- the chain link
    type                 TEXT,                 -- NULL in every row captured here
    checkpoint           JSONB NOT NULL,       -- the envelope (below)
    metadata             JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
);
CREATE TABLE checkpoint_blobs (
    thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL DEFAULT '',
    channel TEXT NOT NULL, version TEXT NOT NULL, type TEXT NOT NULL, blob BYTEA,
    PRIMARY KEY (thread_id, checkpoint_ns, channel, version)
);
CREATE TABLE checkpoint_writes (
    thread_id TEXT NOT NULL, checkpoint_ns TEXT NOT NULL DEFAULT '',
    checkpoint_id TEXT NOT NULL, task_id TEXT NOT NULL, idx INTEGER NOT NULL,
    channel TEXT NOT NULL, type TEXT, blob BYTEA NOT NULL,
    task_path TEXT NOT NULL DEFAULT '',          -- added by migration 5
    PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
);
```
`checkpoint_migrations` is just `v INTEGER PRIMARY KEY`; the captured DB has
migrations `0..9` (10 rows) in every file.

---

## What a v3 row actually contains (observed from the bytes)

### `checkpoints` — the envelope

Every captured `checkpoint` JSONB has exactly these keys (nothing else; in
particular **no `pending_sends`**, see below):

```json
{"v": 4,
 "id": "<same uuid as checkpoint_id>",
 "ts": "2026-09-01T19:53:22.754829+00:00",
 "versions_seen": {"echo": {"branch:to:echo": "0000...0002.0.974296342189844"},
                   "__input__": {}, "__start__": {"__start__": "0000...0001.0.6837841352038386"}},
 "channel_values": {},
 "channel_versions": {"messages": "0000...0003.0.44428963850408953",
                      "__start__": "0000...0002.0.974296342189844",
                      "branch:to:echo": "0000...0003.0.44428963850408953"},
 "updated_channels": ["messages"]}
```

- **`v` is 4 in every row** (upstream's *envelope* schema version — distinct from
  the "v3" storage-era shorthand the design docs use).
- `checkpoint_id` and `parent_checkpoint_id` are **time-ordered UUIDv6 strings**
  (`create_checkpoint`'s `uuid6(clock_seq=step)`; every id in the corpus has
  version nibble 6) — because they are time-ordered, `ORDER BY checkpoint_id
  DESC` really is "newest first". A chain's head is the greatest checkpoint_id. `parent_checkpoint_id` is `NULL` only for
  the thread's first (`source: input`, step -1) checkpoint; every other
  checkpoint names exactly one parent that exists in the same thread
  (verified for all 129 checkpoints in the corpus).
- **`metadata`** carries `step` (superstep counter, `-1` for the input
  checkpoint), `source` and `parents`. Observed `source` values: `input`
  (43×), `loop` (85×), `update` (1× — the `update_state`/fork scenario). The
  schema also allows `fork`; none of our graphs produced it. A `step: -1`,
  `source: input` checkpoint is the thread's root, `channel_values: {}`.
- **`channel_versions`** maps a channel name to a version string of the shape
  `<16-byte branch as 32 hex>.<int>.<epoch-nanos-float>` — three dot-separated
  parts, e.g. `00000000000000000000000000000002.0.689723988191633`. The first
  part is the per-thread branch id, the middle a monotone counter within the
  branch, the last a nanosecond timestamp. This is the string a
  `checkpoint_blobs` `version` column must match to resolve a value.
- **`channel_values`** holds channel values that are inlineable (small dicts and
  non-list scalars). List-valued channels (like `messages`) almost never appear
  here: their bytes live in `checkpoint_blobs` (below), and `channel_versions`
  is the lookup. `__start__` and per-edge `branch:to:<node>` produce
  `null`-valued entries in `channel_values` on the superstep that consumes them.
- Blob values are **not** duplicated into the envelope; there is exactly one
  canonical copy per `(channel, version)`.

### `checkpoint_blobs` — channel values, content-addressed by version

Row example (chat thread, turn N):

```json
{"kind": "blob", "thread_id": "chat-01", "checkpoint_ns": "",
 "channel": "messages", "version": "0000...00003.0.44428963850408953",
 "type": "msgpack", "blob_b64": "3AAox7U..."}
```

- `version` is the exact string the checkpoint's `channel_versions[messages]`
  carries; to read the head value you resolve the head checkpoint's
  `channel_versions[channel]` into `checkpoint_blobs`.
- `type` is the serde tag. **Only `msgpack` appears in this corpus** (the
  `JsonPlusSerializer` default); the protocol also knows `null` (a genuine
  `None`), `bytes`, `bytearray`, `json`, and `pickle` (last only with an
  explicit fallback).
- The msgpack body decodes via `JsonPlusSerializer().loads_typed((type, blob))`
  to the channel value: a `list[BaseMessage]` for `messages`, a `dict` for
  `nested`/`profile`, a `list[str]` for `results`, etc. **Round-tripping a
  decoded value through `dumps_typed` reproduces the original bytes exactly**
  (265 blobs + writes in the corpus, byte-for-byte; the corpus test asserts it).
- `null`-typed rows are stored as **0-byte** blobs (`blob_b64: ""`) — they
  represent `None`.

### `checkpoint_writes` — pending writes per (checkpoint, task)

```json
{"kind": "write", "thread_id": "chat-01", "checkpoint_ns": "",
 "checkpoint_id": "1f1a63ec-9b65-62f3-bfff-fb48e600f1b0",
 "task_id": "a66992d0-1dd8-7b32-4fbb-bd1c93e92d34", "idx": 0,
 "channel": "messages", "type": "msgpack", "blob_b64": "...",
 "task_path": "~__pregel_pull, __start__"}
```

- Keyed by `(thread_id, checkpoint_ns, checkpoint_id, task_id, idx)`. `idx`
  orders writes within one task's superstep; `task_id` (uuid) identifies the
  node invocation that produced them.
- `channel` names observed across the corpus:
  - user channels (`messages`, `decision`, `subject`, `results`, `profile`,
    `nested`);
  - **edge signals** `branch:to:<node>` — written when the runtime fans out to a
    node, and `__start__` — the entry pseudo-channel;
  - the **special channels** `__interrupt__`, `__error__`, `__pregel_tasks`
    (below).
- `task_path` (migration-5 column; optional in upstream's schema but always populated
  here) describes the pushing task, e.g. `~__pregel_pull, __start__` or
  subgraph paths when a `Send` target is itself a compiled graph.
- A `branch:to:<node>` write has `type: null` (a `None` signal), 0-byte blob.

- **`checkpoint_ns` is the chain family.** The corpus spans namespaces, not just
  threads: every `checkpoints`/`checkpoint_blobs`/`checkpoint_writes` row carries
  `checkpoint_ns`, defaulting to `''` for the top-level thread. A `Send` fan-out
  to a compiled subgraph writes its tasks' checkpoints in per-invocation
  namespaces of the form `worker:<uuid>` (observed: `pregel_tasks.jsonl` has one
  `''` chain **plus five** `worker:*` chains, each with its own single root —
  `parent_checkpoint_id IS NULL`). So *"the checkpoint chain"* is really one
  family per `(thread_id, checkpoint_ns)`, and readers must walk them
  separately. The corpus test asserts one root per `(thread, ns)` and that every
  parent exists inside that same family.

### Special channels — what actually rides them

- **`__interrupt__`**: in the interrupted threads, `checkpoint_writes` has a row
  `channel: __interrupt__`, whose msgpack value decodes to
  `[Interrupt(value={'question': 'pause-here'}, id=<16-byte hex>, response_schema=None)]`
  — the list of pending human-input requests. `response_schema` arrived in
  langgraph 1.2.14; the two bodies written before it (no such field) are kept in
  `legacy/interrupts_langgraph_1_2_11.jsonl`, load-only because they no longer
  re-encode byte-for-byte. A resume supplies `RESUME` values
  (`__resume__` channel in the runtime; not present in our dumps because we
  resumed via `ainvoke(None)`/`aupdate_state`, which are driver-side).
- **`__error__`**: a node raising inside the loop persists a pending write
  `channel: __error__` whose value decodes to the string `"ValueError('boom-from-node')"`
  (an exception `repr`, **not** a structured object). The runtime's
  `__error_source_node__` `ERROR_SOURCE_NODE` marker only appears when a
  superstep routes to an error handler; our plain graph has none, so only the
  `__error__` row is present. Observation: **an errored checkpoint is persisted
  with the error as pending writes** — not a failed/absent write.
- **`__pregel_tasks`**: dynamic `Send` fan-out writes one row per Send with
  `channel: __pregel_tasks`, value decoding to
  `Send(node='worker', arg={'subject': 'job-0'})`. This is the answer to
  *"where does the pre-v4 pending-sends data actually live"*: the 3.1.2
  `checkpoint` envelope has **no `pending_sends` key** (verified: zero rows in
  the corpus carry it), and Send commands ride the `__pregel_tasks` channel in
  `checkpoint_writes` (plus a transient `__pregel_tasks` blob carrying the task
  list). An offline importer reading v3 data must reconstruct pending-sends from
  `__pregel_tasks` writes, then drop them the way v4 does.

### Delta channels (the optimized read path)

Two threads captured in `deltachannel.jsonl`:

- `delta-01` — `DeltaChannel(_messages_delta_reducer)` at default cadence
  (snapshot every 1000 updates). Result: **no `messages` blob at all** — every
  update writes `messages` deltas to `checkpoint_writes` (`channel: messages`,
  12 rows for 6 turns), `channel_versions[messages]` advances, but
  `channel_values` has **no `messages` key** and `checkpoint_blobs` has none.
  The value is reconstructed by replaying the ancestor writes through the
  reducer (`get_delta_channel_history`); a raw `aget_tuple` envelope therefore
  reports the channel as missing. `metadata` gains
  `counters_since_delta_snapshot` on those envelopes.
- `delta-02` — `snapshot_frequency=1`. Every step writes a **`_DeltaSnapshot`**
  blob: `type: msgpack`, decoding to `_DeltaSnapshot(value=<list>)`. So the same
  channel name has *two* on-disk regimes (pure delta vs periodic snapshot), and
  a reader must sniff the blob's decoded type.

### TOAST — past the threshold, not out of line

`toast_value.jsonl`: a `messages` message with an 8 KiB body of one letter. Its bytea
`octet_length` (~8 KB) is past the 2 KiB toast threshold, so Postgres compresses it, to
about 300 bytes (`pg_column_size`, measured on 16): small enough to stay in the row, with
nothing in `pg_toast`. The rows Postgres stores **out of line** are in `chat.jsonl`, whose
longer message lists do not compress that far. The corpus preserves the value as ordinary
base64 text; the test asserts a captured blob's octet length exceeds 2 KiB so a "cut
corpus" cannot silently drop the big-value row.

---

## Sizes and cuts

Total corpus: **~450 KB** (`du -cb`), dominated by `chat.jsonl` (~300 KB): its 20
turns each snapshot the *full accumulated* message list, so blob bytes grow
quadratically in turn count — that growth is intrinsic to the shape, not bloat.
Cuts made to stay near the "few hundred KB" guidance:

- toast payload reduced 64 KiB → 8 KiB (still ≫ the 2 KiB toast threshold);
- chat message bodies shortened to one token (`u{i}` / `r{i}`);
- one thread per shape (plus the delta snapshot twin), 20 chat turns (per the
  README), 5 `Send` workers.

Not captured: `source: fork` metadata (no graph here produced a literal fork
source; `update_state` produces `source: update`), `RESUME` pending writes
(we resumed driver-side), error-handler `__error_source_node__` markers, and the
`null`/`bytes`/`json`/`pickle` blob types. Regenerating with other graphs would
extend the corpus — the test only *consume*s the committed files.

## Regenerating

```bash
uv run python tests/corpus/generate.py   # needs Docker (testcontainers PG16)
git diff --stat tests/corpus
```

`generate.py` re-runs the exact graphs above into a fresh PG16 and rewrites the
`*.jsonl` and `provenance.json`. A diff after regeneration means upstream's
on-disk shape changed on your machine's version — exactly the drift signal the
corpus exists to make visible.
