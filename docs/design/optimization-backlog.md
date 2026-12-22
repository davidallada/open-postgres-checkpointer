# Optimization backlog

Performance and allocation candidates identified during a full-package scrutiny of `src/open_postgres_checkpointer/`, with measured outcomes for every item.

Every number is tagged using the [design-notes label convention](README.md#labels-on-numbers) (`measured` vs. `inferred`). Any latency or disk claim intended for release docs still requires a full four-arm run under the benchmark rule in `benchmarks/README.md`.

---

## 1. Implemented and measured

### Wave 1 — Warm `BaseCache` `ZstdDict` reuse & hot-path allocations

| # | Optimization | Where | Measured before → after | Delta |
|---|---|---|---|---|
| 1.1 | Reuse `BaseCache`'s `ZstdDict` on warm patched `aget_tuple` reads (with Rule 1 zstd-checksum fallback to DB base) | `aio.py`, `_patch.py` | **`measured`** (1 MiB base, ×50): `4.704 ms` (`4.23 MiB` peak) → **`1.032 ms`** (`3.30 MiB` peak) | **−78.1%** (4.6× faster), −22% peak RAM |
| 1.2 | `_load_page` single-pass partition, lazy `parent_config`, in-place `channel_values` merge | `aio.py` | **`measured`** (1-row, 10 inline + 2 blobs, ×5k): `28.99 µs` → **`19.09 µs`** | **−34.1%** |
| 1.3 | `aput` single-pass channel split (no `.copy()`/`.pop()` or unchanged `blob_values`) | `aio.py` | **`measured`** (10 inline + 20 unchanged + 1 changed, ×1k): `316.29 µs` → **`162.68 µs`** | **−48.6%** |
| 1.4 | Precomputed `_PATCH_OPTIONS` / `_DECODE_PATCH_OPTIONS` & direct base keys in `Stored` | `_patch.py` | **`measured`** (3.7 KiB, ×3k): `make_patch` `25.62 µs` → **`17.44 µs`**; `decode` `4.75 µs` → **`4.03 µs`** | **−31.9% / −15.2%** |
| 1.5 | `_load_delta_history` single-pass partition & conditional sort | `aio.py` | **`measured`** (1 write + 1 seed, ×5k): `2.34 µs` → **`1.36 µs`** | **−41.9%** |
| 1.6 | `slots=True` on `ThreadInfo`, `SweepReport`, `RehydrateReport` | `listing.py`, `aio.py`, `rehydrate.py` | **`measured`**: `344 B` each → **`56 B` / `64 B` / `80 B`** | **−83.7% / −81.4% / −76.7%** |

### Wave 2 — Wire-skip cached base blobs, direct `BASES_SQL`, and `tuple_row` reads

| # | Optimization | Where | Measured before → after (Postgres 16, `force_generic_plan`) | Delta |
|---|---|---|---|---|
| 2.1 | Wire-skip cached base blobs on warm `aget_tuple` (`GET_LATEST_SKIP_SQL` / `GET_BY_ID_SKIP_SQL` when `BaseCache.scope_bases` is non-empty, with `StaleCachedBaseError` re-fetch fallback) | `_patch.py`, `_sql.py`, `aio.py` | **`measured`** (485 KiB compressed / 1.1 MiB raw base): `2.784 ms` → **`0.916 ms`** (`bad_seq=False`); cold/small reads stay on plain `GET_LATEST_SQL` (`0.666 ms`, zero regression) | **−67.1%** (3.04× faster) |
| 2.2 | `BASES_SQL` direct JSONB key extraction (`->> w.channel`) instead of `jsonb_each_text` + join | `_sql.py` | **`measured`**: narrow 5ch `0.829 ms` → **`0.600 ms`**; wide 50ch `0.723 ms` → **`0.637 ms`** | **−27.7% / −11.9%** |
| 2.3 | Positional `tuple_row` (`_fetch_tuples`) for `_read_sql` in `aget_tuple` and `alist` | `aio.py`, `listing.py`, `benchmarks/_greenfield.py` | **`measured`**: `aget_tuple(1, 20ch)` `1.836 ms` → **`1.386 ms`**; `alist(100, 2,100 rows)` `54.992 ms` → **`43.288 ms`** | **−24.5% / −21.3%** |

### Wave 3 — measured small optimizations (#49)

Each item ran interleaved against its base on one Coder workspace, six runs each; the range is the lowest to highest per-run p50.

| # | Optimization | Where | Measured before → after | Delta |
|---|---|---|---|---|
| 3.1 | `BaseCache.drop_threads` walks the `(thread_id, checkpoint_ns)` index instead of every held base | `_patch.py` | **`inferred`** (partial measurement from an uncommitted in-process script, one thread of 10 bases dropped, base `66c50f9` vs `102d5bb`): 10,000 bases held `310.8–323.6 µs` → **`20.7–28.0 µs`**; 60,000 held `2,603–2,756 µs` → **`115.8–141.2 µs`**; 100 held `5.2–6.0 µs` → `3.8–3.9 µs`. No ledger case deletes threads under a large cache, so this is a scratch measurement, not a ledger run | **−91% to −96%** with 10,000+ bases |
| 3.2 | `asweep_expired` runs its per-thread transactions on one checkout, returned between two threads whenever a client waits (#53) | `aio.py` (`asweep_expired`) | **`measured`** (`test_a_sweep_nobody_waits_on_checks_out_one_connection_for_all_its_threads`): checkouts for a sweep of N threads `1 + N` → **`2`**. On a pool that pings at each checkout (`check=AsyncConnectionPool.check_connection`) that is one round trip fewer per thread, 5 → 4 (**`inferred`**, by counting statements); `from_conn_string`'s default check sends nothing. No timing: none was taken on an uncontended host | N − 1 checkouts fewer |
| 3.3 | Delete, prune, delete-for-runs, copy and fork send the two statements that open their transaction in one pipeline (`_connection.one_round_trip`) | `aio.py`, `_connection.py` | **`inferred`**, by counting statements, `BEGIN` and `COMMIT` included: `adelete_thread` 4 round trips → **3**; `aprune(keep_last=N)` and `adelete_for_runs` 5 → **4** per thread (one more each when a `DeltaChannel` chain is walked); `acopy_thread` and `afork_thread` 5 → **4**. `test_pipelined_lifecycle.py` pins that both statements go out in pipeline mode | one round trip fewer; nothing to notice on a local server |

### Earlier pass (commit `fbda731`)

- Eliminated duplicate multi-MB `ZstdDict.dict_content` copy on first decode of an unkept base in `Stored.raw()` (**`measured`**: −68.8% on 4 MiB base).
- Drained `_scan()`'s 500-row buffer across `rehydrate` batches and removed double `frame_len()` calls (**`measured`**: −92.5% DB scans, −40.2% `frame_len` calls at 2 rows/batch).
- Skipped `Counter` on 1-row `_load_page` (`aget_tuple`), guarded `writes.sort()` for `len <= 1`, and decoded `task_id` once per pending write (**`measured`**: −26.3% on 0-write 1-row `_load_page`, −16.6% on 10-write `_load_page`).
- Built `aput_writes` `plain` fallback lazily, marked `RETAIN_DELETE_SQL`'s `kept` CTE `MATERIALIZED`, and deduplicated `sync.py`'s `_run_on()`.

---

## 2. Measured and ruled out (keep as-is)

Recorded here so these are not re-proposed without new evidence:

| Candidate | Where | Measured result / constraint | Verdict |
|---|---|---|---|
| Guard `PUT_SQL` `parent` CTE with `token_seq IS NOT NULL AND checkpoint_ns = ''` | `_sql.py` (`PUT_SQL`) | **`measured`** (Postgres 16 `EXPLAIN (ANALYZE, BUFFERS)`, `force_generic_plan`): `checkpoints_idx_loops=0` already on tokenless root puts and subgraph puts; `1` only on fenced puts | **Drop** — Postgres already short-circuits via InitPlan |
| Materialize `jsonb_each_text` once in `_read_sql` (`page_versions` + `HashAggregate` + `LEFT JOIN`) | `_sql.py` (`_read_sql`) | **`measured`** (Postgres 16, `force_generic_plan`, 20 ch/cp): `aget_tuple(1)` `0.870 ms` → `1.383 ms` (**+59% slower**); `alist(100)` `30.70 ms` → `39.51 ms` (**+29% slower**) | **Drop** — CTE materialization + join costs far more than running `jsonb_each_text` twice |
| Reuse `ZstdCompressor` (`set_pledged_input_size` + `FLUSH_FRAME`) in `_patch.compress()` | `_patch.py` (`compress`) | **`measured`** (2 KiB – 1 MiB high-entropy payloads): −2.2% to +1.0% (noise; streaming output resizing loses one-shot `ZSTD_compressBound` buffer) | **Drop** — one-shot `zstd.compress()` earns its place |
| Reuse `ZstdDecompressor` across frames in `_patch.decode()` | `_patch.py` (`decode`) | **`measured`** (`backports.zstd` / PEP 784): raises `EOFError: Already at the end of a Zstandard frame.` | **Not supported** by PEP 784 API |
| Single-pass loop in `aio.py` `_store()` instead of list comprehensions | `aio.py` (`_store`) | **`measured`**: at `n=50`, single-pass Python loop is `24.17 µs` vs. `12.17 µs` (**+98.5% slower**); at `n=5`, `2.15 µs` vs. `2.43 µs` (noise) | **Drop** — C-speed list comprehensions are faster and clearer |
| Optimize `COPY_TARGET_ROWS_SQL` row-count verification in `acopy_thread` | `_sql.py` (`COPY_TARGET_ROWS_SQL`) | **`measured`** (2,100-row thread): `2.36 ms` out of `28.79 ms` total (**8.2%**) | **Keep as-is** — small fraction of a rare operation |
| Drop the head-row `UPDATE` (or `nextval`) from an `aput_writes` whose run already holds the claim | `_sql.py` (`_put_writes_sql`) | **`measured`** ([claimed-writes-arm.md](claimed-writes-arm.md)): no `nextval` runs on that arm; the `UPDATE` is 0.023 ms and 72 B WAL; it adds 1.4 ms per call on plain-graph `W-send` with turn time unchanged. **`inferred`** (by elimination): that 1.4 ms is the fence's lock wait | **Drop** — under the default `durability="async"`, removing the wait reopens the issue #36 window (a plain read also breaks delete and sweep), and every option stops `touched_at` (needs an ADR) |
| Hold raw base bytes in `Stored._decoded` on `alist` to avoid `dict_content` copy | `_patch.py` (`Stored`) | **`measured`**: `dict_content` on 1 MiB takes `39.3 µs`; holding `raw` alongside `ZstdDict` doubles live base RAM for the entire page | **Drop** — bad RAM-for-microseconds trade |
| Positional rows for delta history (item 4.6): `aget_delta_channel_history` through `_fetch_tuples` (`e0d438a`) | `aio.py` (`aget_delta_channel_history`, `_load_delta_history`) | **`measured`** (#49; `four_arm.py --arms ours,ours-delta --ns 400 --reps 3 --ks 1`, interleaved with `66c50f9` on one Coder workspace, 6 reps each; ledgers `2026-12-13-{66c50f9,e0d438a}-i49ab{1,2}`): `ours` `W-delta` history call p50 median `16.77 ms` (reps `11.92–22.71`) → `16.74 ms` (`13.84–24.64`); its codec run `4.36 ms` (`4.09–4.50`) → `4.43 ms` (`4.20–4.70`) | **Drop** — inside the spread between reps; the statement, not row building, is the cost (#47) |
| Positional rows for the put, pending-write and base reads (item 4.6): `PUT_SQL`, `BASES_SQL`, the writes statements through `_fetch_tuples` (`4513c92`) | `aio.py` (`aput`, `_store`, `_fetch_and_encode_missing`, `aput_writes`) | **`measured`** (same runs, ledgers `2026-12-13-4513c92-i49ab{1,2}`): `ours` `W-graph` `aput` p50 median `4.76 ms` (`4.71–5.33`) → `4.64 ms` (`4.42–4.87`); `W-graph` `aput_writes` `3.36 ms` (`3.13–3.49`) → `3.29 ms` (`3.17–3.51`); `W-delta` `aput` `1.25 ms` (`1.09–1.57`) → `1.38 ms` (`1.19–1.54`) | **Drop** — inside the spread; these statements return a handful of rows. It would also move the failure-injection wrappers in `test_patch_failures.py` and `core_set.py`'s base-fetch count off `_fetch` |
| Skip read for every `aget_tuple` (item 4.3), empty skip arrays when no base is held (`eef8f99`) | `aio.py` (`aget_tuple`) | **`measured`** (same runs, ledgers `2026-12-13-eef8f99-i49ab{1,2}`): cold reads, `ours-core` `W-graph` `aget_tuple` p50 median `7.94 ms` (`7.58–9.51`) → `8.10 ms` (`7.43–8.57`), `W-delta` `8.43 ms` (`7.81–9.55`) → `8.11 ms` (`7.97–9.04`). The `ours` arm reads with its base held, so it does not take the changed path (**`inferred`**) | **Drop** — neither faster nor slower; the plain read statements stay |
| Skip the `opc_thread_head` probe on subgraph reads (`CASE WHEN checkpoint_ns = ''`, `d25a548`) | `_sql.py` (`_read_sql`) | **`inferred`** (#49; partial measurement from an uncommitted scratch script, not a ledger case: no case reads a subgraph checkpoint that exists, as benchmark 7's subgraph namespace is new each step): one subgraph checkpoint read 3,000 times per run, 6 runs each interleaved with `66c50f9` on a Coder workspace: `aget_tuple` p50 `0.568 ms` (`0.516–0.630`) → `0.555 ms` (`0.521–0.586`) | **Drop** — inside the spread |
| Do not keep a base's raw bytes in `Stored._decoded` when its `ZstdDict` is held in `_dicts` (item 4.2, `ffbd700`) | `_patch.py` (`Stored.raw`, `Stored._dict`) | **`measured`** (#49; `core_set.py --benches 3 --arms ours,ours-delta --long-steps 2000 --long-every 1000`, a 6,000-checkpoint thread read whole in pages of 100, interleaved with `66c50f9` on one Coder workspace, 6 runs each; ledgers `2026-12-13-{66c50f9,ffbd700}-i49r{1..6}`): `ours` `plain` `alist` RSS growth median `675.1 MB` (`674.8–675.4`) → `674.9 MB` (`674.0–675.3`); `aget_state_history` `515.5 MB` (`501.1–526.3`) → `505.3 MB` (`501.3–512.0`); `mixed` `aget_state_history` `1,121.3 MB` (`1,108.1–1,136.6`) → `1,107.1 MB` (`1,103.5–1,121.1`); `plain` `alist` page p50 `778.8 ms` (`773.3–857.7`) → `790.9 ms` (`781.9–908.1`) | **Drop** — medians 0.0–2.0 % lower with overlapping ranges; `mixed` history leans lower (4 of 6 runs below every base run), too small to keep. That the page's loaded objects, not its base bytes, set the peak is **`inferred`** |
| `rehydrate`'s patches pass also writes back each compressed base it fetched and decoded (item 4.5) | `rehydrate.py` (`_rewrite`, `_batch`) | **`inferred`** (exact counts from an uncommitted prototype on Postgres 16, not a ledger run): full-copy decompressions fell from 91 to 50 on 4 chat threads of 60 steps to ~100 KB (190 patches, 50 full copies), 4 to 2 on 2 threads of 30 steps near 1 MB, and 120 to 60 in the best case, 60 threads of one patch per 100 KB base. The second fetch it saves is small next to the plain bytes the run writes either way: 3.3 %, 0.8 % and 12.7 % of them. With 4 MiB batches the near-1 MB threads needed 55 batches instead of 29. Old and new were also timed interleaved and their wall times and client CPU overlapped, but on a contended host, so that settles nothing | **Drop** — on the counts: little to save, for more memory accounting and more batches. A base written back is held twice, as the patches' dictionary and as the bytes sent, so `batch_bytes` must count it twice, and a base whose patches span batches is fetched uncompressed from then on. An uncontended ledger run showing a gain would reopen it |
| Run a lifecycle transaction as one pipeline with no `BEGIN` (an implicit transaction), a delete in 1 round trip instead of 4 | `aio.py` (`aprune`) | **`measured`** (psycopg 3.3.9, Postgres 16): a deferred foreign key that fails at the pipeline's sync raises a bare `OperationalError`, not `ForeignKeyViolation`, and leaves the connection unusable; a Python exception inside the block commits | **Drop** — `opc_blob_patch`'s key to its base is deferred, and callers retry on `ForeignKeyViolation` |
| Pipeline the sweep's per-thread statements | `aio.py` (`asweep_expired`) | **`inferred`**: the delete is sent only once the lock's result is read, so no two statements can go together | **Keep as-is** |

The #49 rows' commits (`e0d438a`, `4513c92`, `eef8f99`, `d25a548`, `ffbd700`) are single-commit experiments on `66c50f9`, never merged; their SHAs name the ledger runs.

---

## 3. Deferred / architectural trade-offs (revisit only if profiling flags them)

- **Bypassing `_on_codec_thread` for small payloads (`aio.py`):** Done for `aput_writes` only, after a K=1 profile showed the hop costing more than the work ([ADR-0049](../adr/0049-small-pending-writes-on-the-event-loop.md)). `aput`, reads and history decoding still hop; inlining them stays ruled out by `aio.py` rule 5 until a profile shows their hop's cost within the ADR's loop-lag budget.
- **`asweep_expired` per-thread transaction loop (`aio.py`, `_sql.py`):** `SWEEP_DELETE_SQL` *must* run in a newer READ COMMITTED snapshot *after* `SWEEP_LOCK_SQL` acquires `FOR UPDATE SKIP LOCKED`, so they cannot be merged into one statement. Batching multiple threads into one transaction widens lock hold time and `ForeignKeyViolation` rollback blast radius; bounded concurrency or pipelining is only worth adding if expiry backlog throughput becomes a real bottleneck.
- **Bounded concurrency for `aprune` / `adelete_for_runs` (`aio.py`):** Per-thread sequential execution avoids starving live graph traffic on a shared pool; only revisit if bulk pruning latency matters.
- **`rehydrate` trailing empty scan & I/O–CPU overlap (`rehydrate.py`):** One-shot rollback tool; skipping the trailing empty scan saves at most 3 queries total, and prefetching would double live decoded memory against `batch_bytes`.

---

## 4. Proposed, not yet measured (package review, 2026-12-05)

Candidates from a read-only efficiency review of `src/open_postgres_checkpointer/`. Nothing here was
measured and nothing was changed: every saving is **`inferred`**. Each row names the benchmark case
(`just bench-case <case>`) and the figure that would move it to section 1 or section 2.

| # | Candidate | Where | Expected effect (**`inferred`**) | Measure with | Open question |
|---|---|---|---|---|---|
| 4.1 | Memoize the loaded object per `(thread, ns, channel, version)` on a page, so a value several checkpoints name is deserialized once, not once per checkpoint | `aio.py` (`_load_page`, step 1: `serde.loads_typed(stored.raw(key))`) | Less client CPU on whole-history `alist` when a large channel is unchanged across N checkpoints (N `loads_typed` calls → 1) | `history`: `alist` p50 and client CPU | The tuples of a page would share one mutable object where today, as with upstream, each has its own: a behaviour change to decide before measuring |
| 4.4 | On the `ForeignKeyViolation` retry in `aput`, re-encode only the values that were patches and reuse the full copies already encoded | `aio.py` (`aput`: `_encode_values(values, {}, retry_bound)`) | Less codec-thread work on a rare path (a prune racing a writer) | `retention`: `put` p95 under the racing prune loop | Rare enough that the result may be noise |
