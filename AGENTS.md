# AGENTS.md

Guidance for coding agents working in **Open Postgres Checkpointer**.

This file is agent-facing. It is a starting point — ground-truth lives in code, not here.
Verify directory layout and recipe availability against `git log` and the actual
filesystem before trusting any specific claim below.

## What this is

A LangGraph checkpointer for Postgres that implements the `BaseCheckpointSaver` contract, runs on
the tables upstream's `langgraph-checkpoint-postgres` already created, and stores a changed value
as a small compressed patch against an earlier full copy instead of writing the whole value again.
It ships an async saver, a sync saver and a thread listing function
([ADR-0025](docs/adr/0025-thread-listing-only.md)).

**Read [`docs/architecture.md`](docs/architecture.md), [`docs/compatibility.md`](docs/compatibility.md)
and the decision records in [`docs/adr/`](docs/adr/README.md) before designing or implementing
anything.** A new decision gets a new ADR; a changed one is superseded, never rewritten.

A Python library. The importable package is `open_postgres_checkpointer`.
Versions, dependencies, and tool config are declared in `pyproject.toml` — read it
there, never hardcode version numbers in prose or code. The exceptions are the holds
below and citations of the upstream version a behaviour was checked against.

## Base capabilities come first — the top rule

The base capabilities — the `BaseCheckpointSaver` contract (`aput`, `aput_writes`, `aget_tuple`,
`alist`, `adelete_thread`, `acopy_thread`, `aprune` and their sync twins), the patch codec, and the
compatibility promise below — must stay rock solid. An extended capability (anything beyond that
contract: `ext/`, calibration, sweep, listing, CLI tools) never degrades or compromises them, and
correctness and speed must not suffer for it either. When the two conflict, the extension gives way.

- **Defaults stay byte-identical.** A new knob on a base path defaults to exactly the old
  behaviour; a test pins that the default writes the same rows as before.
- **Extensions sit beside the base path.** Prefer new modules and new SQL statements to editing
  ones base code runs. An edit to base code, shared SQL, a migration or an index needs its own
  justification in the PR and a benchmark under the rule below if it touches `put`/`get_tuple`.
- **Writes into shared tables keep every base invariant.** Anything that writes `checkpoints`,
  `checkpoint_blobs`, `checkpoint_writes` or an `opc_*` table — fork, import, copy — keeps head rows
  and fence tokens, patch bases and their keys, `opc_patching_off`, and stays undoable by
  `rehydrate` and cleaned up by `adelete_thread`, `aprune` and sweep. Reuse the base saver's own
  statements where they fit.
- **Extensions never weaken the base gate.** No base test loosened, skipped or deleted to make an
  extension pass; no base guarantee in `docs/` reworded down.
- **Review asks it first.** Every PR that adds an extended capability states in its body which base
  paths it touches (or "none") and why base behaviour is unchanged.

## Compatibility promise ([docs/compatibility.md](docs/compatibility.md))

- **Adopt in place.** The saver reads every row upstream's saver wrote; pointing it at an existing
  database needs no data migration.
- **Upstream cannot read what we write.** Once this saver has written to a thread, upstream's saver
  must not be used on that thread.
- **That failure must be loud.** A patch must never look to upstream like a missing channel.
- **Roll back with a command.** `rehydrate` rewrites every patch, saver-compressed copy and
  saver-compressed pending write as a plain upstream row and removes the side rows naming them, in bounded, resumable batches. It leaves the
  patching-off switch, so a saver of ours still running cannot start patching again, and the thread
  head rows, which upstream never reads
  ([ADR-0021](docs/adr/0021-rehydrate-keeps-head-rows.md)).

## Benchmark rule ([benchmarks/README.md](benchmarks/README.md#the-benchmark-rule))

Every speed or disk claim records all of: four **arms** — upstream; upstream on a `DeltaChannel`
graph; ours on the plain graph; ours on the `DeltaChannel` graph — and **both speed and disk**
(bytes per table after `VACUUM` including our side tables and indexes, `put`/`get_tuple` p50 and
p95, client CPU, peak RSS). **Fairness:** the same pool size on every arm; upstream with and without
pipeline mode; Postgres compression at its default; sequential and concurrent workloads reported
separately; planner statistics fixed (tables analysed after an untimed warm-up, plus a
never-analysed `W-delta-nostats` workload). **Provenance:** a clean commit, an uncontended host, results in the ledger
(`benchmarks/results/`); a dirty or contended run is not quoted. See `benchmarks/README.md`.

**Where to run it.** The dev host is shared with other sessions and their dev containers, and is
often IO-contended ([`.wiki/dev-host-benchmarks-io-contended.md`](.wiki/dev-host-benchmarks-io-contended.md)).
When a Coder MCP connector is available (the `coder-workspaces` skill), prefer an isolated
ephemeral workspace: template `agent-kata` (a microVM with Docker), the public repo as `git_repo`, a clean
checkout of each commit, `uv sync --all-groups`, then the run, detached, with a manifest and a
collector ([benchmarks/README.md](benchmarks/README.md#detached-runs-on-coder)): start it and hand
back rather than wait. Run one commit at a time, bring each `benchmarks/results/<run>/` directory
back, and delete the workspace, also when the run failed. The dev host read IO
`full avg10` ≈ 88 % while such a workspace read under 1 % (seen 2026-12-07).

## Work tracking

Issues are tracked on GitHub: <https://github.com/davidallada/open-postgres-checkpointer/issues>.

## Upstream reference

There is no `langgraph/` clone in this repository. Cite upstream by installed package version and path inside it (for example
`langgraph/checkpoint/postgres/base.py` in `langgraph-checkpoint-postgres` 3.3.0).

## Dependency holds

- **pytest is held at 9.1.1 in `uv.lock`** until langsmith stops calling
  `asyncio.iscoroutinefunction` (deprecated on Python 3.14; it turns into a test-collection failure).
  Re-apply with `uv lock --upgrade-package pytest==9.1.1`, never by editing the lock. Why:
  [`.wiki/langsmith-plugin-masks-py314-deprecation.md`](.wiki/langsmith-plugin-masks-py314-deprecation.md).
- `langgraph-checkpoint-postgres` is pinned to 3.3.0 in the test group; the weekly `upstream-drift`
  workflow upgrades langgraph, the checkpoint packages, psycopg, psycopg-pool and
  backports.zstd, then runs the
  vendored-migrations, contract and write-ordering checks, the corpus (and its regeneration),
  upstream's baseline conformance and this saver's own conformance against them.

## Where things live

- `src/open_postgres_checkpointer/` — package source: the async saver (`aio.py`), the sync saver
  that drives it on its own loop (`sync.py`), the async saver's synchronous methods for worker
  threads (`_bridge.py`), pool setup and connection defaults (`_connection.py`),
  thread listing (`listing.py`), every SQL
  statement it and `rehydrate` send (`_sql.py`), the patch codec and base cache (`_patch.py`),
  the rollback command (`rehydrate.py`), upstream's vendored migrations and our own ledger
  (`_migrations.py`), error types (`_errors.py`), and the opt-in extended operations (`ext/`:
  batch and channel reads in `reads.py`, channel history in `history.py`, checkpoints without values
  in `timeline.py`, what each node wrote in `steps.py`, namespaces and branches in `lineage.py`,
  thread forking in `fork.py`, export and import in `portability.py`, thinning idle threads in
  `retention.py`, archiving them before deletion in `archive.py`, deleting checkpoints by age in
  `age.py`, deleting threads by metadata in `matching.py`, database status in `status.py`, checking
  stored values in `integrity.py`, hashing a thread's content in `digest.py`, the checkpoint at a
  given time in `as_of.py`, bytes per thread in `usage.py`, head rows for threads upstream created
  after `setup()` in `heads.py`, rewinding a thread in `rewind.py`, threads waiting on an interrupt
  in `interrupts.py`; their SQL in `ext/_sql.py`, except `lineage.py`, `status.py`, `steps.py`,
  `usage.py` and `heads.py`, which hold their own;
  [ADR-0044](docs/adr/0044-ext-module.md)).
- `docs/architecture.md` — the design. `docs/compatibility.md` — the promise to adopters.
  `docs/adr/` — one record per decision. `docs/design/` — the approach comparison and benchmark write-ups.
- `benchmarks/` — the harnesses, the runner and its case table (`run_all.py`), and the ledger (`results/`).
- `tests/` — pytest suite (unit by default; integration tests are marked and deselected unless opted in).
  `tests/corpus/` — rows written by upstream's own saver, with their generator.
  `tests/integration/` — testcontainers Postgres (`OPC_POSTGRES_VERSION`, default 16), upstream's
  baseline conformance run, the corpus checks, server facts.
- `.wiki/` — internal engineering notes on non-obvious Postgres, psycopg, and LangGraph invariants.
- `pyproject.toml` — dependencies, dependency groups, and tool config (ruff, pytest, coverage);
  basedpyright's is in `pyrightconfig.json`.
- `justfile` — the task runner; every routine command has a recipe.
- Keep agent instructions in this file: a `CLAUDE.md` or `CLAUDE.local.md` makes Claude Code
  stop reading `AGENTS.md`.

## Common tasks (`just`)

Run `just` (or `just --list`) to see everything. The core loop:

- `just install` — sync all dependency groups and install git hooks.
- `just test` — run the unit suite.
- `just test-int` — run the integration suite (needs a Docker daemon).
- `just lint` / `just lint-fix` — ruff check (with autofix).
- `just fmt` / `just fmt-check` — ruff format.
- `just typecheck` — basedpyright (strict).
- `just pre-commit` — run all pre-commit hooks across the repo.
- `just docs` — strict docs build.
- `just bench-case <case>` — run a named benchmark case and print a summary (`--list` lists them).
- `just bench` / `just bench-check` — run benchmarks into the ledger / validate the ledger.

Prefer the recipe over the raw command so behavior matches CI. Run them inside the dev container.

## Compaction

When compacting, keep the list of modified files, the branch and PR in flight, and the
verification commands already run (`just test`, `just test-int`, `just lint`, `just typecheck`).

## Hard rules

These are non-negotiable.

1. **Never commit directly to `main`.** Branch, push, open a PR.
2. **Never force-push without explicit human confirmation**, and then only
   `--force-with-lease` — never bare `--force` / `-f` / `+refspec`. By default, rebase
   only unpublished work; update a published branch by merging `origin/main`.
3. **Never bypass the gate** with `--no-verify`, and never amend-then-push a
   published commit.
4. **Never merge red.** Failing lint, types, or tests block the merge — full stop.
5. **Fix the gate, not the symptom.** When a check fails, fix the underlying
   cause. Don't silence the linter, loosen a type, skip a test, or lower the
   coverage floor to make red turn green.


## Anti-Potemkin rule

Every change must be **fully wired or explicitly flagged.** Do not leave a
function defined-but-uncalled, a flag parsed-but-ignored, a branch stubbed with
`pass`/`TODO`, or a test that asserts nothing, while implying the feature works.
If something is intentionally incomplete, say so plainly in the PR and in the
code (a `TODO` with context) — never present a stub as finished.

## Ground-truth discipline

Before acting on any assumption about this repo, confirm it against reality:

- `git log` / `git status` for what actually changed and the current branch.
- The filesystem for what files and recipes actually exist.
- `pyproject.toml` for versions and configured tools.

A claim in this file, a README, or a stale comment is a hypothesis until the
code confirms it. When they conflict, the code wins — and fix the doc.
