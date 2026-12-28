# ADR-0059 — How the commands that delete are confirmed

- **Status:** Accepted (one point later superseded: `opc thin` has a dry run, by
  [ADR-0104](0104-dry-run-for-thin-and-prune.md))
- **Date:** 2026-12-23
- **Supersedes:** _none_ (extends [ADR-0051](0051-retention-by-metadata-and-thinning.md))
- **Authors:** project maintainers

## Context

`opc sweep`, `opc thin` and `opc delete` remove data that only a backup brings back. The first two
run unattended from a scheduled job, where nobody can answer a prompt. A mistyped filter or thread
ID must not delete more than was meant.

## Decision

- `opc sweep` and `opc thin` ask for no confirmation. Their required `--older-than` limits them to
  idle threads.
- `--filter` takes a JSON object with at least one key. Anything else, `{}` included, is a usage
  error (exit code 2) before a connection is opened. To take every idle thread, leave it out.
  So are a second `--filter` and a key given twice in one object: keeping only the last would
  match threads the other leaves out.
- `opc delete` takes threads whether idle or not, so it needs `--yes`. Without it, the command prints
  each thread's row count, deletes nothing and exits with code 2, the code of a usage error; a
  database error exits with 1.
- `opc thin` has no dry run, because `ext.asweep_thin` has none. Its help says so.

## Alternatives considered

- **An interactive prompt** — rejected: a job has no terminal, so it would need a flag as well.
- **Exit code 0 without `--yes`** — rejected: a script that forgot the flag would report success with
  the threads still there.
- **`{}` as "every thread"** — rejected: it is what a script with an empty variable or template
  produces, and leaving `--filter` out already says it.
- **`--yes` on `opc sweep`** — rejected: it would break the jobs that run it today.
- **One transaction per thread in `opc delete`** — rejected: a failure would leave some of the named
  threads deleted. One transaction deletes all or none.

## Consequences

- The Python API still accepts `filter={}` as no filter; only the command line refuses it.
- The row counts are read before the delete, not by it, so a run writing meanwhile makes them low.

## References

- [ADR-0019](0019-expiry-model.md), [ADR-0051](0051-retention-by-metadata-and-thinning.md)
- `src/open_postgres_checkpointer/cli.py`
