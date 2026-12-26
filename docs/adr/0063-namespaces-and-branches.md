# ADR-0063 — Reads for a thread's namespaces and branches

- **Status:** Accepted (one point later amended: the configs of a root checkpoint carry the fence token,
  by ADR-0069)
- **Date:** 2026-12-23
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

Two questions about a thread have no direct answer in LangGraph's API. Which subgraph calls did it
make? A finished call's checkpoints can be read only by its namespace, which holds a task id, and
`aget_state(subgraphs=True)` covers the current tasks. And which branches did time travel leave?
`aget_state_history` lists the checkpoints of all branches together. `alist` answers both, but
loads every value of the thread.

## Decision

We will ship two reads in `ext` ([ADR-0044](0044-ext-module.md)), each with a sync twin.
`alist_namespaces` lists a thread's namespaces, each with its latest checkpoint. `aget_branches`
returns the branches of one namespace, each by its tip: a checkpoint with no child. Both read keys
and metadata, never a stored value, through the existing primary key.

- Their configs carry no fence token, as those of `alist_threads`.
- A `prefix` matches whole names between the separators `|` and `:`, compared by bytes. Namespaces
  come in the database's text order, the order the key has.
- A checkpoint whose parent is not stored starts a branch with no fork point.

## Alternatives considered

- **A key range for `prefix`** — rejected: in a linguistic collation, names with the prefix are not
  next to each other, so a range can miss some.
- **Namespaces by time** — rejected: no index gives that order, so every page would read them all.
- **An index on the parent id** — rejected: it would cost every `put`. Grouping the namespace's keys
  finds the children without one.
- **Joining the pieces of a pruned branch** — rejected: `aprune` clears the parent id of a
  checkpoint whose parent it deletes, so nothing says which piece came before.

## Consequences

- `alist_namespaces` visits every namespace after the cursor until it has enough matches, one key
  probe each, also with a `prefix`.
- `aget_branches` reads the ids of every checkpoint in the namespace, so its cost grows with it.
- After `aprune` or `adelete_for_runs`, one branch can come back as several.

## References

- [ADR-0044](0044-ext-module.md), [ADR-0027](0027-listing-shape.md)
