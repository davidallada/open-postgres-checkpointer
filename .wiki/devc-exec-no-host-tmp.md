---
type: gotcha
title: devc exec cannot see host /tmp
description: devc exec -- python3 on a host /tmp script fails with ENOENT, because host /tmp is not mounted in the dev container; pipe the script in, or keep it in the worktree.
tags: [devcontainer, portability]
generated: {by: okf-wiki/unknown, at: 2026-12-27T01:52:19Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-14T15:33:41Z, commit: d1fbb94c12a5}
  - {by: okf-wiki/unknown, at: 2026-12-27T01:52:19Z, commit: 460453fb9c0c}
sources:
  - {id: s1, resource: "observed on devc exec <worktree> -- ls /tmp/opc-roadmap/pr-99.md, 2026-12-14: No such file or directory, rc=2 while the file existed on the host", title: Host /tmp file is absent inside the dev container}
  - {id: s2, resource: "observed on echo stdin-ok | devc exec <main checkout> -- cat, 2026-12-26: nothing with the old devc, stdin-ok with the fixed one", title: Piped stdin reaches the container again}
  - {id: s3, resource: .devcontainer/devcontainer.json, title: "Mounts bind only the workspace folder and the listed .devcontainer and cache paths, not host /tmp"}
---

# devc exec cannot see host /tmp

## Symptom

A script under the host's `/tmp` fails inside the container: `devc exec <worktree> -- ls /tmp/opc-roadmap/pr-99.md` returns `No such file or directory`, rc=2, although the file exists on the host[^s1].

## What fails

Any host-`/tmp` path passed to `devc exec`.

## What works

Pipe the script in, so the host reads the file: `devc exec <worktree> -- python3 - < /path/to/script.py`[^s2]. Or keep the script inside the worktree, which the container does see.

If a piped script exits 0 and prints nothing, the host has a `devc` from before 2026-12-26, which lost stdin: update the wrapper, or pass the script inline with `python3 -c "$(cat /path/to/script.py)"`.

## Why

The mounts in `.devcontainer/devcontainer.json` bind only the workspace folder, the `.devcontainer` helper files and the cache volumes, so host `/tmp` does not exist in the container[^s3].

## Verify

- `.devcontainer/devcontainer.json` :: `"workspaceMount"`
