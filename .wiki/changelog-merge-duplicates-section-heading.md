---
type: gotcha
title: Merging main into a PR branch can duplicate CHANGELOG section headings
description: "git merge origin/main into a PR branch can add a second ### Fixed heading to CHANGELOG [Unreleased] with no conflict; read the section after each merge."
tags: [git, ci]
triggers:
  commands: [git merge origin/main]
  paths: [CHANGELOG.md]
generated: {by: okf-wiki/unknown, at: 2026-12-22T02:17:12Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-22T02:17:12Z, commit: 2c4103f45c06}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/147, title: "PR 147 branch merged with main; doubled ### Fixed"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/148, title: "PR 148 branch merged with main; doubled ### Fixed"}
  - {id: s3, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/149, title: "PR 149 branch merged with main; doubled ### Fixed"}
  - {id: s4, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/150, title: "PR 150 branch merged with main; doubled ### Fixed"}
  - {id: s5, resource: 2c4103f45c0699b984f28676e9ce49c2ede08486, title: main commit merged into the four branches}
  - {id: s6, resource: .github/workflows/release.yml, title: release notes copied from the CHANGELOG version section}
  - {id: s7, resource: .pre-commit-config.yaml, title: configured pre-commit hook ids}
---

# Merging main into a PR branch can duplicate CHANGELOG section headings

## Symptom

After `git merge origin/main` into a PR branch, git reports no conflict in `CHANGELOG.md`, yet the
result has two `### Fixed` headings under `## [Unreleased]`: main's, then the branch's, one after the
other[^s1][^s2][^s3][^s4]. Each was seen in the merge of main at 2c4103f[^s5] into the branches of PRs
#147–#150, on 2026-12-21. The current tips of those four branches each show one `### Fixed`
(checked with `git show <branch>:CHANGELOG.md`), so the doubled heading was not committed.

## What fails

- A doubled heading ships: `release.yml` copies the version's CHANGELOG section into the GitHub
  release notes[^s6], so both `### Fixed` blocks reach the release.
- A clean merge is no sign the section is right. An earlier merge, where main had only added a
  `### Changed` section in the same place, did conflict in `CHANGELOG.md`.
- No configured pre-commit hook checks markdown headings; the hook ids are listed in
  `.pre-commit-config.yaml`[^s7].

## What works

After the merge, run `git diff origin/main -- CHANGELOG.md`. The net diff should add only the
branch's entry lines and no heading main already has. If it adds a heading, move the entry under
main's heading in a new commit.

Inferred: placing the entries of two parallel PRs at different points in the list lets them merge
without a conflict. Check it by merging two such PRs into main in turn.

## Why

Each side added its own `### Fixed` section since the merge base[^s5]. Inferred: the two additions
touch no common lines, so git kept both without a conflict. Confirm by running
`git merge-file -p` on the base, ours and theirs versions of `CHANGELOG.md`.

## Verify

- `.github/workflows/release.yml` :: `index($0, head) == 1`
