---
type: gotcha
title: Merging main into a PR branch can misfile CHANGELOG entries
description: "git merge origin/main into a PR branch can misfile CHANGELOG entries: a doubled ### Fixed, or after a release the entries land under the released version. Read the section after each merge."
tags: [git, ci]
triggers:
  commands: [git merge origin/main]
  paths: [CHANGELOG.md]
generated: {by: okf-wiki/unknown, at: 2026-12-23T21:17:35Z}
verified:
  - {by: okf-wiki/unknown, at: 2026-12-22T02:17:12Z, commit: 2c4103f45c06}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:17:15Z, commit: 8fb58fdc3ba4}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:17:26Z, commit: 8fb58fdc3ba4}
  - {by: okf-wiki/unknown, at: 2026-12-23T21:17:35Z, commit: 8fb58fdc3ba4}
sources:
  - {id: s1, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/147, title: "PR 147 branch merged with main; doubled ### Fixed"}
  - {id: s2, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/148, title: "PR 148 branch merged with main; doubled ### Fixed"}
  - {id: s3, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/149, title: "PR 149 branch merged with main; doubled ### Fixed"}
  - {id: s4, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/150, title: "PR 150 branch merged with main; doubled ### Fixed"}
  - {id: s5, resource: 2c4103f45c0699b984f28676e9ce49c2ede08486, title: main commit merged into the four branches}
  - {id: s6, resource: .github/workflows/release.yml, title: "release notes copied from the CHANGELOG version section; refuses a release with entries under [Unreleased]"}
  - {id: s7, resource: .pre-commit-config.yaml, title: configured pre-commit hook ids}
  - {id: s8, resource: scripts/prepare-release.sh, title: "heads the [Unreleased] entries with the version and inserts a fresh [Unreleased]"}
  - {id: s9, resource: https://github.com/davidallada/open-postgres-checkpointer/pull/192, title: PR 192 merged with main at 4943910; branch entries filed under 1.5.0}
  - {id: s10, resource: 84e3989, title: "Release v1.5.0 adds ## [1.5.0] directly under the empty ## [Unreleased]"}
  - {id: s11, resource: CONTRIBUTING.md, title: "release process: move every [Unreleased] entry under the version heading"}
---

# Merging main into a PR branch can misfile CHANGELOG entries

## Symptom

After `git merge origin/main` into a PR branch, git reports no conflict in `CHANGELOG.md`, yet the
result has two `### Fixed` headings under `## [Unreleased]`: main's, then the branch's, one after the
other[^s1][^s2][^s3][^s4]. Each was seen in the merge of main at 2c4103f[^s5] into the branches of PRs
#147–#150, on 2026-12-21. The current tips of those four branches each show one `### Fixed`
(checked with `git show <branch>:CHANGELOG.md`), so the doubled heading was not committed.

Right after a release the entries can land under the wrong version. Main's release commit added
`## [1.5.0] - 2026-12-23` directly under an empty `## [Unreleased]`[^s10]. Merging that main into
PR #192 reported "Automatic merge went well", and `git diff origin/main -- CHANGELOG.md` showed the
branch's two new entries inside the 1.5.0 section, which does not contain that change[^s9].

## What fails

- A doubled heading ships: `release.yml` copies the version's CHANGELOG section into the GitHub
  release notes[^s6], so both `### Fixed` blocks reach the release.
- Entries filed under a released version are not in `[Unreleased]`, so the next release does not
  pick them up[^s8]. The released version's notes were copied from its tagged commit[^s6], so no
  release ever names them.
- No configured pre-commit hook checks markdown headings; the hook ids are listed in
  `.pre-commit-config.yaml`[^s7].

## What works

After the merge, run `git diff origin/main -- CHANGELOG.md`. The net diff should add only the
branch's entry lines and no heading main already has. If it adds a heading, move the entry under
main's heading in a new commit.

If the entries landed under a released version, take main's file whole and re-add the branch's
entries under a fresh `## [Unreleased]` heading: `git show origin/main:CHANGELOG.md > CHANGELOG.md`.
That is what fixed PR #192[^s9]. Entries never go under `[Unreleased]` on the release PR itself,
because `release.yml` refuses a release while anything stands there[^s6][^s11].

Inferred: placing the entries of two parallel PRs at different points in the list lets them merge
without a conflict. Check it by merging two such PRs into main in turn.

## Why

Each side added its own `### Fixed` section since the merge base[^s5]. Inferred: the two additions
touch no common lines, so git kept both without a conflict. Confirm by running
`git merge-file -p` on the base, ours and theirs versions of `CHANGELOG.md`.

## Verify

- `.github/workflows/release.yml` :: `index($0, head) == 1`
- `scripts/prepare-release.sh` :: `index($0, "## [Unreleased]") == 1 { print ""; print head }`
