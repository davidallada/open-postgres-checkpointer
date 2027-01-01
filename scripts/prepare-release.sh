#!/usr/bin/env bash
# Make the version-bump edits for a release and print the new version.
#
# Usage: scripts/prepare-release.sh [VERSION]
#
# VERSION is PEP 440 as CONTRIBUTING.md documents it, with or without a leading v:
# 1.2.3, or 1.2.3a1 / 1.2.3b1 / 1.2.3rc1. Without it, the patch number of the current final version goes up by one.
# It sets __version__ and heads the [Unreleased] entries of CHANGELOG.md with
# "## [VERSION] - <today, UTC>", which leaves [Unreleased] empty.
# The compare links at the end of CHANGELOG.md get one for VERSION.
# The prepare-release workflow runs it; run it locally to see the same edits.
# Exits 2, changing nothing, when the version or CHANGELOG.md is not fit for a release.

set -euo pipefail

cd "$(dirname "$0")/.."
version_file=src/open_postgres_checkpointer/__version__.py
changelog=CHANGELOG.md

refuse() {
  echo "prepare-release: $*" >&2
  exit 2
}

current=$(sed -n 's/^__version__ = "\(.*\)"$/\1/p' "$version_file")
[[ -n "$current" ]] || refuse "no __version__ line in $version_file"

version=${1:-}
version=${version#v} # v1.2.3 is taken as 1.2.3
if [[ -z "$version" ]]; then
  [[ "$current" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]] \
    || refuse "current version $current is a pre-release; give the version to release"
  version="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((BASH_REMATCH[3] + 1))"
fi

# The same forms release.yml accepts.
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+((a|b|rc)[0-9]+)?$ ]] \
  || refuse "$version is not N.N.N or N.N.N followed by aN, bN or rcN"
[[ "$version" != "$current" ]] || refuse "$version is already the current version"
! grep -qF "## [$version]" "$changelog" || refuse "$changelog already has a ## [$version] section"
# release.yml refuses a release whose notes are empty.
awk 'index($0, "## [Unreleased]") == 1 { found = 1; next }
     found && /^## \[/ { exit }
     found && NF { entries = 1; exit }
     END { exit !entries }' "$changelog" \
  || refuse "no ## [Unreleased] entries in $changelog to release"

sed -i "s/^__version__ = \".*\"$/__version__ = \"$version\"/" "$version_file"
grep -qx "__version__ = \"$version\"" "$version_file" || refuse "could not set __version__ in $version_file"

heading="## [$version] - $(date -u +%F)"
tmp=$(mktemp)
trap 'rm -f "$tmp"' EXIT
awk -v head="$heading" -v v="$version" '
  index($0, "[Unreleased]: ") == 1 {
    link = $0
    sub(/^\[Unreleased\]/, "[" v "]", link)
    sub(/HEAD$/, "v" v, link)
    sub(/compare\/.*\.\.\.HEAD$/, "compare/v" v "...HEAD")
    print
    print link
    next
  }
  { print }
  index($0, "## [Unreleased]") == 1 { print ""; print head }' "$changelog" >"$tmp"
cat "$tmp" >"$changelog"
grep -qxF "$heading" "$changelog" || refuse "could not add $heading to $changelog"

echo "$version"
