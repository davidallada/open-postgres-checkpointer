#!/usr/bin/env bash
# Configure GitHub repository metadata, security features, GitHub Pages, Actions
# hardening, branch/tag rulesets, and PyPI release environments for
# open-postgres-checkpointer.
#
# Idempotent: safe to re-run; updates existing rulesets, pages, and environments in place.
# Rulesets, Pages, Secret Scanning, Private Vulnerability Reporting, fork PR approval,
# and environment reviewers require the repository to be public (or GitHub Pro).
#
# Usage:
#   ./scripts/configure-github-repo.sh [options]
#
# Options:
#   --repo OWNER/REPO     Target GitHub repo (default: davidallada/open-postgres-checkpointer)
#   --maintainer USER     GitHub username required to approve releases (default: davidallada)
#   --ci-runner RUNNER    Value for Actions variable CI_RUNNER (default: ubuntu-24.04)
#   --homepage URL        Repository website URL (default: https://<owner>.github.io/<repo>/)
#   --dry-run             Print planned changes without modifying GitHub
#   -h, --help            Show this help

set -euo pipefail

REPO="davidallada/open-postgres-checkpointer"
MAINTAINER="davidallada"
CI_RUNNER="ubuntu-24.04"
HOMEPAGE=""
DRY_RUN=false

usage() {
  sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
}

upsert_ruleset() {
  local name="$1"
  local payload="$2"

  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] upsert ruleset '${name}' on ${REPO}: ${payload}"
    return 0
  fi

  local existing_id
  existing_id=$(gh api "repos/${REPO}/rulesets" --jq ".[] | select(.name == \"${name}\") | .id" | head -n 1 || true)

  if [[ -n "${existing_id}" ]]; then
    echo "Updating ruleset '${name}' (id=${existing_id})..."
    gh api -X PUT "repos/${REPO}/rulesets/${existing_id}" --input - <<<"${payload}" >/dev/null
  else
    echo "Creating ruleset '${name}'..."
    gh api -X POST "repos/${REPO}/rulesets" --input - <<<"${payload}" >/dev/null
  fi
}

main() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo)
        REPO="${2:?--repo requires OWNER/REPO}"
        shift 2
        ;;
      --maintainer)
        MAINTAINER="${2:?--maintainer requires a GitHub username}"
        shift 2
        ;;
      --ci-runner)
        CI_RUNNER="${2:?--ci-runner requires a runner label}"
        shift 2
        ;;
      --homepage)
        HOMEPAGE="${2:?--homepage requires a URL}"
        shift 2
        ;;
      --dry-run)
        DRY_RUN=true
        shift
        ;;
      -h | --help)
        usage
        exit 0
        ;;
      *)
        echo "Unknown option: $1" >&2
        usage >&2
        exit 2
        ;;
    esac
  done

  if ! command -v gh >/dev/null 2>&1; then
    echo "error: gh CLI is required (https://cli.github.com/)" >&2
    exit 1
  fi

  gh auth status >/dev/null

  OWNER="${REPO%%/*}"
  REPO_NAME="${REPO#*/}"
  if [[ -z "${HOMEPAGE}" ]]; then
    HOMEPAGE="https://${OWNER}.github.io/${REPO_NAME}/"
  fi

  echo "Target repo:       ${REPO}"
  echo "Homepage:          ${HOMEPAGE}"
  echo "Release reviewer:  ${MAINTAINER}"
  echo "CI_RUNNER var:     ${CI_RUNNER}"
  echo "Dry run:           ${DRY_RUN}"

  MAINTAINER_ID=$(gh api "users/${MAINTAINER}" --jq '.id')
  echo "Maintainer ID:     ${MAINTAINER_ID}"

  # 1. Repo metadata, merge hygiene, and secret scanning + push protection
  REPO_PATCH_JSON=$(cat <<JSON
{
  "homepage": "${HOMEPAGE}",
  "has_issues": true,
  "has_discussions": true,
  "has_wiki": false,
  "delete_branch_on_merge": true,
  "security_and_analysis": {
    "secret_scanning": { "status": "enabled" },
    "secret_scanning_push_protection": { "status": "enabled" }
  }
}
JSON
  )

  TOPICS_JSON='{"names":["langgraph","langchain","postgresql","postgres","checkpointer","zstd","python","asyncio"]}'

  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] PATCH repos/${REPO}: ${REPO_PATCH_JSON}"
    echo "[dry-run] PUT repos/${REPO}/topics: ${TOPICS_JSON}"
    echo "[dry-run] PUT repos/${REPO}/private-vulnerability-reporting"
    echo "[dry-run] PUT repos/${REPO}/vulnerability-alerts"
    echo "[dry-run] PUT repos/${REPO}/automated-security-fixes"
  else
    echo "Updating repository metadata, merge hygiene, and secret scanning on ${REPO}..."
    gh api -X PATCH "repos/${REPO}" --input - <<<"${REPO_PATCH_JSON}" >/dev/null

    echo "Setting repository topics..."
    gh api -X PUT "repos/${REPO}/topics" --input - <<<"${TOPICS_JSON}" >/dev/null

    echo "Enabling Private Vulnerability Reporting, Dependabot alerts, and security updates..."
    gh api -X PUT "repos/${REPO}/private-vulnerability-reporting" >/dev/null
    gh api -X PUT "repos/${REPO}/vulnerability-alerts" >/dev/null
    gh api -X PUT "repos/${REPO}/automated-security-fixes" >/dev/null
  fi

  # 2. GitHub Actions runner variable, SHA-pinning enforcement, token permissions, and fork PR approval
  ACTIONS_JSON='{"enabled":true,"allowed_actions":"all","sha_pinning_required":true}'
  WORKFLOW_TOKEN_JSON='{"default_workflow_permissions":"read","can_approve_pull_request_reviews":false}'

  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] gh variable set CI_RUNNER --body ${CI_RUNNER} --repo ${REPO}"
    echo "[dry-run] PUT repos/${REPO}/actions/permissions: ${ACTIONS_JSON}"
    echo "[dry-run] PUT repos/${REPO}/actions/permissions/workflow: ${WORKFLOW_TOKEN_JSON}"
    echo "[dry-run] PUT repos/${REPO}/actions/permissions/fork-pr-contributor-approval (approval_policy=all_external_contributors)"
  else
    # Ensure public fork PRs run on GitHub-hosted runners rather than self-hosted runners.
    echo "Setting Actions variable CI_RUNNER=${CI_RUNNER}..."
    gh variable set CI_RUNNER --body "${CI_RUNNER}" --repo "${REPO}"

    echo "Hardening GitHub Actions permissions (SHA pinning, read-only token, fork PR approval)..."
    gh api -X PUT "repos/${REPO}/actions/permissions" --input - <<<"${ACTIONS_JSON}" >/dev/null
    gh api -X PUT "repos/${REPO}/actions/permissions/workflow" --input - <<<"${WORKFLOW_TOKEN_JSON}" >/dev/null
    gh api -X PUT "repos/${REPO}/actions/permissions/fork-pr-contributor-approval" \
      -f approval_policy="all_external_contributors" >/dev/null
  fi

  # 3. GitHub Pages (GitHub Actions workflow source, matching .github/workflows/docs.yml)
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] enable/update GitHub Pages on ${REPO} (build_type=workflow)"
  else
    echo "Configuring GitHub Pages (source: GitHub Actions workflow)..."
    if gh api "repos/${REPO}/pages" >/dev/null 2>&1; then
      gh api -X PUT "repos/${REPO}/pages" -f build_type="workflow" >/dev/null
    else
      gh api -X POST "repos/${REPO}/pages" -f build_type="workflow" >/dev/null
    fi
  fi

  # 4. Protect default branch (main): PR required, no force-push/delete, CI gate required.
  # Solo-maintainer setup uses 0 approvals (GitHub does not allow self-approval) with no bypass.
  PROTECT_MAIN_JSON=$(cat <<'JSON'
{
  "name": "protect-main",
  "target": "branch",
  "enforcement": "active",
  "conditions": {
    "ref_name": {
      "include": ["~DEFAULT_BRANCH"],
      "exclude": []
    }
  },
  "rules": [
    { "type": "deletion" },
    { "type": "non_fast_forward" },
    {
      "type": "pull_request",
      "parameters": {
        "required_approving_review_count": 0,
        "dismiss_stale_reviews_on_push": true,
        "require_code_owner_review": false,
        "require_last_push_approval": false,
        "required_review_thread_resolution": true
      }
    },
    {
      "type": "required_status_checks",
      "parameters": {
        "strict_required_status_checks_policy": false,
        "required_status_checks": [
          { "context": "CI Success" },
          { "context": "pre-commit" },
          { "context": "audit" }
        ]
      }
    }
  ]
}
JSON
  )
  upsert_ruleset "protect-main" "${PROTECT_MAIN_JSON}"

  # 5. Protect v* release tags: only Repository Admin (actor_id 5) can update or delete.
  # Creation is not restricted: the release workflow's manual run creates the tag with its
  # own token, after its main-and-CI checks and before PyPI, and the pypi environment's
  # approval still gates every upload.
  PROTECT_TAGS_JSON=$(cat <<'JSON'
{
  "name": "protect-release-tags",
  "target": "tag",
  "enforcement": "active",
  "bypass_actors": [
    {
      "actor_id": 5,
      "actor_type": "RepositoryRole",
      "bypass_mode": "always"
    }
  ],
  "conditions": {
    "ref_name": {
      "include": ["refs/tags/v*"],
      "exclude": []
    }
  },
  "rules": [
    { "type": "update" },
    { "type": "deletion" }
  ]
}
JSON
  )
  upsert_ruleset "protect-release-tags" "${PROTECT_TAGS_JSON}"

  # 6. Protected environment for PyPI: v* tags (a pushed tag) and main (the release workflow's
  # manual run) only + maintainer approval gate.
  ENV_JSON=$(cat <<JSON
{
  "reviewers": [
    { "type": "User", "id": ${MAINTAINER_ID} }
  ],
  "deployment_branch_policy": {
    "protected_branches": false,
    "custom_branch_policies": true
  }
}
JSON
  )

  ENV_NAME=pypi
  if [[ "${DRY_RUN}" == "true" ]]; then
    echo "[dry-run] PUT repos/${REPO}/environments/${ENV_NAME} (v* tags + main only): ${ENV_JSON}"
  else
    echo "Configuring environment '${ENV_NAME}'..."
    gh api -X PUT "repos/${REPO}/environments/${ENV_NAME}" --input - <<<"${ENV_JSON}" >/dev/null

    for policy in "v*:tag" "main:branch"; do
      name="${policy%%:*}"
      type="${policy#*:}"
      existing_policy=$(gh api "repos/${REPO}/environments/${ENV_NAME}/deployment-branch-policies" \
        --jq ".branch_policies[] | select(.name == \"${name}\" and .type == \"${type}\") | .id" | head -n 1 || true)
      if [[ -z "${existing_policy}" ]]; then
        gh api -X POST "repos/${REPO}/environments/${ENV_NAME}/deployment-branch-policies" \
          -f name="${name}" -f type="${type}" >/dev/null
      fi
    done
  fi

  echo ""
  echo "Done. Remaining external steps (outside GitHub):"
  echo "  1. Register a Trusted Publisher on PyPI for ${REPO}:"
  echo "     workflow: release.yml, environment: pypi"
  echo "  2. Trigger docs.yml once (or push to main) to publish ${HOMEPAGE}"
}

main "$@"
