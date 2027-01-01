# syntax=docker/dockerfile:1
# The gitleaks image CI's history scan runs (.github/workflows/pre-commit.yml).
# Kept as a Dockerfile only so Dependabot's docker ecosystem bumps the tag and
# digest together; nothing builds it. Prebuilt, so CI never compiles gitleaks
# from Go source the way the pre-commit hook does on a cold cache.
FROM ghcr.io/gitleaks/gitleaks:v8.30.1@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f AS gitleaks
