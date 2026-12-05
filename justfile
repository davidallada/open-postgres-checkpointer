# No `set dotenv-load`: just also loads an ancestor's .env, so a nested worktree
# inherited its parent checkout's.

# List available recipes.
default:
    @just --list

# Install deps (all groups) and git hooks.
install: sync
    uv run pre-commit install
    uv run pre-commit install --hook-type post-checkout --hook-type post-merge

# Sync deps to the lockfile.
sync:
    uv sync --locked --all-groups

# Run unit tests.
test:
    uv run pytest

# Run integration tests (requires a Docker daemon).
test-int:
    uv run pytest tests/integration -m integration

# Run unit and integration tests with coverage and the fail-under gate (needs Docker).
coverage:
    uv run coverage run -m pytest -m "integration or not integration"
    uv run coverage report

# Lint.
lint:
    uv run ruff check .

# Lint and autofix.
lint-fix:
    uv run ruff check --fix .

# Format.
fmt:
    uv run ruff format .

# Check formatting without writing.
fmt-check:
    uv run ruff format --check .

# Type-check.
typecheck:
    uv run basedpyright

# Run the fast local gate (lint, format check, types, unit tests).
check: lint fmt-check typecheck test

# Run all pre-commit hooks.
pre-commit:
    uv run pre-commit run --all-files

# Build sdist + wheel.
build:
    uv build --no-sources

# Run a named benchmark case and print a summary (benchmarks/README.md): `--list` lists
# them; args after `--` go to the harness. Needs Docker or DATABASE_URI; no ledger
# unless --ledger.
bench-case *args:
    @uv run python benchmarks/run_all.py --case {{args}}

# Run the benchmark harnesses and write a results ledger (benchmarks/README.md): no
# args = the four-arm case, `all` = everything, a name = one harness, `--list` = list them.
# Needs a Docker daemon; each run writes benchmarks/results/<date>-<sha>/.
bench *args:
    @uv run python benchmarks/run_all.py --ledger {{args}}

# Validate every committed run record under benchmarks/results/ against its schema. Runs no
# benchmark and needs no database, so CI catches a drifted record without Postgres.
bench-check:
    @uv run python benchmarks/run_all.py --validate-ledger

# Build the docs site the way CI does (strict: warnings are errors).
docs:
    uv run --frozen --no-default-groups --group docs mkdocs build --strict

# Serve the docs with live reload.
docs-serve:
    uv run --frozen --no-default-groups --group docs mkdocs serve
