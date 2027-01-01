# Contributing to Open Postgres Checkpointer

Thanks for contributing. This guide covers local setup, the quality gates, and the
release and ADR policies.

## Development setup

This project uses [uv](https://docs.astral.sh/uv/) for dependency management and
[just](https://just.systems/) as the task runner.

```bash
just install     # uv sync --locked --all-groups + install git hooks (pre-commit)
```

If you don't have `just`, the underlying commands are in the `justfile` (or run
`just --list` if you have it installed).

### Dev container

Open the repo in the dev container (VS Code: *Reopen in Container*) for the full
toolchain without installing anything on the host. It works from a linked `git
worktree` as well as the main checkout — see [docs/devcontainer.md](docs/devcontainer.md)
for what makes that work and the rest of the container's contract.

From the terminal, drive it with the `@devcontainers/cli` (no editor needed):

```bash
npx -y @devcontainers/cli@0.87.0 up --workspace-folder .
npx -y @devcontainers/cli@0.87.0 exec --workspace-folder . -- just test
```

Pass the **host** path to `--workspace-folder`; never prefix these with
`DOCKER_HOST=…` — the container needs the rootful daemon, which is the default.

Git over SSH in the container goes through your **host's SSH agent**; no key
file is mounted. VS Code forwards the agent itself, and for the CLI
`devcontainer.json` mounts the socket named by `SSH_AUTH_SOCK` when the container
is created — see [docs/devcontainer.md](docs/devcontainer.md#ssh). So start the
agent (with your key loaded) **before** `up`. If none is running, use the script
for your platform. The macOS / Linux one must be *sourced*, so the agent's
environment reaches your shell:

```bash
. host_setup_scripts/start-host-ssh-agent-mac-linux.sh     # macOS / Linux
./host_setup_scripts/start-host-ssh-agent-windows.ps1      # Windows (PowerShell)
```


## Quality gates

Run these locally before pushing — CI runs the same checks:

```bash
just lock-check  # uv.lock matches pyproject.toml
just lint        # ruff check
just fmt-check   # ruff format --check
just typecheck   # basedpyright (strict)
just bench-check # the benchmark ledger matches its schema
just test        # pytest
just coverage    # unit and integration tiers with the fail-under gate (needs Docker)
just docs        # strict docs build (CI runs it when docs or src change)
```

Autofix and format in place:

```bash
just lint-fix    # ruff check --fix
just fmt         # ruff format
```

Run the full pre-commit suite (the same hooks CI enforces):

```bash
just pre-commit  # pre-commit run --all-files
```

## Tests

Write tests test-first when fixing a bug (a failing test that reproduces it, then
the fix). Keep new code fully type-annotated — `basedpyright` runs in strict mode
and untyped defs will fail the gate.

Integration tests live under `tests/integration/`, are marked
`@pytest.mark.integration`, and are **deselected from the default run**. They need
a Docker daemon — run them explicitly:

```bash
just test-int        # pytest tests/integration -m integration
```

CI runs them in four processes (pytest-xdist), each with its own Postgres container; the
recipes use one. To repeat a CI failure, take the seed from the top of its log. If the file
passes alone, run the whole tier the way CI does, since the test may need the load:

```bash
uv run pytest <file> -m integration --randomly-seed=<seed>
uv run pytest -m integration -n 4 --randomly-seed=<seed>
```

## Pull requests

- Branch off the default branch (`feat/…`, `fix/…`, `chore/…`); never push to it
  directly.
- PR titles follow [Conventional Commits](https://www.conventionalcommits.org/)
  (`type(scope): summary`).
- The full gate (lint, format, typecheck, test) must pass before merge.

## Release process

A release runs `.github/workflows/release.yml`, started either by pushing a `v*` tag or
from the Actions tab with two buttons (below). To cut a release by tag:

1. Set the version in `src/open_postgres_checkpointer/__version__.py` (the build backend
   reads it from there), in PEP 440 form: `1.2.3`, or `1.2.3rc1` / `1.2.3b1` / `1.2.3a1`
   for a pre-release.
2. Add a `CHANGELOG.md` section headed `## [1.2.3]` (the version exactly; a date may
   follow, the day of the tag) and move every entry under `## [Unreleased]` into it, leaving that heading
   empty. The section becomes the GitHub Release's notes. Add the version's compare link at the end of the
   file and let the `[Unreleased]` link start at it.
3. Check what PyPI will keep for good, the metadata a version is uploaded with: the
   project URLs in `pyproject.toml` (and the links in `README.md`, which becomes the project
   page) must resolve, so the repository must be public at the owner they name before the
   first tag; for a final release, check the `Development Status` classifier too.
4. Land all of it on the default branch.
5. Tag that commit `v` plus the version and push the tag:

   ```bash
   git tag v1.2.3
   git push origin v1.2.3
   ```

Or from the Actions tab, with no tag pushed by hand:

1. **Actions → prepare release → Run workflow**, with the version (`1.2.3`, `1.2.3rc1`) or
   empty for the next patch version. It runs `scripts/prepare-release.sh` on `main`, which
   does steps 1 and 2 (run it locally to see the same edits), and pushes the result to a
   `release/v1.2.3` branch. The run's summary links to the pull request to open: open it
   (a push made by a workflow token starts no CI), check step 3, and merge it when green.
2. **Actions → release → Run workflow** on `main`, once CI on the merge commit is green.
   It releases `main` as it is, taking the version from `__version__`, and refuses a
   version that is already tagged. The run creates the `v` tag itself, after the checks
   below and before PyPI, so a run that fails earlier leaves no tag and can simply be run
   again. A run that is refused or fails at PyPI or later leaves its tag, and a new run
   would refuse the version: open the stopped run and choose **Re-run failed jobs**
   instead, which GitHub allows for 30 days after the run started.

The workflow then:

1. **check** — refuses the tag unless the tagged commit is on the default branch, the
   tag is `v` + `__version__` (a manual run: unless it runs on `main` and `v` +
   `__version__` is not yet tagged), the version has one of the forms in step 1,
   `CHANGELOG.md` has that version's section and nothing under `## [Unreleased]`, and
   `gh` is on the runner.
2. **ci** — runs `ci.yml` (lint, types, the unit suite on every Python, coverage with
   the integration tier) on the tagged commit. It also builds the wheel and sdist, once,
   with a reproducible `uv build --no-sources` (pinned via `SOURCE_DATE_EPOCH`), validates
   them with `check-wheel-contents` and `twine check --strict`, and installs them in
   isolated smoke tests across Python 3.11–3.14. Every later job uses these files. Nothing
   is attested or published unless it all passes.
   **pg-matrix** runs `pg-version-matrix.yml` beside it: the integration suite on
   PostgreSQL 15–18, where only 15 and 16 can stop the release
   ([ADR-0006](docs/adr/0006-postgres-matrix.md)).
3. **attest** — generates GitHub SLSA build provenance attestations (`actions/attest-build-provenance`)
   for the wheel and sdist, verifiable via `gh attestation verify`.
4. **tag** — on a manual run only: creates the `v` tag on the released commit.
   `protect-release-tags` restricts updating and deleting `v*` tags, not creating them
   (`scripts/configure-github-repo.sh`), so the workflow's own token can.
5. **publish-pypi** — every tag, pre-releases included: uploads to PyPI through trusted
   publishing (with automatic PEP 740 digital attestations), in the `pypi` environment.
6. **github-release** — creates the GitHub Release for the tag with the sdist, the wheel,
   `SHA256SUMS`, and the CHANGELOG section, marked a pre-release for `a`, `b` and `rc`
   versions.

No job holds an API token: PyPI trusts the workflow through OIDC. That needs, once, a
trusted publisher on PyPI for this repository, workflow `release.yml` and environment
`pypi`, and that environment on GitHub.
A version on PyPI cannot be uploaded again, so a failed build means a new version, not a
re-push of the same tag with different files.

## Architecture Decision Records (ADRs)

Material decisions about the project, its workflow, or its architecture are
recorded as ADRs under [`docs/adr/`](docs/adr/). Before re-litigating a past
decision, read the relevant ADR first.

- Write a new ADR when a decision constrains future work, closes a question
  someone might re-open, or picks among plausible alternatives.
- ADRs are **append-only**: supersede with a new ADR rather than rewriting an
  accepted one.
- Copy [`docs/adr/template.md`](docs/adr/template.md) to start. See
  [`docs/adr/README.md`](docs/adr/README.md) for numbering and status conventions.
