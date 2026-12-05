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
just lint        # ruff check
just fmt-check   # ruff format --check
just typecheck   # basedpyright (strict)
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

## Pull requests

- Branch off the default branch (`feat/…`, `fix/…`, `chore/…`); never push to it
  directly.
- PR titles follow [Conventional Commits](https://www.conventionalcommits.org/)
  (`type(scope): summary`).
- The full gate (lint, format, typecheck, test) must pass before merge.

## Release process

Releases are tag-driven: pushing a `v*` tag runs `.github/workflows/release.yml`. To cut a
release:

1. Set the version in `src/open_postgres_checkpointer/__version__.py` (the build backend
   reads it from there), in PEP 440 form: `1.2.3`, or `1.2.3rc1` / `1.2.3b1` / `1.2.3a1`
   for a pre-release.
2. Add a `CHANGELOG.md` section headed `## [1.2.3]` (the version exactly; a date may
   follow, the day of the tag) and move every entry under `## [Unreleased]` into it, leaving that heading
   empty. The section becomes the GitHub Release's notes.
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

The workflow then:

1. **build** — refuses the tag unless the tagged commit is on the default branch, the
   tag is `v` + `__version__`, the version has one of the forms in step 1,
   `CHANGELOG.md` has that version's section and nothing under `## [Unreleased]`, and
   `gh` is on the runner. Then it runs a reproducible `uv build --no-sources` (pinned via
   `SOURCE_DATE_EPOCH`) and validates the wheel and sdist with `check-wheel-contents` and
   `twine check --strict`. Every later job uses these files.
2. **ci** — runs `ci.yml` (lint, types, the unit suite on every Python, coverage with
   the integration tier, and isolated wheel/sdist install smoke tests across Python
   3.11–3.14) on the tagged commit. Nothing is attested or published unless it passes.
3. **attest** — generates GitHub SLSA build provenance attestations (`actions/attest-build-provenance`)
   for the wheel and sdist, verifiable via `gh attestation verify`.
4. **publish-testpypi** — pre-releases only (`a`, `b` or `rc` versions): uploads to
   TestPyPI through trusted publishing (with automatic PEP 740 digital attestations), in
   the `testpypi` environment.
5. **publish-pypi** — every tag, pre-releases included: uploads to PyPI through trusted
   publishing (with automatic PEP 740 digital attestations), in the `pypi` environment,
   after TestPyPI succeeded when it ran.
6. **github-release** — creates the GitHub Release for the tag with the sdist, the wheel,
   `SHA256SUMS`, and the CHANGELOG section, marked a pre-release for `a`, `b` and `rc`
   versions.

No job holds an API token: (Test)PyPI trusts the workflow through OIDC. That needs, once,
a trusted publisher on PyPI and on TestPyPI for this repository, workflow `release.yml`
and environment `pypi` / `testpypi` respectively, and those two environments on GitHub.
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
