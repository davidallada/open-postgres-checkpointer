# ADR-0082 — A command whose output nobody reads exits with 141

- **Status:** Accepted (one point later amended: a command reports another error on stdout, such as a full
  disk, itself and exits with 1, since Python does not when its last flush has dropped the text)
- **Date:** 2026-12-24
- **Supersedes:** _none_
- **Authors:** project maintainers

## Context

In `opc threads | head -1`, `head` closes the pipe before the command has written everything. Python turns
that into a `BrokenPipeError`, or on Windows into an `OSError` with `EINVAL`. The command ended with a
traceback and exit code 1, or with 120 when the error came only in Python's own flush at exit. A command
that deletes ended the same way after its delete was committed, so a job took finished work for a failure.

## Decision

- **141 in place of 0.** It is the code a shell gives a program that `SIGPIPE` ended (128 + 13), as 130 is
  the one for Ctrl-C. Nothing is printed.
- **A command that changes data prints its result last.** So 141 says that all its work is done, and only the
  result was not read. `opc digest`, which changes nothing, prints as it goes and stops early.
- **A failure keeps its own code**, also when its message cannot be printed: 1, 2, or 130 for Ctrl-C. So a
  digest that had already missed a thread exits with 1. `opc export --output -` also exits with 1, since the
  bundle it wrote is incomplete.
- `opc` and the scripts `opc-calibrate`, `opc-compact` and `opc-rehydrate` do the same, through one function.

## Alternatives considered

- **Exit with 0** — rejected: a job that keeps the output would take a cut one for a whole one.
- **Exit with 1** — rejected: it says the command failed, and one that deletes did not.
- **Set `SIGPIPE` back to its default**, so that the signal ends the process — rejected: Python's documentation
  advises against it, since a socket that breaks would then end the process too, without an error message.

## Consequences

- With `set -o pipefail`, a script that cuts a command's output short sees 141, as with any other program.
- A script that took 120 or 1 for a closed pipe has to look for 141.
- Other errors on stdout, such as a full disk, are still Python's to report.

## References

- `quiet_on_closed_pipe` in `src/open_postgres_checkpointer/_console.py`, `tests/integration/test_cli.py`
- [Note on SIGPIPE](https://docs.python.org/3/library/signal.html#note-on-sigpipe) in Python's documentation
