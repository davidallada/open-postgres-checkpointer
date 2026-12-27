# ADR-0098 — A command whose output cannot be written says so and exits with 1

- **Status:** Accepted
- **Date:** 2026-12-27
- **Supersedes:** _none_ (amends one point of [ADR-0082](0082-exit-code-141-on-a-closed-pipe.md))
- **Authors:** project maintainers

## Context

ADR-0082 left errors on stdout other than a closed pipe, such as a full disk, to Python, which reports a failed
flush at exit and exits with 120. The commands flush stdout themselves before that, to notice a closed pipe. A
flush that fails can still drop the text it held: with some 4 to 8 KB of output it did, on Python 3.11 to 3.13.
Python's own flush at exit then had nothing left to write, so nothing was reported and the command exited with 0.

Longer output failed in the write itself. That ended with a traceback and 1, in place of the exit code of a
command that had failed. With `PYTHONUNBUFFERED=1`, output that the disk took a part of was cut there and the
command exited with 0: Python ignores that an unbuffered write is cut short.

`opc digest > before.txt` on a full disk left an empty file that way, for some 45 to 85 threads. The check that
`docs/adoption.md` gives for a move compared two empty files and printed "nothing was lost", with two threads
deleted between the runs (`measured`).

## Decision

When a write to stdout or stderr, or the last flush, fails for another reason than a closed pipe, the command
writes the error to stderr in one line and exits with 1. A failure keeps its own exit code, and a closed pipe
stays as ADR-0082 decided. With `PYTHONUNBUFFERED=1` stdout gets a buffer that is written at the end of each
line, so that a write cut short is noticed.

## Alternatives considered

- **Do not flush, and leave it to Python** — rejected: a closed pipe would end with 120 and an error message
  again, which ADR-0082 set out to end.
- **Exit with 120, as Python does** — rejected: longer output already ended with 1, and 1 is the code of the
  commands' other errors.

## Consequences

- A non-blocking pipe that is full at the last flush counts as output lost. Python's flush at exit could still
  write that text, or a part of it without an error.
- Short output on a full disk exits with 1, where Python gave 120.
- A command that changes data has done its work by then, as with a closed pipe: 1 says that its result is lost.

## References

- `quiet_on_closed_pipe` in `src/open_postgres_checkpointer/_console.py`, `tests/test_cli.py`
