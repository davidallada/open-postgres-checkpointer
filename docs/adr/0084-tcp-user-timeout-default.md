# ADR-0084 — `tcp_user_timeout` bounds a host that vanishes before a statement is sent

- **Status:** Accepted
- **Date:** 2026-12-24
- **Supersedes:** one point of [ADR-0041](0041-default-pool-connection-check.md): that the default
  TCP keepalives bound silent network blackholes. The rest stands.
- **Authors:** project maintainers

## Context

ADR-0041 says a host that stops answering with neither FIN nor RST is bounded by the keepalive
defaults. That holds only when nothing sent is waiting for an acknowledgement. When the host
vanishes just before a save, the statement's bytes stay unacknowledged, Linux sends no keepalive
probe (`tcp(7)`), and only its retransmission limit ends the wait, many minutes later. Measured: an
`aput` was still waiting after 240 s with the defaults, and failed after 10.4 s with
`tcp_user_timeout=10000`.

## Decision

The connection defaults also set libpq's `tcp_user_timeout=60000` (milliseconds), with the rules of
the keepalive defaults: a value in the connection string or `conn_kwargs` wins, and `keepalives=0`
leaves it out. It is not set on a libpq older than 12, which refuses the option.

## Alternatives considered

- **A statement or call deadline** — would also end a slow statement on a healthy server.
- **A shorter value** — 60 s matches the idle bound of the keepalive defaults (30 s + 3 × 10 s).
- **Document it only** — leaves every default application with a save that hangs.

## Consequences

- With the defaults, a save and a statement awaiting its answer both fail after about 60 s. A long
  statement on a healthy server is not cut off: its host still acknowledges.
- Linux takes `tcp_user_timeout` over `keepalives_count`: longer keepalive settings no longer keep a
  dead or unreachable connection open past 60 s. Set `tcp_user_timeout` too, or 0 for the system's.
- The limit also covers data the other end has no room for. A server or pooler that stops reading
  for 60 s while the client still has more to send is cut off, although it is alive. Seen with a
  hand-written pipeline that sent 64 MB behind `pg_sleep`. The saver's own pipelines send little, and
  48 MB saves behind a held lock were not cut off.
- libpq ignores the option on Unix-domain sockets and on systems without `TCP_USER_TIMEOUT`, such
  as macOS and Windows.

## References

- `src/open_postgres_checkpointer/_connection.py` (`merge_conn_kwargs`)
- `tests/test_from_conn_string.py`
- [libpq connection parameters](https://www.postgresql.org/docs/current/libpq-connect.html),
  [`tcp(7)`](https://man7.org/linux/man-pages/man7/tcp.7.html)
