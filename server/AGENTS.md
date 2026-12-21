# `server/` — Layer 12 PostgreSQL wire protocol (Simple Query + Extended Query / Binary Format)

Top of the layer DAG; may include anything below. The runtime uses
`common/platform` event polling and sockets on Linux, macOS and Windows;
the server CMake target is not restricted to Linux.

## Key files

- `postgres_protocol.{hpp,cpp}` — thin v3 encoder/decoder: startup packet,
  auth-ok, ParameterStatus, BackendKeyData, ReadyForQuery, Error/EmptyQuery,
  RowDescription/DataRow, CommandComplete, Extended Query messages
  (`Parse`/`Bind`/`Describe`/`Execute`/`Close`, `ParseComplete`,
  `BindComplete`, `CloseComplete`, `ParameterDescription`, `NoData`,
  `PortalSuspended`), `SplitSqlStatements` (shared with the CLI so statement
  splitting never diverges). Supports both Text (`format=0`) and Binary
  (`format=1`, big-endian int8/float8/date/time/timestamp/timestamptz/interval
  + raw UTF-8 text) result formats,
  including a zero-allocation fixed-width columnar binary encoder. Startup
  advertises `standard_conforming_strings=off` because the GoogleSQL frontend
  interprets backslash escapes in string literals.
- `postgres_server.{hpp,cpp}` + `postgres_server_main.cpp` — platform event loop +
  read-worker pool (`PostgresServerOptions`: `port 54321`, `max_connections
  1024`, `max_message 16 MiB`, configurable `idle_timeout` defaulting to `3600s`
  via `--idle-timeout SECONDS` with `0` disabling the sweep, `password` via
  `TINYLAMB_SERVER_PASSWORD`, `auth_method` via `--auth-method` /
  `TINYLAMB_AUTH_METHOD` (`cleartext` or `scram-sha-256`, defaulting to
  `scram-sha-256` when `password` is non-empty), optional OpenSSL TLS
  (`SSLRequest` -> `'S'` under `TINYLAMB_HAS_OPENSSL`) via
  `--ssl-cert`/`--ssl-key` or `TINYLAMB_SSL_CERT_FILE`/`TINYLAMB_SSL_KEY_FILE`,
  `--require-tls`, `--allow-unauthenticated-remote`, `--allow-insecure-remote`,
  `force_recovery` for torn WAL tails). Executes both **`Q` (Simple Query)** and
  **Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Sync`/`Flush`)**
  with Text and Binary result formats; Extended Query binds `$1..$N` parameters
  structurally via `SqlEngine::ExecuteParameterized` (`PortalState` without
  rewriting SQL text). Unsupported frontend message types are rejected with
  `0A000`. Simple-Query, Extended-Query execute, and DML/BEGIN/COMMIT/ROLLBACK
  work may be offloaded to the shared worker pool (and streamed via
  `AppendDataRowsFromChunk`), with one in-flight task
  per session. TransactionContext ownership moves to the task and returns in
  its completion; socket lifetime and input/output buffers stay owned by epoll.
  `ReplySocket::Cancel()` uses `O(1)` `secret_to_fd_` lookup and triggers
  lock-free atomic `Transaction::Cancel()` (propagated via `CancelSignal()`).
  A ready reply up to 4 KiB may be sent nonblocking on the completing worker
  when no earlier output was queued. A shared lifetime mutex excludes close /
  descriptor reuse; partial sends return their suffix to epoll, and the
  session remains in flight until completion processing. Single-statement tasks
  publish commits on SQL workers, then hold the entire response in a separate
  durability queue until both own and observed dependency LSNs are durable.
  Read-only multi-SELECT messages share one snapshot and can defer their
  combined dependency barrier too. Partial rows before a later statement
  error retain that barrier even after abort. Explicit-block SELECT replies
  observe the same dependency barrier. Sync
  failures replace the held response with an error; never acknowledge them
  as committed. The pending-task count includes this queue for DDL admission.
  Disconnect cleanup and
  shutdown drain abort unfinished blocks on workers. The legacy
  `read_worker_threads` / `--read-workers` names configure this shared pool.
  Sessions that created a TEMP view, TEMP table, or SQL UDF via thread-local
  frontend registries (`RegistersTempObject`) stay inline on the event-loop
  thread so subsequent queries see those session-local definitions. DoS caps:
  pre-auth input 10,004 B, queued output 4 MiB,
  there is no hard 1M-row result cap; large results are governed by query memory grants. `StatusCode::kMemoryLimitExceeded`
  maps to PostgreSQL SQLSTATE `53200` (`out_of_memory`), and `kNoSpace` maps to
  `53100` (`disk_full`). An unset `read_worker_threads` uses available CPU
  concurrency via `ParallelWorkerCount` (1–128 workers).
  An explicit zero starts no worker threads: reads, DML/transactions, and
  cleanup tasks all run inline on the event loop (`53000` is only returned if a
  worker-dispatched task races with server shutdown).

Catalog changes stay on epoll and fail with SQLSTATE 55006 while a foreign
transaction block or worker task/completion/cleanup is outstanding. There is
no online-index catch-up protocol: do not remove this quiescence admission
without replacing that contract. NoWait covers row intents AND index-undo
reservation drains, so a bounded pool cannot fill with waiters whose owners'
commit messages are queued behind them.

## Contract to preserve

Simple-Query multi-statement + Extended-Query (`Parse`/`Bind`/`Describe`/
`Execute`/`Close`/`Sync`/`Flush`) + streaming responses (Text and Binary result
formats). Do not claim full PostgreSQL wire compatibility — unsupported
frontend message types are rejected with `0A000`.
Authentication & TLS: when `password` (`TINYLAMB_SERVER_PASSWORD`) is non-empty,
startup enforces either `AuthenticationCleartextPassword` (`cleartext`) or
`AuthenticationSASL` (`scram-sha-256`, default when password is set and
`--auth-method` / `TINYLAMB_AUTH_METHOD` is omitted), verified in constant time
(consecutive failures per client IP trigger exponential backoff lockout; invalid
credentials or lockout return FATAL `28P01` and close, malformed frames return
FATAL `08P01` and close). When `SSLRequest` arrives and TLS credentials
(`--ssl-cert`/`--ssl-key` or `TINYLAMB_SSL_CERT_FILE`/`TINYLAMB_SSL_KEY_FILE`)
are configured under `TINYLAMB_HAS_OPENSSL`, startup replies `'S'` and runs
non-blocking OpenSSL handshake/I/O (`--require-tls` rejects plaintext logins).
When `password` is empty, loopback listeners accept unauthenticated plaintext
connections while non-loopback listeners fail closed at `Listen()` unless
`--allow-unauthenticated-remote` (for empty password) and `--allow-insecure-remote`
(for missing TLS) are explicitly enabled.
`Execute`/`Prepare`/`PrepareParameterized`/`ExecuteParameterized` on `SqlEngine`
are the only DB entry points; no direct storage calls from here. One
registered exception: `--force`/`force_recovery` sets the process-static
`RecoveryManager::SetTornTailTruncationAllowed(true)`.
The recovery/ header is included by `postgres_server.cpp`,
`postgres_server_main.cpp`, and the CLI entry point `main.cpp` (which also
sets the flag from its own `--force` option) — that flag cannot travel
through a SQL statement, so don't infer from the contract that neither
entry point ever names a storage-layer symbol.

Test: `./build/postgres_server_test`, `postgres_protocol_test`,
`postgres_server_extra_test`.
Fuzz: `server/postgres_protocol_fuzzer.cpp` (+ `_replay`,
needs `TINYLAMB_ENABLE_FUZZ`).

A peer FIN does not discard queued Query messages: drain complete buffered
messages through worker completions before closing. EPOLL RDHUP notifications
can be stale after a worker re-arms input; read the socket rather than assuming
there are no remaining bytes. Exact certified literal reply packets can be
served directly from the receive buffer; partial/multiple frames use the
normal framing path, and continuous full-size packets yield after 32 packets.
