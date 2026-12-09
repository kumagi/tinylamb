# Contributing

## Error handling

| Situation | Mechanism |
|-----------|-----------|
| Expected failures (I/O, constraints, corrupt input) | Return `Status` / `StatusOr<T>`; use `kCorrupt` for checksum or WAL damage |
| Programmer bugs (impossible states) | `CHECK` / `CHECK_MSG` (`common/log_message.hpp`: logs `FATAL` + aborts) and `assert` in debug |
| User SQL errors | Surface through `SqlEngine::LastError()` / PostgreSQL error responses |

**Do not add new C++ exceptions** to engine code paths. `common/exc_shim.hpp`
is a deprecated transitional shim (`ExcShimCheck` / `ExcShimUnwrap`) — the one
sanctioned place where library code may still throw while unconverted callers
across `type/`, `expression/`, `plan/`, and `executor/` are migrated to
`Status`/`StatusOr`. Prefer `Try*` / `StatusOr` APIs for all new code and do
not introduce new `exc_shim.hpp` usages.

## Logging

Use `LOG(LogLevel::kInfo)` (or the `INFO`/`DEBUG`/… macros). Do not introduce
new bare `FATAL`/`ERROR` integer constants outside `log_message.hpp`.

## Tests & Lint

Configure first if `build/` does not exist yet (`cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo`), then run
`cmake --build build -j && ctest --test-dir build -j$(nproc) --output-on-failure -LE scale`,
`python3 scripts/check_layering.py`, and `python3 scripts/check_ooc_invariants.py`
before opening a PR. Concurrency-sensitive changes should pass under TSAN when
available (`TINYLAMB_ENABLE_TSAN=ON`).
