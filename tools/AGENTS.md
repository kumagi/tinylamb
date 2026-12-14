# `tools/` — Layer 14 standalone CLIs & regression tools

Top of the layer DAG (`check_layering.py` allows linking any lower layer).

## Key files

- `distcomp/` (`protocol.hpp`, `job_cache.hpp`, `distcomp_coord.cpp`,
  `distcomp_worker.cpp`, `distcomp.cpp`, `distcomp_job_cache_test.cpp`):
  Linux-only distributed build/test runner over `tinylamb_common` +
  `Threads::Threads`. Socket I/O enforces bounded pre-auth framing
  (`kMaxPreAuthFrameBytes`) and RAII descriptor ownership (`ScopedFd`). Build
  via CMake (`distcomp_coord`, `distcomp_worker`, `distcomp_job_cache_test`)
  rather than committing compiled binaries.
- `sql_session_regression_refresh.cpp`: `EXCLUDE_FROM_ALL` utility linking
  `tinylamb::fuzz_lib` to refresh expected outputs in committed session
  regression traces.

## Tests

- `ctest --test-dir build --output-on-failure -j -R distcomp_job_cache_test` (Linux).
