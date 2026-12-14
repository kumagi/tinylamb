# `cloud/` — Layer 13 cloud control plane & Flock distributed runtime

Sits above `server/` (and below `tools/`) in `scripts/check_layering.py`.

## Components

- **Control plane & S3 prototype** (`README.md`, `control.py`, `service.py`,
  `sql_gateway.py`, `store.py`, `engine.py`, `import_tpch.py`, `smoke.py`,
  `import.cpp` -> `tinylamb_import`, `checkpoint.cpp`):
  manages branched PostgreSQL-catalog + S3-backed snapshots/WAL segments using
  `TINYLAMB_SERVER` and `TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC` (default `300s`).
  Prototype architecture docs live in `docs/cloud/README.md`.
- **Flock C++ distributed engine** (`flock/`):
  gRPC/Protobuf service (`flock/proto/flock.proto`: `LoadDatabase`,
  `SetTopology`, `ExecuteQuery`, `ExchangeStream`, `Shutdown`), implemented by
  `FlockCoordinator` (`flock_coordinator.{hpp,cpp}`), `FlockNodeService`
  (`flock_node.{hpp,cpp}`), `FlockExchange` (`flock_exchange.{hpp,cpp}`), and
  `flock_planner.{hpp,cpp}`. Built optionally when `Protobuf` and `gRPC` are
  found (`tinylamb::flock`, `tinylamb_flock_node`, `tinylamb_flock_coord`).

## Invariants & tests

- `FlockExchange` MUST isolate concurrent/retried queries by `ChannelKey{attempt,
  channel}` after `SetTopology` completes on all ranks (modeled in
  `tlaplus/FlockExchange.tla`).
- C++ error paths map through `Status` (`flock_proto_util.hpp`) cleanly and
  use `RunParallelTasks` + `CompletionQueue::TryCancel()` on cancellation.
- Tests: `ctest --test-dir build --output-on-failure -j -R 'tinylamb_cloud_scripts|tinylamb_offline_import|flock_cpp_test'` (and `python3 -m unittest -v cloud.cloud_scripts_test`).
