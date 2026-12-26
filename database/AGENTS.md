# `database/` — Layer 6 catalog + storage bundle + txn context

Facade over everything below: DDL/catalog, statistics persistence, and the
`TransactionContext` handle that upper layers pass around.

## Key files

- `database.{hpp,cpp}` (`Database : CatalogReader`) —
  `CreateTable/DropTable/CreateIndex/GetTable/ListTables`,
  `GetOrAddFunction`, `Get/Update/RefreshStatistics`, `BeginContext` /
  `BeginReadOnlyContext`, `EmulateCrash`, `DeleteAll`. Owns 3 LSM-Tree indexes
  (`LsmIndex`, aliased as `BPlusTree`, for catalog/statistics/functions) +
  `PageStorage` + `catalog_mu_` + `schema_epoch_`. DDL calls `BumpSchemaEpoch` (plan-cache
  staleness; per-DB disjoint epoch ranges so a new DB never replays a
  destroyed predecessor's plans). `catalog_mu_` is held across the
  read→insert chain to prevent orphan page allocation on double registration.
  Catalog statistics use the split v9 layout (`TLSTMT10` meta at `<table>`,
  tagged subkeys `<table>\0C<u16_be>`, `<table>\0F`, `<table>\0S<u16_be>`,
  `<table>\0E<u16_be>`; see `docs/page_format.md`), decoded lazily after startup
  (`Database::Create` reads only `TLSTMT10` via `ReadStatisticsMeta`, failing
  closed on `kCorrupt`), cached in a `Database`-scoped byte-bounded LRU
  (256 entries / 32 MiB, leaf lock `shared_stats_cache_mu_`, cleared on
  `(schema_epoch_, last_catalog_commit_ts_)` DDL changes and invalidated
  per-table via `InvalidateSharedStatsCache` on stats commits and
  `FlushPendingStatsModificationCounts` with bounded per-table
  `(version, commit_ts)` MVCC guards) so immutable `shared_ptr`
  payloads (`row_sample_`, `HllSketch`, distributions) are shared across
  threads. `stats_freshness_mu_` is a strict leaf lock guarding Auto-ANALYZE
  freshness (`pending_auto_analyze_hint_` and `dirty_tables_hint_`).
- `page_storage.{hpp,cpp}` — owns
  `Logger/PageManager/RecoveryManager/TransactionManager/CheckpointManager`.
  **Member declaration order is load-bearing**: logger first, checkpoint
  manager last (background worker joins before members it touches die).
- `transaction_context.{hpp,cpp}` — `{Transaction, CatalogReader*,
  table/stats cache, evaluation_context_, execution_runtime_}`. Caches
  `shared_ptr<Table/Stats>` per txn; move-assign drops the cache.
- `catalog_reader.hpp` — minimal capability interface
  (`CatalogEpoch/GetTable/GetStatistics/GetOrAddFunction`) so executor state
  cannot reach DDL/crash/filesystem. `transaction_context.hpp` forward-declares
  `EvaluationContext` only — **no include edge to `expression/`** (the
  database→expression direction stays closed).

Test: `./build/catalog_test`, `database_extra_test`.

`DurableWalLSN()` exposes only Logger's successfully synced frontier (acquire
load) to the server's own/dependency reply gate. BufferedLSN and CommittedLSN
are not durability proofs. A cached requested target may lag that actual
frontier because a successful sync can cover additional bytes.
