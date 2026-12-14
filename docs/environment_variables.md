# Environment variables

Every `TINYLAMB_*` environment variable read by the code, in one place.  The
`TINYLAMB_DISABLE_*` family are A/B hatches: each turns off one default-on
fast path so a suspected optimization can be isolated without a rebuild.
They exist for debugging and benchmarking only; most change only speed (and
error timing), but a few opt-in knobs are known-incomplete and can change
results (see `TINYLAMB_SCALAR_FN_CASCADES` below). Check each entry before
using a knob in an A/B comparison or production.  Boolean hatches use different conventions: some test presence (`getenv != nullptr`), while others parse specific values such as `1` or `0`. An empty value or `0` therefore does not have one global meaning; check each entry. A few defaults are opt-out instead: `TINYLAMB_FUSE_SIBLING_AGG=0` disables that rewrite. Check the individual entry before assuming `=0` is a no-op.

## Storage / buffer pool / WAL

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_PAGE_POOL_BYTES` | Retired (ignored no-op): replaced by `TINYLAMB_MEMORY_LIMIT_BYTES` / `TINYLAMB_BUFFER_POOL_BYTES`. |
| `TINYLAMB_TLCS_MMAP_LIMIT_BYTES` | Byte threshold above which `TlcsFile` uses paged `platform::Pread` + bounded LRU cache instead of mmap resident storage (`table/tlcs_file.cpp`). Effective cap is `min(EffectiveColumnarPoolMaxBytes() / 2, env.value_or(1 GiB))` where `EffectiveColumnarPoolMaxBytes() = min(ColumnarPoolLimit(), EffectivePoolMaxBytes(kColumnar))`; values exceeding `EffectiveColumnarPoolMaxBytes() / 2` are capped to that half-pool limit. |
| `TINYLAMB_DISABLE_TLCS_STREAM_CACHE` | Presence-based A/B hatch (`table/tlcs_file.cpp`, `TlcsFile::StreamBlockCacheLimitBytes`): when set to any value (including `0` or empty string), returns `0` and disables the TLCS stream block cache. |
| `TINYLAMB_TLCS_STREAM_CACHE_BYTES` | Decimal byte cap parsed with `std::from_chars` (trimming leading/trailing ASCII whitespace and an optional leading `+`; negative, overflowing, or malformed values are ignored and fall back to the default) for the TLCS stream block cache (`table/tlcs_file.cpp`, `TlcsFile::StreamBlockCacheLimitBytes`). Bounded by the active `kColumnar` pool limit (`min(ColumnarPoolLimit(), EffectivePoolMaxBytes(kColumnar))`); default is `min(col_limit, 80% of physical RAM)`. Ignored when `TINYLAMB_DISABLE_TLCS_STREAM_CACHE` is set or `AlwaysSpillEnabled()` is active (both force `0`). |
| `TINYLAMB_DISABLE_ADAPTIVE_TLCS_READ` | Use coalesced windows by default for paged TLCS projections. Explicit direct reads still use their requested mode. |
| `TINYLAMB_AUTO_TLCS` | Automatic TLCS enablement (`database/database.cpp`, `AutoTlcsEnabled`): on by default when unset/empty; values `0`, `false`, `FALSE`, `off`, `OFF`, `no`, `NO` turn it off. |
| `TINYLAMB_ANALYZE_AUTO_TLCS` | Allow `ANALYZE` to auto-compact a table to TLCS when nonempty and not starting with `0`; `TINYLAMB_AUTO_TLCS` must also be enabled. |
| `TINYLAMB_LOG_SEGMENT_BYTES` | WAL segment size override in bytes; values below the 32 KiB page size or invalid values use the 16 MiB default. |
| `TINYLAMB_CHECKPOINT_SECONDS` | Periodic checkpoint timer interval in seconds passed from `PageStorage` to `CheckpointManager` (default `10`, parsed integer; `0` disables background checkpointing altogether — `CheckpointManager` returns before starting its worker thread or registering the LSM compaction callback, and `PageStorage::Create` skips `Start()`, leaving only explicit `WriteCheckpoint()` calls and end-of-recovery checkpoints). |
| `TINYLAMB_WAL_RETENTION_WARN_BYTES` | Warn threshold (bytes; default `64 MiB`; `0` disables the retention warning) for WAL segments pinned by long-running active transactions (`recovery/checkpoint_manager.cpp`). Also sets the background watchdog's WAL-lag checkpoint threshold to half this value (`warn_bytes >= 2 ? warn_bytes / 2 : warn_bytes`, `CheckpointManager::WalLagCheckpointBytes()`); setting `0` therefore does not disable lag checkpointing — it lowers the lag threshold to `0` so the watchdog triggers a checkpoint on every periodic tick while WAL is non-empty. |
| `TINYLAMB_DISABLE_EOR_CHECKPOINT` | Skip the end-of-recovery checkpoint. |
| `TINYLAMB_DISABLE_FASTLANES` | Any nonempty value except `0` or lowercase `false` disables FastLanes bit packing (`table/fastlanes_bitpack.cpp`). |
| `TINYLAMB_MAX_THREADS` | Optional positive integer cap on `ParallelPool` / `ParallelWorkerCount` worker threads (`common/parallel_work.cpp`). |
| `TINYLAMB_DISABLE_OPTFSST` | Any value, including `0` or an empty string, disables OptFSST and selects the legacy greedy FSST encoder (`table/pax_chunk/pax_chunk_encode.cpp`). |
| `TINYLAMB_DISABLE_OOC_FOR_BP` | Any value, including `0` or an empty string, disables frame-of-reference bit packing in spill chunks (`executor/detail/ooc/chunk_codec.cpp`). |
| `TINYLAMB_DISABLE_CRC_LANES` | Disable the 8-lane CRC32C kernel. |

## Transactions

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_WRITE_INTENT_WAIT_MS` | Write-intent wait bound override in milliseconds (default `5000`). Only takes effect when waiting is enabled (e.g. PostgreSQL server with `read_worker_threads >= 2`, which selects `kDeadlockDetect`); when `read_worker_threads < 2` (`0` or `1`, or single-threaded CLI/REPL), the server intentionally configures `kNoWait` (immediate `40001` on conflict) to prevent single-thread event-loop self-deadlock. See [`docs/lock_timeout.md`](lock_timeout.md). |
| `TINYLAMB_DDL_QUIESCENCE_TIMEOUT_MS` | Max milliseconds a DDL drop waits for table-lease quiescence before retrying as a conflict (`common/incarnation.hpp`, default `60000`; non-numeric values fall back to the default). |
| `TINYLAMB_STATEMENT_TIMEOUT_MS` | Default per-statement timeout in milliseconds (default `0` = disabled; also configurable via `Transaction::SetStatementTimeout`). |
| `TINYLAMB_DEADLOCK_POLICY` | Benchmark/test deadlock policy: `wait_die`, `wound_wait`, `deadlock_detect`/`detect`, or unset for engine default. Note: `tinylamb_server` sets `kDeadlockDetect` when `read_worker_threads >= 2` and intentionally forces `kNoWait` when `read_worker_threads < 2` (`0` or `1`) to prevent single-thread self-deadlock. |
| `TINYLAMB_DISABLE_INDEX_RESERVATION` | Index undo-space diagnostic modes: `0`=on (default), `1`=off, `2`=no shared map, `3`=no per-transaction vector, `4`=registration on with admission discount off, `5`=discount on with tree drain retry off. |
| `TINYLAMB_INTENT_NO_PROGRESS_RESET` | Enabled when set to a nonempty value other than `"0"` (`transaction/transaction_manager.cpp`): restores the entry-time write-intent deadline instead of the default no-progress reset; unset, empty, or `"0"` keeps the default. |

## Executor / planner A-B hatches (aggregation)

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_DISABLE_PARTITIONED_DICTIONARY_FOLD` | Disable owner-partitioned dictionary expression aggregation and use bounded preparation waves. |
| `TINYLAMB_DISABLE_QUOTIENT_FUSION` | Disable the fused quotient scan for grouped top-count queries, including the sampled numeric-pair route. |
| `TINYLAMB_DISABLE_TYPED_AGG` | Typed parallel stream aggregate; falls back to the generic loop. |
| `TINYLAMB_DISABLE_SLIM_AGG` | Slim SoA per-group aggregate states. |
| `TINYLAMB_DISABLE_AGG_ARENA` | int64 arena mirror of cached base relations. |
| `TINYLAMB_DISABLE_FILL_COPY` | Move-append cache fill (copy-append fallback). |
| `TINYLAMB_DISABLE_FLAT_GROUP_FOLD` | Flat-map cache-hit fold. |
| `TINYLAMB_DISABLE_HAVING_FAST` | Positional HAVING fast path. |
| `TINYLAMB_DISABLE_AGG_FILTER_PEEK` | Constant-compare peel in the typed fold. |
| `TINYLAMB_DISABLE_TYPED_CONST_PEEK` | Constant IN-list peel in the typed fold. |
| `TINYLAMB_DISABLE_REUSABLE_TYPED_AGG` | Pre-change gate: shared-table statements on the generic stream loop. |
| `TINYLAMB_DISABLE_CHUNK_COPY_APPEND` | Chunk copy-append scan path. |
| `TINYLAMB_DISABLE_FINISH_PARALLEL_FILTER` | Worker-side filter in the grouped-aggregate finish phase. |
| `TINYLAMB_DISABLE_PARALLEL_EXPRESSION_KEYS` | Bytecode-computed GROUP BY keys / aggregate args in the parallel grouped fold (plain columns only when set). |
| `TINYLAMB_DISABLE_PARALLEL_COUNT_DISTINCT` | Parallel COUNT(DISTINCT) build. |
| `TINYLAMB_DISABLE_FLAT_GROUP_MAP` | Flat open-addressing int64 group map (subquery runtime); falls back to `unordered_map`. |
| `TINYLAMB_DISABLE_AGG_COLUMN_PEEK` | Integer peek compares inside aggregation input. |
| `TINYLAMB_ENABLE_ZIPPY_TOPK` / `TINYLAMB_DISABLE_ZIPPY_TOPK` | Opt-in (default OFF) A/B hatch (`executor/detail/zippy_topk_agg.cpp`, `executor/detail/partitioned_aggregate_topk.cpp`, `executor/detail/typed_stream_aggregate_dict.cpp`): `TINYLAMB_ENABLE_ZIPPY_TOPK` enables Zippy L1-resident Top-K aggregation unless overridden by `TINYLAMB_DISABLE_ZIPPY_TOPK`. |
| `TINYLAMB_DISABLE_TLCS_DIRECT_COL_READ` | Presence-based A/B hatch (`executor/detail/partitioned_aggregate_topk.cpp`): when set to any value (including `0` or empty string), disables direct TLCS column decoding in `TryRunZippyTopKAggregate`. |
| `TINYLAMB_STRICT_SERIAL_DOUBLE_AGG` | Opt-in (default OFF) A/B hatch (`executor/detail/typed_stream_aggregate.cpp`): when set to a truthy value (`1`/`true`/`on`), forces single-threaded sequential `SUM(DOUBLE)` / `AVG(DOUBLE)` aggregation instead of deterministic worker-level Neumaier compensated parallel summation. |

## Executor / planner A-B hatches (scan / filter / join)

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_DISABLE_COLCOL_COMPARE` | Column-vs-column positional compare peel in scan filters. |
| `TINYLAMB_DISABLE_PARALLEL_RELATION_FILTER` | Parallel relation filter. |
| `TINYLAMB_DISABLE_WORKER_FILTER` | Worker-side residual filter. |
| `TINYLAMB_DISABLE_WORKER_SCAN_FILTER` | Worker-side scan filter (relational factory). |
| `TINYLAMB_DISABLE_PARALLEL_KEYED_SCAN` | Parallel keyed (index) scan. |
| `TINYLAMB_DISABLE_PARALLEL_SCAN` | Morsel `ParallelScan` for large full scans (falls back to the serial `FullScan`). Read per `EmitExecutor` call so tests can toggle it. |
| `TINYLAMB_DISABLE_INDEX_ONLY_VISIBILITY_MAP` | Index-only visibility-map fast path: a non-retained entry on a chain-free page is served from the index image (key + INCLUDE) instead of the heap. |
| `TINYLAMB_DISABLE_INDEX_SCAN_PREFETCH` | Index-scan look-ahead heap-page prefetcher (a second cursor warms the pages the serial `IndexScan` is about to fetch). |
| `TINYLAMB_DISABLE_PARALLEL_INDEX_SCAN` | ParallelIndexScan for large ascending single-range index scans (falls back to the serial `IndexScan`). |
| `TINYLAMB_DISABLE_RPT` | Any value, including `0` or an empty string, disables robust predicate transfer (`executor/pipeline_lowering.cpp`, `executor/detail/relational_rpt_transfer.cpp`). |
| `TINYLAMB_DISABLE_RPT_BACKWARD` | Any value, including `0` or an empty string, disables only the backward pass of robust predicate transfer (`executor/pipeline_lowering.cpp`, `executor/detail/relational_rpt_transfer.cpp`). |
| `TINYLAMB_DISABLE_TOKEN_HASH` | Any value, including `0` or an empty string, disables dictionary token hashes for a single VARCHAR join key (`executor/detail/columnar_join.cpp`). |
| `TINYLAMB_DISABLE_LPBOUND` | Any value, including `0` or an empty string, disables the Lp join cardinality bound at first use (`plan/implementation_rules.cpp`, cached for the process). |
| `TINYLAMB_ENABLE_SPLIT_JOIN` / `TINYLAMB_DISABLE_SPLIT_JOIN` | Opt-in (default OFF) A/B hatch (`executor/detail/split_join.cpp`, `query/sql_engine.cpp`, `query/plan_cache.hpp`): `TINYLAMB_ENABLE_SPLIT_JOIN` enables split joins (cyclic triangle SplitJoin, CSR heavy-bucket compaction, and prerequisite for `TINYLAMB_ENABLE_PER_SPLIT_PLAN`) unless overridden by `TINYLAMB_DISABLE_SPLIT_JOIN`. Values `0`, `false`, `FALSE`, `off`, `OFF`, empty, and unset are treated as false. |
| `TINYLAMB_ENABLE_PER_SPLIT_PLAN` / `TINYLAMB_DISABLE_PER_SPLIT_PLAN` | Opt-in (default OFF) A/B hatch (`executor/detail/split_join.cpp`, `query/sql_engine.cpp`, `query/plan_cache.hpp`): `TINYLAMB_ENABLE_PER_SPLIT_PLAN` enables per-split 3-table chain join planning unless overridden by `TINYLAMB_DISABLE_PER_SPLIT_PLAN`. |
| `TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN` | Presence-based A/B hatch: disable the split-vector scan fast path (`executor/relational_factory.cpp`, `executor/pipeline_lowering.cpp`, `executor/full_scan.cpp`, `executor/relational.cpp`, `executor/detail/scan_source.cpp`). |
| `TINYLAMB_DISABLE_INT_KEY_JOIN` | Fixed-width int-key fast path in the parallel hash join. |
| `TINYLAMB_DISABLE_PACKED2X32_HJ` | Disable the `kPacked2x32` two-INT64 hash-join key mode in `executor/detail/columnar_join.cpp`; two-int joins then use the multi-INT64 composite key path. |
| `TINYLAMB_DISABLE_JOIN_FLIP` | Hash-join build/probe flip. |
| `TINYLAMB_DISABLE_ORDERED_INNER_FLIP` | Presence-based A/B hatch: disable smaller-build inner join flip in `executor/detail/row_join.cpp`. |
| `TINYLAMB_DISABLE_DISTINCT_ON_TOP1` | Disable the ordered-winner fast path for `DISTINCT ON`; enabled when the value starts with `1`. |
| `TINYLAMB_DISABLE_BLOCK_KLEENE` | Disable block Kleene predicate evaluation in parallel scans when the value starts with `1` (matched by both `executor/parallel_scan.cpp` and `query/plan_cache.hpp`). |
| `TINYLAMB_DISABLE_FAST_LIKE` | Disable the literal-pattern LIKE fast path when the value starts with `1`; re-read by the explicit runtime reload helper. |
| `TINYLAMB_DISABLE_FAST_REGEX` | Disable the fast regex search path when the value starts with `1`; re-read by the explicit runtime reload helper. |
| `TINYLAMB_DISABLE_OUTER_JOIN_COUNTS` | Disable the grouped outer-join count-to-histogram rewrite; enabled when the value is nonempty and does not start with `0`. |
| `TINYLAMB_DISABLE_OUTER_OR_BRANCHES` | Disable outer-join OR-branch expansion when the value starts with `1`. |
| `TINYLAMB_DISABLE_QUALIFY_PUSHDOWN` | Disable partition-only QUALIFY-to-WHERE pushdown; enabled when the value is nonempty and does not start with `0`. |
| `TINYLAMB_DISABLE_WINDOW_DISTINCT_INVERSE` | Disable the sliding DISTINCT window inverse path when the value starts with `1`. |
| `TINYLAMB_DISABLE_OUTER_FETCH_TIES` | Disable streaming `FETCH ... WITH TIES` when set to a nonempty value not starting with `0`; unset, empty, or `0`-prefixed values keep the streaming path enabled. |
| `TINYLAMB_DISABLE_WINDOW_HALO` | Disable bounded window halo optimization (both planner rule and executor path) when set to a nonempty value not starting with `0`. |
| `TINYLAMB_DISABLE_GROUPED_JOIN_FUSION` | Grouped-join fusion. |
| `TINYLAMB_DISABLE_PARALLEL_PROBE` | Parallel hash-join probe. |
| `TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER` | Correlated-subquery domain filter. |
| `TINYLAMB_DISABLE_PREFIX_IN` | Prefix-IN predicate compilation in scan filters (falls back to the generic IN evaluation). |
| `TINYLAMB_DISABLE_SUBQUERY_FOLD` | Folding of row-independent subqueries into scan-filter constants. |
| `TINYLAMB_DISABLE_PREBUILT_MEMBERSHIP` | Prebuilt `col [NOT] IN (uncorrelated subquery)` membership set in scan filters (falls back to per-row evaluation). |
| `TINYLAMB_PREBUILT_MEMBERSHIP_DEBUG` | Trace why a membership predicate was not peeled to the prebuilt set. |
| `TINYLAMB_ENABLE_PREBUILT_SCALAR` | Opt-in prebuilt scalar apply (compile-time GROUP BY join for per-key applies); off by default because the build only pays for itself when reused. |
| `TINYLAMB_PREBUILT_SCALAR_DEBUG` | Trace why a scalar apply predicate was not peeled to the prebuilt map. |
| `TINYLAMB_DISABLE_SHARED_EXISTS_BUILD` | Sibling EXISTS/NOT EXISTS build sharing in the subquery runtime (each correlated EXISTS re-scans its base table when set). |
| `TINYLAMB_SCAN_PROJECTION` | Cascades scan-column narrowing at the iterator (projected `FullScanPlan` / scan pushdown). Default ON; set to `0`, `false`, or `off` (case-insensitive) to disable. |
| `TINYLAMB_DISABLE_TYPED_FILL` | Typed scan fill (arena publish for cache consumers); falls back to Row-shaped cache fills. |
| `TINYLAMB_DISABLE_DIRECT_TLCS_STREAM` | Presence-based A/B hatch: disable the direct 2-stage streaming TLCS-to-`ColumnarTable` scan fast path in `executor/detail/parallel_table_scan.cpp`. |
| `TINYLAMB_DISABLE_SURROGATE_CHANNEL_PIVOT` | Presence-based A/B hatch (`executor/relational_grouped_cte_joins.cpp`, `TryExecuteSurrogateChannelPivot`): when set to any value (including `0` or empty string), disables the surrogate-channel pivot fast path and falls back to generic execution. |
| `TINYLAMB_DISABLE_FUSED_HASH_PROBE_AGG` | Presence-based A/B hatch (`executor/pipeline_lowering.cpp`): when set to any value, disables the fused hash-probe-aggregate pipeline lowering fast path. |
| `TINYLAMB_ENABLE_CHUNK_COMPACTION` / `TINYLAMB_DISABLE_CHUNK_COMPACTION` | Opt-in (default OFF) A/B hatch (`executor/detail/vectorized_chunk_compactor.cpp`, `executor/detail/pipeline/pipeline_ir.cpp`): `TINYLAMB_ENABLE_CHUNK_COMPACTION` enables vectorized chunk compaction across pipeline filter stages unless overridden by `TINYLAMB_DISABLE_CHUNK_COMPACTION`. |
| `TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER` / `TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER` | Opt-in (default OFF) A/B hatch (`common/dynamic_flat_filter.cpp`, `common/runtime_filter.cpp`): `TINYLAMB_ENABLE_DYNAMIC_FLAT_FILTER` enables dynamic flat-filter fallback on runtime-filter overflow unless overridden by `TINYLAMB_DISABLE_DYNAMIC_FLAT_FILTER`. Values `0`, `false`, `FALSE`, `off`, `OFF`, empty, and unset are treated as false. |
| `TINYLAMB_DISABLE_FACTORIZED_FTREE` | Presence-based A/B hatch (`executor/detail/analytics_factorized_join.cpp`): when set to any value (including `0` or empty string), disables the FactDB factorized f-tree fast path for 3-way M:N:K scalar inner joins. |
| `TINYLAMB_DISABLE_GENERALIZED_UNNEST` | A/B hatch (`executor/detail/subquery_runtime.cpp`, `SubqueryEnvDisabled`): disables generalized correlated-subquery unnesting when set to a nonempty value not starting with `'0'`; unset, empty, or `'0'`-prefixed values keep it enabled. |
| `TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER` / `TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER` | Opt-in (default OFF) A/B hatch (`executor/detail/ooc/join_memory_planner.cpp`, `executor/detail/pipeline/pipeline_ir.cpp`): `TINYLAMB_ENABLE_JOIN_MEMORY_PLANNER` enables dynamic multi-join memory budget planning across concurrent hash joins in a pipeline unless overridden by `TINYLAMB_DISABLE_JOIN_MEMORY_PLANNER`. |
| `TINYLAMB_ENABLE_POLAR_ROUTER` / `TINYLAMB_DISABLE_POLAR_ROUTER` | Opt-in (default OFF) A/B hatch (`executor/detail/polar_adaptive_router.cpp`, `PolarRouterEnabled`): `TINYLAMB_ENABLE_POLAR_ROUTER` enables the POLAR adaptive multi-conjunct filter router unless overridden by `TINYLAMB_DISABLE_POLAR_ROUTER`. |
| `TINYLAMB_DISABLE_RPT_DYNAMIC` | Presence-based A/B hatch (`executor/detail/pipeline/ooc_hash_join_sink.cpp`, `executor/detail/relational_rpt_transfer.cpp`): when set to any value (including `0` or empty string), disables dynamic bypass adaptation on RPT runtime filters (`EnableDynamicBypass`). |

## Bytecode / expression

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_JIT_DISABLE_OPT` | Presence-based diagnostic: set to any value to omit LLVM O3 middle-end optimization for newly compiled JIT kernels. Process-wide kernel cache remains active. |
| `TINYLAMB_DISABLE_FUSED_SUM_JIT` | Use separate Filter, Project and scalar aggregate stages for eligible signed INT64 pipeline SUMs. |
| `TINYLAMB_FILTER_HASH_PROBE` | Resident signed INT64 inner join probe routing. Default `auto` samples eligible batches after 65,536 input rows. `off` uses the ordinary filter/operator path. Diagnostic `direct` and `compact` force either eligible kernel from the first batch. |
| `TINYLAMB_DISABLE_LITERAL_SEARCH_JIT` | Set to any value to use the native TLCS block precheck and row filter for literal substring predicates. |
| `TINYLAMB_DISABLE_FULL_LITERAL_MASK_JIT` | Keep the first/last byte SIMD precheck and scalar verification for short literals on AVX-512BW hosts. |
| `TINYLAMB_DISABLE_DELIMITED_CAPTURE_JIT` | Use the checked regex evaluator for anchored group keys that can be lowered to a delimited capture. |
| `TINYLAMB_DISABLE_FUSED_CAPTURE_HAVING` | Keep the ordinary two-stage aggregate for delimited capture group keys and do not collect reusable bucket proposals. |
| `TINYLAMB_DISABLE_GROUP_HASH_JIT` | Use scalar hashing and the shared bitmap for near-unique TLCS numeric-key groups. |
| `TINYLAMB_DISABLE_FAST_COMPOSE` | Any value, including `0` or an empty string, disables fast composition of branchless programs (`expression/jit.cpp`). |
| `TINYLAMB_ENABLE_TPDE_JIT` / `TINYLAMB_DISABLE_TPDE_JIT` | Opt-in (default OFF) A/B hatch (`expression/jit.cpp`): `TINYLAMB_ENABLE_TPDE_JIT` enables the ARM64 TPDE Tier-1 JIT backend unless overridden by `TINYLAMB_DISABLE_TPDE_JIT`. |
| `TINYLAMB_DISABLE_JIT_DENSE_SPLIT` | Disable the JIT dense-split path for fused grouped joins (`executor/detail/fused_grouped_join.cpp`); falls back to the non-dense grouped-join execution. |
| `TINYLAMB_DISABLE_JIT_PACKED_DEDUP` | Disable the JIT packed 2x32 radix dedup kernels for streaming grouped joins (`executor/detail/fused_grouped_join_stream.cpp`). |
| `TINYLAMB_DISABLE_JIT_RADIX_AGG` | Disable the JIT radix-key aggregate kernel in `executor/detail/fused_compact_radix.cpp`. Distinct from `TINYLAMB_DISABLE_RADIX_AGG`, which gates the non-JIT radix aggregation path. |
| `TINYLAMB_DISABLE_DICT_JIT` | Presence-based A/B hatch (`executor/detail/typed_stream_aggregate_dict.cpp`): when set to any value, disables JIT dictionary-code aggregation kernels. |
| `TINYLAMB_DICT_PARTITION_MIN_DOMAIN` | Minimum dictionary domain size (integer >= `16`, default `65536`) to trigger 2-pass radix-partitioned JIT dictionary aggregation (`executor/detail/typed_stream_aggregate_dict.cpp`). Values `< 16` or invalid values fall back to the default. |
| `TINYLAMB_DISABLE_STAGE_JIT` | Presence-based A/B hatch (`executor/pipeline_lowering.cpp`, `executor/detail/pipeline/pipeline_ops.cpp`): when set to any value, disables JIT-compiled pipeline stage kernels. |
| `TINYLAMB_DISABLE_COLLAPSED_PROBE_JIT` | Presence-based A/B hatch (`executor/detail/analytics_factorized_join.cpp`): when set to any value, disables the JIT collapsed right-join probe-aggregate kernel (`pax_collapsed_probe_agg`). |
| `TINYLAMB_DISABLE_SHARDED_DUPLICATE_SIEVE` | Keep the shared duplicate bitmap and full-key replay when the ordinal-based sharded path is eligible. |
| `TINYLAMB_DISABLE_DATE_PART_HASH_JIT` | Use ordinary timestamp extraction and mixed-key hashing for eligible UTC group keys. |
| `TINYLAMB_DISABLE_STRING_FINGERPRINT_JIT` | Use full-string hashes for eligible TLCS single-string Top-N count sweeps. |
| `TINYLAMB_DISABLE_TLCS_BOUNDARY_AGG` | Use ordinary execution for aggregates eligible for exact TLCS boundary frequencies or extrema. |
| `TINYLAMB_DISABLE_TLCS_DUPLICATE_SIEVE` | Disable duplicate screening for nearly unique numeric keys in a TLCS `ORDER BY COUNT(*) DESC LIMIT` query. |
| `TINYLAMB_JIT_DUMP_DIR` | Write optimized LLVM IR and native object files for newly compiled JIT kernels into this directory; failed diagnostic writes do not affect execution. |
| `TINYLAMB_LSM_RUN_FORMAT_V1` | Write LSM sorted-run blocks in the fixed-width v1 encoding instead of the prefix-compressed v2 (`page/page_lsm_store.cpp`, docs/page_format.md); readers accept both. A/B baseline for run size and decode cost. |
| `TINYLAMB_SEARCH_INDEX_SINGLE_PUT` | Write search-index postings as one `kLsmPut` WAL record per key instead of one `kLsmPutBatch` per row (`table/search_index.cpp`); the A/B baseline of docs/FulltextSearch.md. Index contents are identical. |
| `TINYLAMB_DISABLE_SEARCH_INDEX` | Never answer `SEARCH_SUBSTRING` from a `CREATE SEARCH INDEX` posting index (`executor/detail/scan_source.cpp`); the full scan evaluates it instead. Results are identical either way. |
| `TINYLAMB_DISABLE_BYTECODE` | Set to `1` to disable bytecode evaluation globally (AST fallback; also flips fuzz oracles). |
| `TINYLAMB_DISABLE_FILTER_ORDER` | Disable residual scan-filter predicate reordering only when the value starts with `1`; unset or other values keep the default ordering optimization. |
| `TINYLAMB_DISABLE_FAST_IN` | Process-cached A/B hatch (`expression/in_expression.cpp`): disables fast-probe `IN` list evaluation when set to a nonempty value not starting with `'0'` (e.g. `1`); unset, empty, or `'0'`-prefixed values keep it enabled. |

## Planner diagnostics

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_EXEC_ENGINE` | Select execution engine: default (unset or `!= legacy`) lowers SELECT queries through `PipelineLowering` (`executor/pipeline_lowering.hpp`) with OOC spillable sinks; `=legacy` selects the historical `EmitExecutor` tree. |
| `TINYLAMB_DISABLE_GROUPED_PIPELINE` | A/B hatch (`query/sql_engine.cpp`, `GroupedPipelineDisabled`): when set to a nonempty value other than `"0"`, disables the default grouped pipeline route (`TryLowerGroupedStatementToPipeline`); unset, empty, or `"0"` keeps it enabled. |
| `TINYLAMB_ENABLE_GROUPED_PIPELINE` | A/B hatch (`query/sql_engine.cpp`, `GroupedPipelineForced`): when set to a nonempty value other than `"0"`, forces the grouped pipeline route (`TryLowerGroupedStatementToPipeline`) even when it would otherwise not be selected; unset, empty, or `"0"` leaves selection to default heuristics. |
| `TINYLAMB_LEGACY_PLANNER` | Pre-Cascades planning heuristics. |
| `TINYLAMB_LEGACY_ESTIMATE` | Pre-blend cardinality estimation. |
| `TINYLAMB_GROUPED_ROUTE` | Unset/default prefers the relational/grouped pipeline route for grouped statements; `=cascades` selects Cascades first. |
| `TINYLAMB_RULE_STATS` | Presence-based: print Cascades rule application counters. |
| `TINYLAMB_DEBUG_DUMP_MEMO` | Dump every Cascades memo group (tag, scan filter, expression fingerprints) to stderr after exploration. Diagnostic for D1 (one group, one meaning) violations. |
| `TINYLAMB_PLAN_PROFILE` | Presence-based (any value, including `=0`, enables): prints plan-time profiling (rule wall time table, parse-subprocess and prepare-statement timings). |
| `TINYLAMB_JOIN_CARD_DEBUG` | Prints per-key selectivity inputs and hash-join orientation candidates so a collapsed estimate or a wrong build side is visible. |
| `TINYLAMB_FUSION_DEBUG` | Trace grouped-join fusion decisions. |
| `TINYLAMB_DEBUG_TLCS` | Presence-based: print TLCS columnar fast-path / partitioned-aggregate diagnostics. |
| `TINYLAMB_DEBUG_GS` | Trace GROUPING SETS routing. |
| `TINYLAMB_FOLD_TRACE` | Trace expression fold decisions in the engine. |
| `TINYLAMB_TRACE_ROUTE` | Log why `PostRewriteNeedsRelational` kept a statement on the relational route (source shape). |
| `TINYLAMB_SCALAR_FN_CASCADES` | A/B hatch (default off; requires the literal value `1`): ordinary scalar functions cross the Cascades bridge instead of forcing the relational route, and the M5+ join-core derived-table flattener fires (TPC-H Q9 reaches `GroupByFinish`). Known-incomplete: TPC-DS rank-boundary determinism and cross-product avoidance fail under it, and Q9 runs ~1.7x slower than the relational route (bridge join-order quality), so keep it off outside A/B runs. |
| `TINYLAMB_FUSE_SIBLING_AGG` | `=0` disables sibling derived-aggregate fusion in `query/select_rewrites.cpp` (`FuseSiblingDerivedAggregates`; same-group derived tables aggregated in separate members are rewritten into one fused scan). The rewrite is invoked from `query/sql_engine.cpp`. Unlike the `DISABLE_*` hatches this one is on by default and opted out with `=0`. |

## Memory / temp

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_QUERY_MEMORY_BYTES` | Per-query memory budget ceiling in bytes (`0` = unlimited sentinel): caps both legacy `QueryMemoryBudget` and Pipeline/OOC query grant requests via `QueryMemoryCoordinator::Global().MaxGrantFromEnv()` / `PipelineGrantRequestBytes()` (still clamped by the `query` pool ceiling). |
| `TINYLAMB_TEMP` | Directory for legacy `SpillFile` / `ProcessMemoryBudget::ResolveTempDirectory()` (default `std::filesystem::temp_directory_path()` unless registered DB directory overrides). |
| `TINYLAMB_TEMP_DIR` | Override directory specifically checked by `SpillStore` (`common/spill/spill_store.cpp`). |
| `TINYLAMB_MEMORY_LIMIT_BYTES` | Process-wide limit for tracked storage + columnar + query + tx memory (`ProcessMemoryBudget`). Default 16 GiB (min supported 1 GiB); `0` disables the limit; `auto` scales to half of physical memory (min 16 GiB) and lifts the fixed 4 GiB storage / 8 GiB columnar cache caps. See [ADR 0003](adr/0003-memory-budget-thresholds.md). |
| `TINYLAMB_BUFFER_POOL_BYTES` | Cap for the storage pool (resident row pages). Default `min(4 GiB, limit / 4)` when `TINYLAMB_MEMORY_LIMIT_BYTES` is positive (`limit / 4` under `auto`, or fixed `4 GiB` when `TINYLAMB_MEMORY_LIMIT_BYTES=0`). |
| `TINYLAMB_COLUMNAR_CACHE_BYTES` | Cap for the columnar cache pool. Default `min(8 GiB, limit / 2)` when `TINYLAMB_MEMORY_LIMIT_BYTES` is positive (`limit / 2` under `auto`, or fixed `8 GiB` when `TINYLAMB_MEMORY_LIMIT_BYTES=0`); the shared soft limit and other pools' floors further constrain reservations. |
| `TINYLAMB_STORAGE_FLOOR_PCT` | Minimum `M_t` percentage guaranteed for `storage` pool (default `25`). |
| `TINYLAMB_QUERY_FLOOR_PCT` | Minimum `M_t` percentage guaranteed for `query` pool (default `25`). |
| `TINYLAMB_TX_FLOOR_PCT` | Minimum `M_t` percentage guaranteed for `tx` pool (default `5`). |
| `TINYLAMB_COLUMNAR_FLOOR_PCT` | Minimum `M_t` percentage guaranteed for `columnar` pool (default `0`). |
| `TINYLAMB_GRANT_WAIT_TIMEOUT_MS` | Admission wait timeout in milliseconds for `QueryMemoryCoordinator::AcquireGrant` before failing with `kMemoryLimitExceeded` (default `30000`; `0` means no wait / fail immediately). |
| `TINYLAMB_TEMP_LIMIT_BYTES` | Maximum temporary disk bytes allowed for spill files/stores (`0` = unlimited). Exceeding it fails with `kNoSpace` ([ADR 0005](adr/0005-spill-store-placement.md)). |
| `TINYLAMB_OP_MEMORY_BYTES` | Test/diagnostic override for per-operator working memory budget `B_op` (`0` = automatic). |
| `TINYLAMB_ALWAYS_SPILL` | Any non-empty value other than exactly "0" forces out-of-core spill paths even on small inputs (string comparison, not numeric) (testing/diagnostic knob). |
| `TINYLAMB_INJECT_MEMORY_FAIL` | Countdown (`> 0`): fail the N-th memory request across TryReserve, pool reserve, and grant paths for fault-injection testing. |
| `TINYLAMB_INJECT_SPILL_IO_FAIL` | Countdown (`> 0`): fail the N-th spill I/O call for fault-injection testing. |

## Server / frontend

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_MAX_CONNECTIONS` | PostgreSQL server connection cap (`1..65536`; default `1024`). Overridden and ignored (not validated) when `--max-connections` is passed on the command line; when `--max-connections` is omitted, an invalid value causes `tinylamb_server` to exit with status 2. |
| `TINYLAMB_SERVER` | Required path to the server executable launched by `cloud/engine.py`. |
| `TINYLAMB_SERVER_PASSWORD` | Shared password required from PostgreSQL server clients via v3 cleartext authentication (`AuthenticationCleartextPassword`); unset or empty disables password auth on loopback and causes non-loopback listeners to fail closed unless `--allow-unauthenticated-remote` is passed. |
| `TINYLAMB_AUTH_METHOD` | Password authentication mechanism for PostgreSQL server clients (`server/postgres_server_main.cpp`): `cleartext` or `scram-sha-256` (defaults to `scram-sha-256` when a password is configured and `--auth-method` is omitted; invalid values exit with status `2`). |
| `TINYLAMB_SSL_CERT_FILE` | PEM certificate chain path used by PostgreSQL v3 TLS (`SSLRequest` -> `'S'`) when `--ssl-cert` is omitted (`server/postgres_server.cpp`, `server/postgres_server_main.cpp`; requires `TINYLAMB_HAS_OPENSSL` at build time and pairing with `TINYLAMB_SSL_KEY_FILE` / `--ssl-key`). |
| `TINYLAMB_SSL_KEY_FILE` | PEM private key path used by PostgreSQL v3 TLS when `--ssl-key` is omitted (`server/postgres_server.cpp`, `server/postgres_server_main.cpp`; requires pairing with `TINYLAMB_SSL_CERT_FILE` / `--ssl-cert`). |
| `TINYLAMB_CLOUD_CHECKPOINT_TIMEOUT_SEC` | Positive finite timeout in seconds (float/number, default `300`, `0 < timeout <= threading.TIMEOUT_MAX`) for the cloud checkpoint subprocess in `cloud/control.py`; invalid values raise `ValueError`. |
| `TINYLAMB_PARSE_TIMEOUT_SEC` | External GoogleSQL parse child timeout in seconds (default 5). |
| `TINYLAMB_DISABLE_AUTO_ZYGOTE` | Disable automatic GoogleSQL parser-zygote startup only when the value is exactly `1`; explicit socket or binary overrides also skip auto-start. |

## Tests / fuzzers

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_KEEP_TEST_DATABASES` | Keep the run's database artifacts for post-mortem only when the value is exactly `1`, `true`, `yes`, or `on` (case-sensitive; see `database/test_workspace_cleanup_env.cpp`). Other values, including `0`/`false`, keep cleanup enabled. |
| `TINYLAMB_ORACLE_REGRESSION_DIR` | Directory of `*.test` files replayed by `SqlOracleFuzzer.ReplayCommittedRegressionFiles`. |
| `TINYLAMB_SESSION_REGRESSION_DIR` | Session-trace regression directory (wired to `query/testdata/session_regressions/`). |
| `TINYLAMB_OOC_REGRESSION_DIR` | OOC fuzzer regression directory (wired to `query/testdata/ooc_regressions/`). |
| `TINYLAMB_GRIFFIN_REGRESSION_DIR` | Griffin-trace regression directory. |
| `TINYLAMB_AGGREGATE_REGRESSION_DIR` | Aggregate-fuzzer regression directory. |
| `TINYLAMB_SESSION_SEED` / `TINYLAMB_SESSION_ONLY_SEED` / `TINYLAMB_SESSION_REPEAT` | Session fuzzer seed selection and replay repetition. |
| `TINYLAMB_SESSION_VERBOSE` / `TINYLAMB_SESSION_DEBUG_PAGES` / `TINYLAMB_SESSION_PRED_DEBUG` / `TINYLAMB_SESSION_CHECK_QUANT` | Session fuzzer diagnostics. |
| `TINYLAMB_SESSION_ROUTE_FLIP` / `TINYLAMB_SESSION_FORCE_RELATIONAL` | Force AST/relational evaluator routing in session fuzzing. |
| `TINYLAMB_OOC_FUZZ_ONLY_SEED` / `TINYLAMB_OOC_FUZZ_SCALE` / `TINYLAMB_OOC_FUZZ_SECONDS` / `TINYLAMB_OOC_FUZZ_MINIMIZE_SECONDS` / `TINYLAMB_OOC_FUZZ_VERBOSE` / `TINYLAMB_OOC_FUZZ_EVICT_THREAD` / `TINYLAMB_OOC_FUZZ_NO_LEAK_CHECK` / `TINYLAMB_OOC_FUZZ_IGNORE` / `TINYLAMB_OOC_FUZZ_SKIP_OPS` / `TINYLAMB_OOC_FUZZ_ABORT_AFTER_FAILED_READ` / `TINYLAMB_OOC_FUZZ_OP_TIMEOUT` | OOC SQL fuzzer knobs (seed pin, iteration/time scaling, minimization timeout, verbose trace, background eviction thread toggle, leak check bypass, `;`-separated signature filter for known findings, `,`-separated op kinds the generator must not emit, roll the transaction back after a tolerated read failure, seconds one op may run in `sql_ooc_fuzzer_test` before the case fails with its trace; default 45, `0` disables). Workflow: [`ooc_fuzzing.md`](ooc_fuzzing.md). |
| `TINYLAMB_FUZZ_OOC_JOBS` / `TINYLAMB_FUZZ_OOC_SLICE_SECONDS` / `TINYLAMB_FUZZ_OOC_SESSION_SECONDS` / `TINYLAMB_FUZZ_OOC_OP_TIMEOUT` / `TINYLAMB_FUZZ_OOC_MAX_TRACES` / `TINYLAMB_FUZZ_OOC_MINIMIZE_SECONDS` / `TINYLAMB_FUZZ_OOC_KNOWN_DIR` | Read by `scripts/remote_fuzz_supervisor.sh` only: the out-of-core campaign worker on `ssh oci` (parallel sessions with 0 = off, slice length, per-session generation time, op timeout, traces kept per bucket, minimization budget, known-findings directory). Table in [`ooc_fuzzing.md`](ooc_fuzzing.md). |
| `TINYLAMB_EXPR_FUZZ_PASSES` / `TINYLAMB_EXPR_FUZZ_VERBOSE` | Expression fuzzer rewrite-pass control and tracing. |
| `TINYLAMB_FUNC_FUZZ_TRACE` | Function fuzzer tracing. |
| `TINYLAMB_FUZZ_ITERS` | In-process fuzz iteration override. |
| `TINYLAMB_FUZZ_FORCE_SCOPED_DB_CREATE_FAILURE` | Fault-injection: make `ScopedDb` create fail (quota-guard tests). |
| `TINYLAMB_CALLGRIND_MEASUREMENT` | In `tpcc_benchmark` builds with `TINYLAMB_HAS_CALLGRIND`, any non-empty value other than `0` or `false` brackets the measured benchmark window with `CALLGRIND_START_INSTRUMENTATION` / `CALLGRIND_STOP_INSTRUMENTATION` (no-op in builds without Callgrind headers). |
| `TINYLAMB_SKIP_ANALYZE` | Presence-based (any value, including `=0`, enables): skips the post-load ANALYZE pass in the TPC-H benchmark (profiling-only; statistics stay stale). |

## Server diagnostics

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_DISABLE_IO_AFFINITY` | When present, leave the PostgreSQL server I/O thread unpinned. Normally Run pins that thread to the first CPU in its inherited allowed set. SQL workers and storage threads retain the full set; synchronous SQL on I/O temporarily restores it, and Run restores the caller mask on exit. Best effort on systems that allow affinity calls. |
| `TINYLAMB_SERVER_METRICS` | When present, emit cumulative JSON counters to stderr at most once per second: monotonic timestamp, selected I/O CPU (`io_cpu`, -1 if unpinned), worker tasks/queue/execution/completion handoff ns, pending tasks, own-commit WAL waits, WAL sync calls/ns and buffered/durable bytes, active transactions and MVCC chain/snapshot gauges. Enables transaction timing. Blocking execution includes WAL wait; the deferred single-statement path reports separate durability_commands/wait_ns/batches after SQL execution. Compare deltas and subtract nested spans instead of adding them. Sync statistics count runtime segment syncs, including segment rolls, but exclude open-time sync and final shutdown fsync. |

## Additional active controls (source audit, 2026-11-11)

| Variable | Effect |
| --- | --- |
| `TINYLAMB_DISABLE_COLUMNAR_TLCS_AGG` | If present, disables columnar TLCS aggregation for A/B comparisons. |
| `TINYLAMB_EXPR_FUZZ_REGRESSION_DIR` | Directory of expression fuzzer regression cases to replay (`expression/expression_fuzzer_test.cpp`). |
| `TINYLAMB_EXPR_REGRESSION_DIR` | Directory of expression-oracle fuzzer regression `.test` cases replayed by `ExprOracleFuzzer.ReplayRegressionDir` (`query/expr_oracle_fuzzer_test.cpp`). |
| `TINYLAMB_FORCE_COLOR` | If present, enables colored log output even when stderr is redirected. |
| `TINYLAMB_LOG_LEVEL` | Minimum log level at process startup (default: TRACE). Accepts TRACE, DEBUG, USER, INFO, NOTICE, WARN (or WARNING), ERROR, ALERT, and FATAL, case-insensitively (unknown values fall back to TRACE). |
| `TINYLAMB_PLANCACHE_REGRESSION_DIR` | Directory of SQL plan-cache fuzzer regression cases to replay. |

| Variable | Meaning |
| --- | --- |
| `TINYLAMB_AUDIT_SPAWN_ENV` | Test fixture for `SpawnOverridesEnvironmentOnlyInChild` (`common/platform/platform_test.cpp`): set in the parent, verified overridden only inside the spawned child. |
| `TINYLAMB_AUDIT_INVALID_OVERRIDE` | Test fixture for `ProcessAuditTest.InvalidOverrideLeavesEnvironmentUnchanged` (`common/platform/platform_test.cpp`): verifies an invalid environment override leaves the parent environment intact. |
| `TINYLAMB_AUDIT_CHILD_ENV` | Test fixture for `ProcessAuditTest.ConcurrentChildrenReceiveIndependentEnvironmentBlocks` (`common/platform/platform_test.cpp`, Windows): verifies concurrent spawned children receive independent environment blocks. |
| `TINYLAMB_GETENV_THREAD_SAFE_TEST` | Test fixture env var in `common/platform/platform_test.cpp` verifying concurrent `GetEnv`/`SetEnv` thread safety. |
| `TINYLAMB_DEBUG_ORDERED` | When set, print the ordered join visit order and match-domain row counts to stderr (`executor/detail/ordered_join_input.cpp`, `executor/detail/build_input_joins.cpp`). |
| `TINYLAMB_DISABLE_ARENA_MEMBERSHIP` | Disable membership construction from a cached base-relation arena. |
| `TINYLAMB_DISABLE_BUILD_RESIDUAL_HOIST` | Disable build-side residual hoisting in fused grouped joins. |
| `TINYLAMB_DISABLE_BULK_COUNT` | Disable bulk count updates in fused grouped joins. |
| `TINYLAMB_DISABLE_COMPACT_COUNT_LOG` | Disable the compact count log in fused grouped joins. |
| `TINYLAMB_DISABLE_COMPACT_PARTITION_AGG` | Disable compact per-partition aggregate state in the typed stream aggregate. |
| `TINYLAMB_DISABLE_COMPACT_STATISTICS` | Disable compact statistics collection in the typed stream aggregate. |
| `TINYLAMB_DISABLE_COUNT_PREFILTER` | Disable the count prefilter in fused grouped joins. |
| `TINYLAMB_DISABLE_COUNT_STAR_FUSION` | Disable COUNT(*) join fusion. |
| `TINYLAMB_DISABLE_DEFERRED_DIMENSION_PRELOAD` | Presence-based A/B hatch: disable deferred dimension-key preload ahead of a single large fact scan (`executor/detail/build_input.cpp`). |
| `TINYLAMB_DISABLE_DEFERRED_MULTI_PAYLOAD` | Presence-based A/B hatch: disable the deferred multi-payload join phase (`executor/detail/build_input.cpp`). |
| `TINYLAMB_DISABLE_EAGER_CTE_COST_GUARD` | Presence-based A/B hatch: disable speculative eager CTE materialization cost guard in `query/select_rewrites.cpp`. |
| `TINYLAMB_DISABLE_EXACT_ROLLUP` | Disable the exact integer grouping-sets rollup plan in typed column eval. |
| `TINYLAMB_DISABLE_FUSED_PARTITION_MERGE` | Disable the fused grouped-join partition merge. |
| `TINYLAMB_DISABLE_GROUPING_SET_EMIT_SPLIT` | Disable splitting grouped-set emission across contiguous group ranges in the typed stream aggregate. |
| `TINYLAMB_DISABLE_HAVING_FOLD` | Disable HAVING folding in relational aggregation. |
| `TINYLAMB_DISABLE_JOIN_REORDER` | Presence-based A/B hatch: restore strict syntactic FROM visit order instead of cost-based join reordering (`executor/detail/ordered_join_input.cpp`); results must be identical either way. |
| `TINYLAMB_DISABLE_ORDERED_COLUMN_PRUNE` | Presence-based A/B hatch: disable pruning of already-consumed columns between ordered join steps (`executor/detail/ordered_join_input.cpp`). |
| `TINYLAMB_DISABLE_PARALLEL_FUSED_EMIT` | Disable parallel fused-join emit for raw count/sum fusion. |
| `TINYLAMB_DISABLE_GROUP_OUTPUT_PUSH` | Any set value disables direct grouped-output batches into numeric hash-build/probe consumers. A/B switch for the bounded grouped-result transfer path; ordinary relational execution and spilling remain available. |
| `TINYLAMB_DISABLE_PACKED_GROUPING_DICT` | Presence-based A/B hatch: disable packed grouping dictionary optimization in `typed_stream_aggregate_compact`. |
| `TINYLAMB_DISABLE_PARALLEL_ANTI_PROBE` | Presence-based A/B hatch: force the anti-join probe to a single worker (`executor/detail/build_input_joins.cpp`). |
| `TINYLAMB_DISABLE_PARALLEL_BRANCHES` | Presence-based A/B hatch: disable parallel UNION/branch execution in `executor/relational.cpp`. |
| `TINYLAMB_DISABLE_PUSHED_SCALAR_AGG` | Presence-based A/B hatch: disable pushed scalar aggregation in `executor/relational_grouped_cte_joins.cpp`. |
| `TINYLAMB_DISABLE_CHUNKED_PGWIRE` | Presence-based A/B hatch: disable chunked columnar-to-pgwire `DataRow` encoding in `server/postgres_server.cpp` (`PullSelectWireChunk`) and fall back to row-by-row `DataRow(const Row&)`. |
| `TINYLAMB_DISABLE_COLLAPSED_RIGHT_JOIN` | Presence-based A/B hatch: disable collapsed right-join grouped fast path in `executor/detail/analytics_factorized_join.cpp`. |
| `TINYLAMB_DISABLE_COMPOSITE_SEMIJOIN` | Presence-based A/B hatch: disable composite-key semi-join fast path in `executor/detail/build_input.cpp`. |
| `TINYLAMB_DISABLE_DEMAND_SCALAR` | Disable demand-driven scalar subquery evaluation when set to a non-empty value not starting with `0` (e.g. `1`); unset, empty, or `0`-prefixed keeps it enabled (`executor/detail/subquery_runtime.cpp`, tracked in `query/plan_cache.hpp`). |
| `TINYLAMB_DISABLE_DIRECTION_BUCKETS` | Presence-based A/B hatch: disable direction-bucket optimization in relational execution. |
| `TINYLAMB_DISABLE_DISTINCT_WITNESS_PAIR` | Presence-based A/B hatch: disable the distinct-witness-pair count fast path in `executor/relational_witness_counts.cpp`. |
| `TINYLAMB_DISABLE_EPOCH_TWO_KEY_AGG` | Presence-based A/B hatch: disable epoch-reused two-key aggregate table fast path. |
| `TINYLAMB_DISABLE_FACTORIZED_JOIN_TREE` | Presence-based A/B hatch: disable factorized join-tree execution in `executor/detail/analytics_factorized_join.cpp`. |
| `TINYLAMB_DISABLE_FANOUT_WORK_SPLIT` | Presence-based A/B hatch: disable cumulative-weight fanout work splitting in `executor/detail/fused_grouped_join.cpp`. |
| `TINYLAMB_DISABLE_HAVING_FREQ_PRUNE` | Presence-based A/B hatch: disable HAVING frequency pruning optimization. |
| `TINYLAMB_DISABLE_INTERVAL_COUNT_SWEEP` | Disable interval-count sweep optimization when set to a non-empty value not starting with `0` (e.g. `1`); unset, empty, or `0`-prefixed keeps it enabled (`executor/detail/subquery_runtime.cpp`, tracked in `query/plan_cache.hpp`). |
| `TINYLAMB_DISABLE_LEX_DIM_PREFIX_TOPK` | Presence-based A/B hatch: disable lexicographic dimension-prefix Top-K fast path in `executor/relational_ordered_limits.cpp`. |
| `TINYLAMB_DISABLE_LOCAL_DICT_TWO_STAGE_AGG` | Presence-based A/B hatch: disable local-dictionary two-stage aggregation fast path. |
| `TINYLAMB_DISABLE_MARKET_SHARE_ROUTES` | Presence-based A/B hatch: disable market-share specialized routes in `executor/relational_market_share.cpp`. |
| `TINYLAMB_DISABLE_NTH_NON_NULL_FRAME` | Disable rank-indexed `NTH_VALUE ... IGNORE NULLS` frame evaluation when set to a nonempty value not starting with `0` (`executor/detail/window_eval.cpp`); unset, empty, or `0`-prefixed keeps it enabled. |
| `TINYLAMB_DISABLE_ORDERED_FETCH` | Presence-based A/B hatch: disable ordered-fetch fast path. |
| `TINYLAMB_DISABLE_PACKED_ORDER_KEY` | Disable packed order-key encoding when set to a nonempty value not starting with `0` (`executor/detail/ooc/external_sorter.cpp`, `executor/sort.cpp`); unset, empty, or `0`-prefixed keeps it enabled. |
| `TINYLAMB_DISABLE_POST_JOIN_DEAD_COL_PRUNE` | Presence-based A/B hatch: disable post-join dead-column pruning in `executor/detail/build_input.cpp`. |
| `TINYLAMB_DISABLE_PROMO_RETURN_THRESHOLD` | Presence-based A/B hatch: disable promo-return threshold fast path. |
| `TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY` | Disable correlated `ANY`/`ALL` range-summary rewrite when set to a non-empty value not starting with `0` (e.g. `1`); unset, empty, or `0` keeps it enabled. |
| `TINYLAMB_DISABLE_RADIX_SORT` | Presence-based A/B hatch: disable radix sort fast path. |
| `TINYLAMB_DISABLE_RANGE_DISTINCT_INDEX` | Disable persistent range-distinct index fast path when set to a nonempty value not starting with `0` (`executor/detail/window_eval.cpp`); unset, empty, or `0`-prefixed keeps it enabled. |
| `TINYLAMB_DISABLE_REBUCKET_ORDERS` | Presence-based A/B hatch: disable rebucket-orders optimization. |
| `TINYLAMB_DISABLE_RECIPROCAL_DIVMOD` | Disable reciprocal-multiply division/modulo optimization when set to a value starting with `1` (e.g. `1`); unset, empty, `0`, or other values keep it enabled (`expression/bytecode.cpp`). |
| `TINYLAMB_DISABLE_RETIRE_WITNESS` | Presence-based A/B hatch: disable witness-count retirement optimization. |
| `TINYLAMB_DISABLE_REVENUE_RUNS` | Presence-based A/B hatch: disable revenue-runs fast path. |
| `TINYLAMB_DISABLE_ROW_IN_MASK` | Disable row-IN bitmask fast path when set to a value starting with `1` (e.g. `1`); unset, empty, `0`, or other values keep it enabled (`expression/bytecode.cpp`). |
| `TINYLAMB_DISABLE_SELF_JOIN_SHARED_SCAN` | Presence-based A/B hatch: disable shared base-table scans for self-joins in `executor/detail/build_input.cpp`. |
| `TINYLAMB_DISABLE_SIMD_IN_RANGE` | Disable SIMD `IN`/`BETWEEN` range evaluation when set to a value starting with `1` (e.g. `1`); unset, empty, `0`, or other values keep it enabled (`expression/bytecode.cpp`). |
| `TINYLAMB_DISABLE_SINGLE_SCAN_BUCKETS` | Presence-based A/B hatch: disable single-scan bucket optimization. |
| `TINYLAMB_DISABLE_SKYLINE_ANTIJOIN` | Disable skyline sweep anti-join optimization when set to a non-empty value not starting with `0` (e.g. `1`); unset, empty, or `0` keeps it enabled (`executor/relational_projection.cpp`). |
| `TINYLAMB_DISABLE_SMALL_DIM_DENSE_LOOKUP` | Presence-based A/B hatch: disable small-dimension dense lookup fast path. |
| `TINYLAMB_DISABLE_SURROGATE_INTERSECT` | Presence-based A/B hatch: disable surrogate-key intersect fast path. |
| `TINYLAMB_DISABLE_SURROGATE_ROLLUP` | Presence-based A/B hatch: disable surrogate-key rollup fast path. |
| `TINYLAMB_DISABLE_TLCS_COMPRESSION` | Presence-based A/B hatch: disable TLCS column compression when writing TLCS files (`table/tlcs_file.cpp`). Flock may set this on the `partitioned-scan` or `filtered-scan` finalizer child when its private scratch filesystem has space for a larger intermediate TLCS. |
| `TINYLAMB_DISABLE_TWO_KEY_DIRECT_AGG` | Presence-based A/B hatch: disable two-key direct-array aggregation fast path. |
| `TINYLAMB_DISABLE_TWO_PASS_GROUP_AVG` | Presence-based A/B hatch: disable two-pass grouped `AVG` fast path. |
| `TINYLAMB_DISABLE_VARCHAR_KEY_ELISION` | Presence-based A/B hatch: disable binary-collation VARCHAR key residual elision. |
| `TINYLAMB_FORCE_LEX_DIM_PREFIX_TOPK` | Presence-based A/B hatch: force lexicographic dimension-prefix Top-K fast path in `executor/relational_ordered_limits.cpp`. |
| `TINYLAMB_FORCE_TLCS_RECOMPACT` | Presence-based A/B hatch: force TLCS recompaction even when an existing TLCS file is present (`database/database.cpp`). |
| `TINYLAMB_TLCS_ZSTD_LEVEL` | Integer `1..19` (default `3`): Zstandard compression level for TLCS columns (`table/tlcs_file.cpp`). |
| `TINYLAMB_DISABLE_SUBLIME_SKETCH` | `EnvTruthy` A/B hatch (default OFF): disables building Sublime Sketch column statistics during `ANALYZE` / statistics collection (`table/table_statistics.cpp`). |
| `TINYLAMB_DISABLE_RADIX_AGG` | Presence-based A/B hatch: disable radix aggregation in `fused_grouped_join.cpp`. |
| `TINYLAMB_BENCH_DUCKDB_EXTENSIONS` / `TINYLAMB_BENCH_DUCKDB_TOKEN` / `TINYLAMB_BENCH_ORACLE_PASSWORD` | Benchmark comparison suite (`benchmark/comparison/`) credentials and DuckDB extension path overrides. |
| `TINYLAMB_BENCH_DUCKDB_STARTUP_TIMEOUT` | Float seconds (default `60`): DuckDB startup wait timeout override in `benchmark/comparison/duckdb_support_test.py`. |
| `TINYLAMB_BENCH_QUERY_DRIVER` | Benchmark comparison query transport selector (`benchmark/comparison/adbc_support.py`): `auto` (default, use ADBC when available and fall back to native), `adbc` (require ADBC), or `native` (disable ADBC). |
| `TINYLAMB_BENCH_ADBC_LIBRARY` | Explicit shared-library path override for `libadbc_driver_tinylamb.{so,dylib}` in `benchmark/comparison/adbc_support.py`. |
| `TINYLAMB_TPCDS_COMPARE` | Path override for the `tinylamb_tpcds_compare` benchmark executable in `benchmark/comparison/reports/lakeserve/run_tl_dd_32t.py`. |
| `TINYLAMB_DISABLE_PREDICATE_TRANSFER` | Any set value disables both directions of grouped-key Bloom transfer across safe aggregate boundaries into base scans. Ordinary joins and grouped-output push remain active. |
| `TINYLAMB_DISABLE_REVERSE_TRANSFER` | Any set value disables the raw preserved-key seed pass into grouped build inputs; forward transfer from completed builds to the probe scan remains enabled. A/B switch for the second direction. |
| `TINYLAMB_DISABLE_PARALLEL_JOIN_RESIDUAL` | Disable bytecode-compiled probe residuals in the parallel hash join. |
| `TINYLAMB_DISABLE_PARALLEL_MEMBERSHIP` | Disable parallel membership set construction. |
| `TINYLAMB_DISABLE_PARALLEL_PROBE_RELEASE` | Disable early release of probe-side rows in the parallel hash join. |
| `TINYLAMB_DISABLE_PARTITIONED_GROUP_MERGE` | Disable the partitioned parallel group merge in relational aggregation. |
| `TINYLAMB_DISABLE_PK_ABSORPTION` | Presence-based A/B hatch: disable absorbing small PK-joined dimension sources into the ordered join build (`executor/detail/build_input.cpp`). |
| `TINYLAMB_DISABLE_RANK_BOUND` | Disable the window rank-bound early-exit optimization. |
| `TINYLAMB_DISABLE_RAW_PARTITION_MERGE` | Disable raw partition merge for fused grouped joins. |
| `TINYLAMB_DISABLE_RELATIVE_ORDERED_FILTERS` | Presence-based A/B hatch: disable materializing selective preserved dimensions before the fact scan in ordered joins (`executor/detail/ordered_join_input.cpp`). |
| `TINYLAMB_DISABLE_FUSED_STREAM_GROUPED_JOIN` | Disable streaming grouped joins. |
| `TINYLAMB_DISABLE_TRANSITIVE_KEY_FILTER` | Presence-based A/B hatch: disable transitive equality-key filter propagation across join inputs (`executor/detail/build_input.cpp`). |
| `TINYLAMB_EXPR_ROW_ORACLE` | Row-expression oracle selection: `0` disables, another present value enables; unset samples one quarter of seeds. |
| `TINYLAMB_FORCE_PLAIN` | Force the PAX encoder to choose plain encoding (presence). |
| `TINYLAMB_FORCE_SCHEME` | Force a named PAX encoding where supported by the chooser; unknown or unsupported names are ignored with a warning. |
| `TINYLAMB_FUZZ_CONTINUE` | Continue after saving a finding when nonempty and not `0`; default aborts. |
| `TINYLAMB_FUZZ_DB_DIR` | Directory for temporary scoped fuzzer databases. |
| `TINYLAMB_FUZZ_FINDINGS_DIR` | Additional directory receiving reproducer and report copies. |
| `TINYLAMB_FUZZ_TRACE` | Print per-step diagnostics (`step=N op=N model=N`) in `recovery/recovery_checkpoint_fuzzer.cpp`. |
| `TINYLAMB_FUZZ_TRACE_SQL` | Trace fuzzer SQL and SQL-engine execution diagnostics. |
| `TINYLAMB_FUZZ_VERBOSE` | Verbose oracle-fuzzer diagnostics. |
| `TINYLAMB_GOOGLESQL_BIN` | Parser executable fallback override (see frontend executable resolution). |
| `TINYLAMB_GOOGLESQL_ZYGOTE_SOCK` | Unix socket for the GoogleSQL parser zygote. |
| `TINYLAMB_GROUP_PHASES` | Presence-based diagnostic: prints per-phase timings (`[group]`, `[anti]`, `[typed-aggregate]`, `[partitioned-numeric]`) for grouping and anti-joins; numeric grouping separates partition, owner aggregation/local TopN, and finish. |
| `TINYLAMB_DISABLE_UNBOUNDED_DICTIONARY_AGG` | Presence-based A/B hatch: disable dictionary-code/frequency aggregation for GROUP BY without LIMIT, including derived-table/CTE producers. Existing LIMIT kernels remain enabled. |
| `TINYLAMB_DISABLE_PARTITIONED_NUMERIC_AGG` | Presence-based A/B hatch: retains the existing worker-local grouping and global merge instead of partition-owned numeric grouping/TopN. |
| `TINYLAMB_JOIN_REGRESSION_DIR` | Override the join-oracle regression corpus directory. |
| `TINYLAMB_NEGATIVE_CACHE_TTL_SEC` | Positive integer parse-failure cache lifetime in seconds; default 1. |
| `TINYLAMB_NO_CRC` | Skip the PAX chunk CRC calculation for diagnostics. |
| `TINYLAMB_NO_HASH_IDX` | Omit the PAX hash index; reads fall back to scans. |
| `TINYLAMB_NO_INV_IDX` | Omit PAX dictionary inverted indexes. |
| `TINYLAMB_NO_NEW_SCHEMES` | Disable newer adaptive PAX encoding candidates. |
| `TINYLAMB_NO_XOR8` | Omit PAX XOR8 row-group filters. |
| `TINYLAMB_ORACLE_ITERS` | Override SQL oracle test iteration count. |
| `TINYLAMB_PARSE_CACHE_SIZE` | Total parse-cache capacity, divided across 16 shards; values below 16 are ignored. |
| `TINYLAMB_SMALL_HASH_IDX` | Use two hash slots per PAX row instead of four, rounded up to a power of two. |
| `TINYLAMB_VALDBG` | PAX validation diagnostics. |
| `TINYLAMB_DISABLE_FUSED_FILTER_PROJECT` | Presence-based A/B hatch: disable fusing a trailing simple column `ProjectOp` into the preceding `FilterOp` during pipeline lowering (`executor/pipeline_lowering.cpp`). |
| `TINYLAMB_DISABLE_FUSED_FILTER_AGG` | Presence-based A/B hatch (`executor/pipeline_lowering.cpp`): when set to any value (including `0` or empty string), disables fusing a preceding `FilterOp` into `OocGroupAggSink`. |
| `TINYLAMB_FORCE_SIMD_ISA` | Startup-cached SIMD comparison ISA override (`executor/simd_comparison.cpp`, `executor/simd_comparison.hpp`): one of `auto`, `scalar`, `sse2`, `avx2`, `avx512`, `neon`; unknown names silently fall back to `auto`. |
| `TINYLAMB_JIT_THRESHOLD_ROWS` | Strict unsigned decimal row threshold for default LLVM JIT promotion (`expression/jit.cpp`, default `65536`; leading whitespace, signs, overflow, or non-digits fall back to the default). |
| `TINYLAMB_JIT_EARLY_PROMOTION_ROWS` | Strict unsigned decimal row threshold for early full-batch LLVM JIT promotion (`expression/jit.cpp`, default `16384`; leading whitespace, signs, overflow, or non-digits fall back to the default). |
| `TINYLAMB_DISABLE_PAX_JIT` | Presence-based A/B hatch: disable PAX compressed JIT execution and full-`PaxChunk` JIT reuse/build (`executor/detail/parallel_table_scan.cpp`, `executor/detail/typed_stream_aggregate_direct.cpp`, `table/lstable_bridge.cpp`). |
| `TINYLAMB_PAX_JIT_MIN_ROWS` | Unsigned integer minimum table row count to engage PAX compressed JIT (default `4096`; `executor/detail/parallel_table_scan.cpp`, `executor/detail/typed_stream_aggregate_direct.cpp`). |
| `TINYLAMB_PAX_JIT_THREADS` | Positive decimal worker thread count for PAX compressed JIT (`executor/detail/parallel_table_scan.cpp`, `executor/detail/typed_stream_aggregate_direct.cpp`, `ParsePaxJitThreadsEnv`): parsed strictly with `std::strtoull` (rejecting leading whitespace, signs, `ERANGE`, trailing chars, `0`, or `> INT_MAX`, in which case callers fall back to `ParallelWorkerCount(hardware_concurrency)`). |
| `TINYLAMB_PAX_JIT_MAX_ROWS` | Unsigned integer maximum table row count allowed when building a full `PaxChunk` for PAX JIT (default `10000000`; `table/lstable_bridge.cpp`). |
| `TINYLAMB_DISABLE_PAX_NATIVE_ENCODING` | Disable PAX native column encoding in `table/lstable_bridge.cpp` and `table/tlcs_file.cpp`; PAX native encoding is used only when unset or exactly `"0"`. |
| `TINYLAMB_DISABLE_ROLLUP_PREFIX_TOPK` | Presence-based A/B hatch (cached once per process): disable the rollup partition-prefix Top-K fast path (`executor/relational_ordered_limits.cpp`). |
| `TINYLAMB_DEBUG_ROLLUP_PREFIX` | Presence-based diagnostic: print `[rollup-prefix] bail=<tag>` to stderr when the rollup partition-prefix Top-K fast path bails out (`executor/relational_ordered_limits.cpp`). |

## Remote fuzzing and cross-build

| Variable | Effect & source |
| --- | --- |
| `TINYLAMB_FUZZ_BUILD_DIR` | Build directory for fuzz binaries (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_FUZZ_CAMPAIGN_DIR` | Output directory for remote fuzzing campaign logs/findings (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_FUZZ_MAX_CRASHES_PER_SLICE` | Max crashes recorded per supervisor slice (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_FUZZ_SLICE_SECONDS` | Per-slice wall time in seconds (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_FUZZ_TMP_ROOT` | Temporary scratch root for remote fuzzing (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_FUZZ_WORK_ROOT` | Working root directory for remote fuzzing (`scripts/remote_fuzz_supervisor.sh`). |
| `TINYLAMB_GOOGLESQL_ALLOW_UNPINNED` | Allow building unpinned GoogleSQL source revision (`scripts/build_googlesql_parse.sh`). |
| `TINYLAMB_GOOGLESQL_SRC_DIR` | Override GoogleSQL checkout path (`scripts/build_googlesql_parse.sh`). |
| `TINYLAMB_GOOGLESQL_VERSION` | Override the GoogleSQL revision in `scripts/build_googlesql_parse.sh`. The script compares this value with the exact tag returned by `git describe --tags --exact-match HEAD`. If no exact tag is found, it skips the comparison at any checkout depth. A tag mismatch fails the build unless `TINYLAMB_GOOGLESQL_ALLOW_UNPINNED=1` is set. |
| `TINYLAMB_OCI_DIR` | Remote working directory on OCI fuzz host (`scripts/oci_fuzz.sh`). |
| `TINYLAMB_OCI_HOST` | SSH target host for OCI fuzzing (`scripts/oci_fuzz.sh`). |
| `TINYLAMB_OCI_SMALL_DIR` | Remote working directory on small-VM OCI fuzz hosts (`scripts/oci_small_fuzz.sh`). |
| `TINYLAMB_OCI_SMALL_HOST` | Primary SSH target host for small-VM OCI fuzzing (`scripts/oci_small_fuzz.sh`). |
| `TINYLAMB_OCI_SMALL_HOSTS` | Space-separated list of small-VM OCI fuzz hosts (`scripts/oci_small_fuzz.sh`). |
| `TINYLAMB_ROTATION_OFFSET` | Target-rotation starting offset for small-VM supervisor (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_RPI_SYSROOT` | ARMv7 Raspberry Pi cross-compilation sysroot (`cmake/rpi-armv7.toolchain.cmake`). |
| `TINYLAMB_SMALL_FUZZ_BIN_DIR` | Binary directory for small-VM fuzz supervisor (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_SMALL_FUZZ_BUILD_DIR` | Build directory for small-VM OCI fuzzing (`scripts/oci_small_fuzz.sh`). |
| `TINYLAMB_SMALL_FUZZ_CAMPAIGN_DIR` | Campaign directory for small-VM fuzz supervisor (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_SMALL_FUZZ_RSS_MB` | RSS memory cap in MiB for small-VM fuzz workers (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_SMALL_FUZZ_TMP_ROOT` | Temporary scratch root for small-VM fuzz supervisor (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_SMALL_FUZZ_WORKERS` | Worker count for small-VM fuzz supervisor (`scripts/remote_small_fuzz_supervisor.sh`). |
| `TINYLAMB_WIN_SYSROOT` | Windows UCRT64 cross-compilation sysroot (`cmake/win-ucrt64.toolchain.cmake`). |

`TINYLAMB_DBG_CNT` was a retired no-op probe (formerly an empty conditional in
`plan/optimizer.cpp`); the reader was removed in #1701, so it now has no C++
reader at all and should be treated as a fully removed name.

Retired names removed from the active inventory: `TINYLAMB_ALLOW_TMP_PARSER_SHIM`, `TINYLAMB_BPT_CONC_FUZZ_SEED`, `TINYLAMB_CHECKPOINT_FLUSH_MS`, `TINYLAMB_CORRUPT_TAIL_PROBE`, `TINYLAMB_CRC_BITFLIP_PROBE`, `TINYLAMB_DISABLE_ALP_DOUBLE`, `TINYLAMB_DISABLE_ANCHOR_VOID`, `TINYLAMB_DISABLE_EXACT_GID_PARTIALS`, `TINYLAMB_DISABLE_EXACT_MOMENT_FUSION`, `TINYLAMB_DISABLE_FASTLANES_FOR`, `TINYLAMB_DISABLE_FUSED_PARALLEL_CSV`, `TINYLAMB_DISABLE_FUSED_WORKER_POOL`, `TINYLAMB_DISABLE_LINEAR_CHAINED_FACTORIZATION`, `TINYLAMB_DISABLE_MEMENTO_FILTER`, `TINYLAMB_DISABLE_ONPAIR16`, `TINYLAMB_DISABLE_ORDERED_STAT_PARTITIONS`, `TINYLAMB_DISABLE_PARACHUTE_FILTER`, `TINYLAMB_DISABLE_PARALLEL_JOIN_RELEASE`, `TINYLAMB_DISABLE_PARALLEL_WINDOW_EMIT`, `TINYLAMB_DISABLE_PREDICTIVE_TRANSLATION`, `TINYLAMB_DISABLE_READBUF_NOINIT`, `TINYLAMB_DISABLE_REDO_REINSERT_FLOOR`, `TINYLAMB_DISABLE_SEPARATOR_SWEEP`, `TINYLAMB_DISABLE_SPARSE_JOIN_RESIDUAL`, `TINYLAMB_DISABLE_STREAM_GROUPED_JOIN`, `TINYLAMB_ENABLE_ALP_DOUBLE`, `TINYLAMB_ENABLE_FASTLANES_FOR`, `TINYLAMB_ENABLE_FUSED_PARALLEL_CSV`, `TINYLAMB_ENABLE_LINEAR_CHAINED_FACTORIZATION`, `TINYLAMB_ENABLE_ONPAIR16`, `TINYLAMB_ENABLE_PARACHUTE_FILTER`, `TINYLAMB_PIPELINE_METRICS`, `TINYLAMB_RECOVERY_TRACE`, `TINYLAMB_RECOVERY_WORKERS`, `TINYLAMB_TEST_UNDO_STOP_AFTER`, `TINYLAMB_TRY_EXACT_ROLLUP`, `TINYLAMB_TRY_SHARED_GROUPING_SETS`, `TINYLAMB_WAL_FREE_WARN_BYTES`. They have no current C++ readers. `TINYLAMB_PAGE_POOL_BYTES` is listed above as retired-but-tolerated: no C++ code reads it.
