# `expression/` — Layer 7 expression evaluation (AST / LambIR Tier C0 / JIT)

`Expression::Evaluate` on the AST is the **semantic reference**. LambIR
`StageProgram` (`Tier C0` and LLVM JIT) are fast paths only — never introduce
divergent behavior.
`differential_test.cpp` pins parity over operators × NULL combinations ×
edge cases (div-by-zero, `INT64_MIN/-1`, overflow, type mismatch).

Value-context nuance: `ExpressionRewriter::TryRewrite` / `Rewrite` take
`RewriteContext` (`kValue` default, or `kPredicate` where only `TRUE` vs
`{FALSE, NULL}` is observed). `predicate_only` rules (boolean-identity /
truthiness collapses, `inner_join_not_null_inference`,
`like_match_all_to_is_not_null`, and predicate-only SARGable rules) only fire
in `kPredicate`; polarity tracking preserves `kPredicate` across `OR` children,
`AND` right child (and `AND` left child only when the right child is a
non-throwing boolean so `NULL -> FALSE` cannot mask an RHS error), searched
`CASE` `WHEN` conditions, and `Aggregate`/`Window` `WHERE` filters, and `IS [NOT] TRUE` (which observes
only `TRUE` vs `{FALSE, NULL}` while still propagating non-BOOL/child errors),
and resets to `kValue` under `NOT`, `IS [NOT] NULL/FALSE`, `XOR`, comparisons,
`CASE` `THEN`/`ELSE`, and all other nodes. Value-context callers share
`ExpressionRuleSet::DefaultValueContext()` / `FilterValueContext()` directly
(the manual `MakeValueRules` removal list is retired), keeping simplified
values identical to AST values. `set_schema(schema, trust_not_null)` and
`ScopedActiveRewriteSchema` default `trust_not_null` to `false` because
`Schema::operator+` copies `NOT NULL` / `PRIMARY KEY` constraints verbatim onto
null-supplying outer-join columns; only pass `true` on base-table schemas or
after clearing null-supplying columns via `Column::Projected`.

## Key files

- `expression.hpp` (`ExpressionBase` + `Expression = shared_ptr` +
  `ColumnValueExp/BinaryExpressionExp/…` factories), `evaluation_context.hpp`
  (DB abstraction — depends on this, not on `database/`), `function_registry.hpp`
  (`ScalarFunctionId` + `kBuiltinScalarFunctions` via `std::to_array`, shared
  by `function_call_expression.{hpp,cpp}` and `executor/detail/function_eval.cpp`),
  one file pair per operator:
  `binary/unary/aggregate/case/in/function_call/query/interval/array/cast/lambda/window/named/column_value`,
  plus `in_expression.{hpp,cpp}` (`shared_ptr<const CompiledInConstantSet>` with
  bitset sparsity guard) and `sql_udf.{hpp,cpp}` (`FindSqlScalarFunction` /
  `TryEvaluateSqlScalarFunction` stubs; runtime UDF registry was retired in
  Wave 9c).
- `scalar_utils.{hpp,cpp}` — pure-AST expression helpers extracted from the
  retired `bytecode.{hpp,cpp}` stack VM (deleted in W2.3 along with
  `BytecodeProgram`, `BytecodeCompiler`, `BytecodeOp`, and
  `TINYLAMB_DISABLE_BYTECODE`): `ScalarExpressionCacheKey`,
  `FreezeScalarBindings`, `AuditIsErrorFreePredicateForOrdering`, and
  `StageEvalEnabled()` / `SetStageEvalDisabledForProcess()` (controlled by
  `TINYLAMB_JIT_TIER=ast`, case-insensitive, participating in
  `query/plan_cache.hpp` bit 8).
- `jit.hpp`, `jit_runtime.hpp`, `jit_internal.hpp`, and `jit*.cpp` — optional
  LLVM ORC (`TINYLAMB_HAS_LLVM`, **LLVM ≥ 21**;
  `CMakeLists.txt` rejects `LLVM_VERSION_MAJOR < 21` and `jit_runtime.hpp`
  enforces `#error`, isolating only `LLVM_VERSION_MAJOR >= 23` differences).
  The implementation is split into responsibility-based translation units
  sharing private declarations/helpers in `jit_internal.hpp` (both LLVM-ON and
  LLVM-OFF build cleanly):
  - `jit.cpp` — public facade, stage dispatch (`RunStage`, `RunReduceStage`,
    `CompileStage`), singleflight slot scheduling (`EnsureCompiledSlot`,
    `TryScheduleAsyncSlot`, `ChargeCompiledHandle`), and LLVM-OFF fallbacks.
  - `jit_core.cpp` — ORC JIT engine, `CompilerPool`, tiered `M5` pass
    pipelines (Tier A/B/D with embedded `.bc` runtime bitcode linking),
    `JitCacheRegistry`, stats, and module dumping.
  - `lamb_ssa.{hpp,cpp}` — unified true-SSA IR (`LambSsaProgram`,
    `LambSsaBuilder`, `VerifyLambSsa`) and orthogonal optimization passes
    (`OptimizeLambSsa`: lattice folding / `IntRange` overflow elision,
    dominator-scoped GVN + effect-aware DCE, structured LICM, `A3-3` L1
    micro-buffer decoupled fusion, `A5-1` AMAC state-machine prep, and
    error-barrier sinking).
  - `lamb_ssa_codegen.{hpp,cpp}` — single generic LLVM backend
    (`EmitLambSsaToLlvm` / `CompileLambSsaProgram`), `!alias.scope`/`!noalias`
    domain emission, and selective embedded `.bc` linking/inlining (replacing
    the retired `CodegenBuilder`).
  - `jit_helpers.cpp` — low-level LLVM IR primitives used by
    `lamb_ssa_codegen.cpp` (`EmitBitUnpackCode`, `EmitFastLanesCodes`,
    `DisjointTags`/`TagDisjointMemOps`, `HelperMemoryEffects`, ORC
    `absoluteSymbols` helper registration).
  - `jit_runtime_bc.cpp` — hot-path runtime helpers (`TinylambBc*`:
    `ExactF64Sum`, `Hash*`, `StringSlice` compare/CI, `CompiledInPhysicalView`,
    `Dec64MulDiv`) compiled to LLVM bitcode (`.bc`) at build time and inlined
    into non-Tier-D JIT modules (`A7-2`; verified 0 residual calls at G5).
  - `jit_scalar.cpp` — LambSSA lowerers for scalar, SIMD, packed-selection,
    ungrouped reduce, and fused star-join/grouped-agg stages.
  - `jit_agg.cpp` — LambSSA grouped-aggregate SoA/record lowerers and dispatch.
  - `jit_probe.cpp` — `JitHtProbeStage` LambSSA probe/build lowerers across all
    16 hash-join layouts (including the P3-1b `kTupleSlice` binary VARCHAR /
    mixed INT64 + VARCHAR tuple probe over P3-1a inline `StringSlice` slab
    words) and composite/star-join probe dispatch.
  - `jit_encoded.cpp` — `JitEncodedStage` and `JitEncodedCodecStage` LambSSA
    lowerers (FastLanes/Dict/ForBp/Rle codecs, `LookupOrCompileEncodedStage`).
  - `jit_window_sort.cpp` — `JitWindowStage` LambSSA lowerers (17 window
    kernels + outlined bounded DABA helper) and K15 sort/Top-N stage kernels.
  **Canonical JIT scope (Q7=A, `docs/ir/77-optimization-rules.md`)**:
  per-operator and query-shape-specific JIT kernels are **prohibited**; all JIT
  compilation converges on a **single unified `StageProgram` (18 first-class op
  families, `PhysType`, `TileView`) → unified `LambSSA` IR (`OptimizeLambSsa`)
  → single generic `EmitLambSsaToLlvm` backend**, paired with the
  vectorized C++ `Tier C0` executor over the same `StageProgram` (serving
  LLVM-OFF, short-lived OLTP, `replay`, and async tier-up wait; the legacy
  `BytecodeProgram` stack VM was retired and deleted in W2.3, and the legacy
  `CodegenBuilder` was deleted after LambSSA unification).
  Standalone `JitProbe` / `EmitProbe` / `EmitProbeBatch` LLVM codegen is
  **deleted** (replaced in Phase 1 by zero-LLVM `Tier C0` AOT C++
  `ProbeFlatAoS16Batch` over `FlatAoS16Slot` in `state_ir.hpp`, replacing
  `ProbeInlineInt64Batch` (`de2b050f`), which also works under LLVM-OFF;
  `JitProbe(kBytes)` and `CompileCallTile`/`RunCallTile` were deleted in
  Phase 0). Since Wave 3 W3-B the canonical join probe/build is `JitHtProbeStage`
  (`EmitRegion` lowering of `StageProgram::BuildHtProbe` / `kHtInsertBuild`
  across `FlatAoS16`, `DirectArray`, `Bitset`, `Singleton`, `Swiss16`, L15
  first-hit expand, and star-join `u16[]` ROF steps), with `ProbeFlatAoS16Batch`
  / `ProbeFlatAoS16PairsTierC0` kept as its Tier C0 reference. Encoded-domain
  execution and narrow-width SIMD (`<64 x i8>`/`<32 x i16>`/`<16 x i32>`) run
  through `JitEncodedStage` and `JitEncodedCodecStage` across all 6 read kinds
  (`Flat`/`Const`/`Dict`/`ForBp`/`Rle`/`RowRef`, FastLanes 1024-value unpack,
  dictionary-domain filter/probe, S1–S5 scheduling); compiled Window execution
  (`boundary_mask`, branchless `ROW_NUMBER`/`RANK`/`DENSE_RANK`/`LAG`/`LEAD`,
  and circular-buffer fixed-`ROWS` invertible frames) runs through
  `JitWindowStage` with `EvalWindow*TierC0` as its Tier C0 reference.
  `JitHtProbeStage`, `JitWindowStage`, and `JitEncodedCodecStage` share one
  `LazyKernelFamily` (per-(tier, opt, kernel) singleflight cache key, async
  single-flight + permanent-failure latches, global budget check): every
  fixed kernel is a lazily compiled single-function module, and
  `JitEncodedCodecStage::Acquire(Kernel)` returns a handle only when that
  kernel is compiled (other methods serve Tier C0), so callers' `lamb_*` /
  `ht_probe_llvm_rows` counters stay exact. `FilterDictCodesU8` runs the
  shared `kDictFilterU8` kernel. Unchecked pow2 `*` lowering shifts the
  operand opposite `ScalarInstFacts::pow2_from_lhs` (the factor may be a
  guarded singleton such as a C14 `kFrameSlot`, not only a `kImm`).
  `CompileFusedSumDouble` is **deleted** (replaced by unified
  `CompileReduceStage` / `RunReduceStage` in Phase 2-J Slice A) and standalone
  `JitGroupAggKernel` / `EmitGroupAgg` is **deleted** (absorbed into unified
  `JitInt64Kernels::{Compile,Lookup,Run}GroupedAggStage` on `StageProgram`
  `kHtUpsertHit` + `kAggUpdate` in Phase 2-J Slice B). Legacy
  `JitBranchlessProgram` / `BranchlessCache` / `TINYLAMB_DISABLE_FAST_COMPOSE`
  are already retired, and `JitBatchKernel` in `jit_batch.hpp` is a thin C++
  control loop with no LLVM codegen.
  - **Unified `LambSSA` IR & single LLVM backend**:
    Every JIT emitter builds a verified `LambSsaProgram` via `LambSsaBuilder`,
    runs `OptimizeLambSsa` (lattice fold / `IntRange` overflow check elision,
    GVN + effect-aware DCE, structured LICM, L1 micro-buffer decoupled fusion,
    AMAC state-machine prep, and error-barrier sinking), and lowers through the
    single generic `EmitLambSsaToLlvm` / `CompileLambSsaProgram` backend in
    `lamb_ssa_codegen.cpp` (with embedded `.bc` runtime helper inlining from
    `jit_runtime_bc.cpp`, `!alias.scope`/`!noalias` domains, descriptor field
    offsets, and zero `inttoptr`). A row-invariant filter must branch around
    its loop instead of masking it: LLVM unswitches the mask into an empty
    counted loop, which the G5 gate reports as `dead_loops`.
  - **L5a tiles**: `PlanStageRegions` sizes each region from the row width of
    its own frames (distinct input columns plus output roots;
    `StagePlanOptions::bytes_per_row` overrides) against half of L2, or half of
    L1 for vertically sliced multi-root projections. Every multi-pass nest runs
    in those tiles: L19 slices, the Cut-2 filter/compact/gather pair, and the
    conjunct chain of `EmitEncodedStage` (`es.tile`). A single fused pass is not
    tiled.
  - **Tiered `M5` pipeline & compiler pool**: `TINYLAMB_JIT_TIER=a|b|d|ast`
    overrides (`a|b|d` are part of all JIT cache keys; `ast` disables stage
    evaluation via `StageEvalEnabled()` in `scalar_utils.cpp` and sets
    `query/plan_cache.hpp` bit 8; pre/post `verifyModule`
    stays enabled unless Q13b's post-`L18` threshold of `>20%` and `>0.3 ms` on
    Tier A is met). `CompilerPool` reuses `TargetMachine` / `PassBuilder` /
    analysis managers across compiles (and stateless `ModulePassManager` for
    Tier A/D; fresh `O2` `MPM` per Tier B compile because
    `ModuleInlinerWrapperPass` is single-use) and pools up to 4 idle
    `LLVMContext`s (each retired after 64 compiles, M12; uncharged). **Tier A**
    (lean `PassBuilder` pipeline without `always-inline`, `LoopVectorize`, or
    `SLPVectorize`) is used
    only for explicit-SIMD (`want_simd`) and grouped-aggregate stages; **Tier B** (target-aware `O2`,
    `CodeGenOptLevel::Default`) handles scalar/auto-vectorized stages;
    **Tier D** (diagnostic) strips optional attrs/metadata/poison flags,
    disables loop vectorization, runs `mem2reg` + `CodeGenOptLevel::None`, and
    adds entry-point pointer-disjointness checks.
  - **M12 async Tier-up**: `CompileStage` returns a recipe-only handle and
    `RunStage` compiles missing lazy variants asynchronously on
    `TrySubmitBackgroundTask` (1..2 workers, 64-slot bounded ring,
    `common/parallel_work.hpp`) with per-variant single-flight `atomic<bool>`
    guards (checked before `CanRunAsyncJit()` on pending batches) and
    `release`/`acquire` publication of `variant_fns` after `variant_jits`.
    While compiling (or on queue backpressure), `RunStage` executes `Tier C0`
    and `RunReduceStage` returns `kReducePending` (so `OocGroupAggSink` uses its
    atomic non-JIT fallback without triggering `CompileGroupedAggStage`),
    picking up the native pointer atomically at the next batch/morsel
    boundary (`ScheduleReduceAsync` caps consecutive submit failures at 4 per
    reclaim epoch before latching `reduce_failed_epoch`, and accepted async
    submits increment `ThreadStatementAsyncTierSubmits()` /
    `PipelineContext::async_tier_submits`, printed as `async_tier_submits=<N>`
    in `ExplainPipeline`/`Dump`). Set
    `TINYLAMB_JIT_SYNC=1` (or run with `ParallelWorkerCount(2) <= 1` or a
    non-empty `TINYLAMB_JIT_DUMP_DIR`) for
    synchronous compilation; a main-thread TLS shutdown guard drains/stops the
    background pool before any static/`__cxa_atexit` destructor (including
    `libLLVM` function-local statics), and `atexit` repeats the idempotent stop
    before flushing `JitStatsRegistry`. `PlanCache` keeps immutable `StageProgram`s via
    `CompiledPlan::program` (`HighQuery`) and re-binds JIT kernels via `Lookup*`
    (no pinned `WeakHandle`). Formal protocol model: `tlaplus/JitAsyncTierUp.tla`.
  - **K15 sort & Top-N stage kernels**: `JitInt64Kernels::{Compile,Lookup}SortStage`
    compiles a single cached `StageProgram` (`kKeyNorm` + `kTopnFence`, `1..32`
    keys, `Collation::kNone`) over `JitSortKeySpec`/`SortKeyLayout`
    (`expression/state_ir.hpp`, sharing `DoubleToSortableU64` and
    `ComputeSortDiffMask`) into `EncodeSortKeysColumns`, `EncodeSortKeysRows`,
    `FilterTopNFenceColumns`, and `CompareSortRows` (`Tier A`, `CallJit`
    boundary, `TinylambMemcmp` for `>12B` `StringSlice` tails). LLVM-OFF /
    reference implementations live in `expression/tier_c0.{hpp,cpp}`
    (`*TierC0`).
  - **Strict FP, helpers, & observability**: `fast`/`reassoc`/`contract`/`nsz`
    are strictly forbidden (`ExactF64Sum` is bit-exact, `±0.0` handled inline).
    Runtime helpers are registered via ORC `absoluteSymbols` (no `inttoptr`
    calls) with `HelperMemoryEffects` starting from `MemoryEffects::none()`
    (never over-broad `unknown()` without documented external/arena mutation).
    `TINYLAMB_JIT_DISABLE_OPT=1` disables opt passes; `TINYLAMB_JIT_DUMP_DIR`
    dumps `.pre.ll`/`.ll`/`.o` plus `<dir>/jit_stats-<pid>.json` at exit
    (`compiled`, `executed`, `rows`, and 6-stage `compile_us`:
    `tm`/`ir_build`/`verify`/`middle_end`/`backend`/`jitlink`/`total`), gated
    by `scripts/check_jit_ir_gate.py` (including `compiled > 0 && executed == 0`
    == 0). All caches live under `JitCacheRegistry` budgeted singleflight LRU
    caches with non-compiling `Lookup*` (R4b, plus per-handle `WasCacheHit()`).
    Linked code uses `CodeModel::Small` + `Reloc::PIC_` over an explicit
    `ObjectLinkingLayer` with a 2 GiB slab `JITLinkMemoryManager` (`M10`,
    `61624c4d..8cbb0f4f`, real-page `ProcessMemoryBudget` charging).
- `tier_c0.{hpp,cpp}` — LLVM-free vectorized C++ `StageProgram` executor
  (`RunStageTierC0` wired into `jit.cpp` for `<64`-row tails, S8 slow paths,
  slab fallback, and LLVM-OFF builds; `ExecuteStageTierC0` is the `TileView`
  multi-op entry carried over to `2-J`).
- `op_traits.hpp`, `phys_type.hpp`, `tile_view.{hpp,cpp}`,
  `ir_editor.{hpp,cpp}` — Phase 1 shared `constexpr` operator/aggregate traits
  (`OpTraits`, `AggregateTraits`, `ErrorClass`, `Monotonicity`, comparison
  helpers), `PhysType` + `StringSlice`/`StringArena`/`Decimal128Bits`
  (extracted from `data_chunk.hpp`), independent 6-encoding `TileView` /
  `TileArena` / `TileColumnWriter` / `BufferPin` (64 B align + 64 B zero tail
  pad, `null_bm == nullptr <=> null_count == 0`, `TileViewFromDataChunk` /
  `MaterializeTileToDataChunk` boundary adapters), and `ScalarEditor` /
  `StageEditor` (O(1) RAUW, hash-consing, `U4a`).
- `lamb_facts.hpp`, `lamb_scalar.hpp`, `stage_program.{hpp,cpp}`,
  `stage_opt.{hpp,cpp}` — LLVM-free LambIR scalar/stage IR and analyses shared
  by `jit.cpp` and `executor/detail/`. `lamb_facts.hpp` defines the
  `Proven`/`Guard`/`Estimate` epistemic wrappers and G1–G5 fact lattices,
  including the `FreqScope = TemporalRank × IndexFiber` product lattice
  (`TemporalRank: Static < Query < Block < SubRegion < Tile < Word64 < Row`;
  `IndexFiber: Uniform < {Dict, Run} < Row`), `DomainKind`, `ErrorRegime`,
  `EffectFlags`, and `ReprFacts`. `stage_opt.{hpp,cpp}` attaches per-field
  `FactStrength` (`null_strength`/`error_strength`/`range_strength`, never
  laundering `kGuarded` into `kProven`); new passes must follow `U4a` (direct
  IR rewrite or exhaustively consumed fields — no advisory 0-reader `*Hint`
  side tables, enforced by `scripts/check_wiring.py`). E16
  (`HoistAcrossSiblingMasks`, `StageOptStats::masks_hoisted`) keeps one copy of
  an expression repeated under sibling `CASE`/`OR` arm masks: a total expression
  moves to the arms' lowest common ancestor, a fallible one only when the arms
  exactly cover that ancestor, so no row evaluates (or fails) an expression it
  did not evaluate before. `lamb_scalar.hpp` stores
  a topologically ordered, non-postorder explicit-mask SSA DAG (`kMask`
  dominance tree in `masks`, 3-operand side table `extra_operands`, static
  `kImm` in `imm_words`, query-bound `kFrameSlot(slot, eq_group)` for E8
  literal sharing, and `kDerivedFrame` for C8 frame-bound
  `LIKE`/`IN`/slice/`kDivMagicI64` descriptors populated by
  `PopulateLambDerivedFrame`), with explicit
  `num_inputs`/`num_frame_slots`/`num_derived` bounds and 16 B `InstMeta`
  Euler-tour dominance/scope metadata from `Analyze()`. `stage_program.{hpp,cpp}`
  defines the stage-level domain/op/barrier IR (`kScanCol`, `kFilter`,
  `kProject`, `kErrorBarrier`; `Valid()` rejects duplicate `kErrorBarrier`),
  serving as the single source of truth for `kPostLoop` vs `kPerLane` error
  sinking and expanding to the 18-family `StageProgram` in Phase 1.
- `collation.{hpp,cpp}` — the *static* collation an expression asks for:
  `CollationOfExpression` (a `COLLATE(x, 'spec')` call, a tagged literal, a
  column when a schema is given, and value-returning conditionals
  `CASE`/`IF`/`COALESCE`/`IFNULL`/`IFERROR`/`NULLIF`/`GREATEST`/`LEAST` whose
  branches agree — NULL is neutral, any other mix, including `und:ci` with an
  uncollated column or an untagged literal (evaluation does not tag it), is
  kNone; text functions such
  as `LOWER`/`SUBSTR`/`CONCAT` drop the runtime tag, so they are kNone too) and `CollationOfOrdering` (one collated key makes the whole ORDER BY
  case-insensitive; combine single keys with `ResolveCollation`). The plan
  and the sort operators read the key's collation from here; the
  *value*-resolved collation is
  `type/collation.hpp`. kNone does not promise untagged values:
  `ExpressionMayProduceCollation` says whether some branch, field or element can
  still yield a given tag, answering yes for what it cannot see through
  (`AddIndexJoinAlts` uses it to keep `und:ci` probes off byte-ordered
  indexes). An outer column bound into a correlated subquery is a
  `BoundColumnExp` constant: its tag stays implicit like the column's, whereas
  any other tagged constant counts as an explicit `COLLATE()`; code that copies
  or folds a constant goes through `FoldedConstantExp` to keep the difference.
  `COLLATE()` itself lives in the function-call
  evaluator and resolves the spec through `CollationOfSpec`, the same rule
  the batch evaluator uses.
- `rewrite.{hpp,cpp}` (`ExpressionPattern/Rule/RuleSet/Rewriter`,
  `ExpressionRuleSet::Default`: folding, boolean identity, De Morgan,
  comparison canonicalization, `sarg_simplify` (which also closes
  column-vs-column `<`/`<=`/`=` chains inside an all-non-throwing predicate
  conjunction: derived constant bounds, every weak cycle (an SCC of the
  `<=`/`=` graph with a non-`=` edge, e.g. `a <= b AND b <= c AND c <= a`) ->
  the spanning chain `a = b AND a = c`, strict cycles / emptied ranges ->
  FALSE), and SARGability rewrites),
  `sarg_set.{hpp,cpp}` (`SargDomain`/`SargInterval`/`SargSet` sorted disjoint
  interval algebra over exact non-coercing scalar domains, including INTERVAL
  as a dense domain under the evaluator's field-wise (months, days, nanos)
  order),
  `proto_text.*`/`proto_schema.*`
  (serialization + `ScopedComplianceEnumOrdering`), `expr_simplify_oracle.*`
  (fuzz oracle).
- `statement.hpp` — SQL `Statement` / `SelectStatement` / `JoinType` /
  `SetOperationTree` IR (moved from `query/` in Wave 10 so `plan/` and
  `executor/` read it downward without layering debt).
- `data_chunk.{hpp,cpp}`, `selection_vector.{hpp,cpp}`, `zone_map.{hpp,cpp}` —
  batch chunk representation, validity/selection masks, and block zone maps
  (moved from `executor/` into `expression/` / `tinylamb_expression` in
  Wave 10 so `table/` and `plan/`
  depend downward cleanly with zero allowlisted edges).

## Rules for new operators

AST first (`Expression::Evaluate` is the semantic reference), then the
canonical `StageProgram` / `Tier C0` path, then `LambSSA` lowering into
`EmitLambSsaToLlvm` (`expression/lamb_ssa.{hpp,cpp}`, `lamb_ssa_codegen.cpp` —
general `StageProgram` ops only, never a standalone per-operator or
query-shape JIT kernel; keep AVX2/NEON symmetry and 4-way parity across AST /
`Tier C0` / `Tier D` / `Tier A-B`). Run `differential_test`, `lamb_ssa_test`,
`stage_opt_test`, `scalar_utils_test`, `jit_test`, `rewrite_test`,
`expression_test`, `function_call_test` (and `executor/data_chunk_test.cpp` for
`DataChunk` / `SelectionVector` / `ZoneMap`), plus
`scripts/check_wiring.py --strict-stale` and (for JIT edits)
`scripts/check_jit_ir_gate.py`.
