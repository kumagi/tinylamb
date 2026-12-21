# `expression/` — Layer 7 three-tier evaluation (AST / Bytecode / JIT)

`Expression::Evaluate` on the AST is the **semantic reference**. Bytecode and
JIT are fast paths only — never introduce divergent behavior.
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
`CASE` `WHEN` conditions, and `Aggregate`/`Window` `WHERE` filters, and resets
to `kValue` under `NOT`, `IS [NOT] NULL/TRUE/FALSE`, `XOR`, comparisons, `CASE`
`THEN`/`ELSE`, and all other nodes. `bytecode.cpp` shares
`ExpressionRuleSet::DefaultValueContext()` / `FilterValueContext()` directly
(the manual `MakeValueRules` removal list is retired), keeping bytecode values
identical to AST values. `set_schema(schema, trust_not_null)` and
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
- `bytecode.{hpp,cpp}` — stack VM (`kLoadColumn/kLoadConstant/
  kBinaryInt64/Double/Varchar/Date/Numeric/Temporal/kUnary…/kInInt64Set/kJumpIfFalse/
  kJumpIfTrue/kJump`).
  Short-circuit jumps preserve three-valued AND/OR + error conditions;
  unsupported shapes return `nullopt`/false and fall back to AST
  (env var `TINYLAMB_DISABLE_BYTECODE` to disable).
- `jit.{hpp,cpp}` — optional LLVM ORC (`TINYLAMB_HAS_LLVM`), strictly scoped to
  **expression-tree & stage fusion** (`JitInt64Kernels` with direct `uint64_t*`
  `LambScalar::Output::nulls` bitmaps, fused INT64/DOUBLE selection and
  projection, `JitProbe`, and `JitGroupAggKernel` inner-loop fusion; the legacy
  `JitBranchlessProgram` / `BranchlessCache` / `TINYLAMB_DISABLE_FAST_COMPOSE`
  have been retired, and `JitBatchKernel` in `jit_batch.hpp` runs its thin
  C++ control loop with general `kStage` / `kTryStage` span callbacks and no
  LLVM codegen). It runs the tiered M5 LLVM middle-end (`TINYLAMB_JIT_TIER=a|b|d`
  overrides; `tier` is part of all 3 JIT cache keys, with pre/post
  `verifyModule`): Tier A (`always-inline` + lean `PassBuilder` pipeline with
  `loop-rotate` + `licm`, no `LoopVectorize`/`SLPVectorize`, default for
  single-row `JitProbe`, flat error-sinkable/explicit-SIMD stages, and
  `JitGroupAggKernel`), Tier B (target-aware `O2`, `CodeGenOptLevel::Default`,
  default for packed/non-sinkable stages and batch probe), and Tier D
  (diagnostic: strips optional
  attrs/metadata/poison flags, disables loop vectorization, `mem2reg`,
  `CodeGenOptLevel::None`, plus entry-point pointer-disjointness checks);
  `TINYLAMB_JIT_DISABLE_OPT=1` disables opt passes and `TINYLAMB_JIT_DUMP_DIR`
  dumps `.pre.ll`/`.ll`/`.o` files, under
  `JitCacheRegistry` budgeted singleflight caches (with non-compiling
  `JitInt64Kernels::Lookup*` cache-hit queries). Runtime helpers are registered
  via ORC `absoluteSymbols` (no `inttoptr` calls); LLVM-version attribute
  differences are isolated in `jit_runtime.hpp`. **Do not add new operator-specific or
  query-shape JIT kernels** — rely on the unified vectorized `DataChunk` /
  `TupleDataCollection` runtime for operator baseline speed, reserving JIT for
  general expression-tree fusion.
- `lamb_facts.hpp`, `lamb_scalar.hpp`, `stage_program.{hpp,cpp}` — LLVM-free
  LambIR scalar and stage IR shared by `jit.cpp` and `executor/detail/`.
  `lamb_facts.hpp` defines the `Proven`/`Guard`/`Estimate` epistemic wrappers
  and G1–G5 fact lattices (`FreqScope`, `DomainKind`, `ErrorRegime`,
  `EffectFlags`, `ReprFacts`). `lamb_scalar.hpp` stores a topologically ordered,
  non-postorder explicit-mask SSA DAG (`kMask` dominance tree in `masks`,
  3-operand side table `extra_operands`, static `kImm` in `imm_words`,
  query-bound `kFrameSlot(slot, eq_group)` for E8 literal sharing, and
  `kDerivedFrame` for C8 frame-bound `LIKE`/`IN`/slice descriptors populated by
  `PopulateLambDerivedFrame`), with explicit `num_inputs`/`num_frame_slots`/
  `num_derived` bounds (no appearance-order constraint) and 16 B `InstMeta`
  Euler-tour dominance/scope metadata from `Analyze()`. `stage_program.{hpp,cpp}`
  defines the stage-level domain/op/barrier IR (`kScanCol`, `kFilter`,
  `kProject`, `kErrorBarrier`), serving as the single source of truth for
  `EmitStage` `kPostLoop` vs `kPerLane` error sinking.
- `collation.{hpp,cpp}` — the *static* collation an expression asks for:
  `CollationOfExpression` (a `COLLATE(x, 'spec')` call; everything else is
  kNone) and `CollationOfOrdering` (one collated key makes the whole ORDER BY
  case-insensitive; combine single keys with `ResolveCollation`). The plan
  and the sort operators read the key's collation from here; the
  *value*-resolved collation is
  `type/collation.hpp`. `COLLATE()` itself lives in the function-call
  evaluator and resolves the spec through `CollationOfSpec`, the same rule
  the batch evaluator uses.
- `rewrite.{hpp,cpp}` (`ExpressionPattern/Rule/RuleSet/Rewriter`,
  `ExpressionRuleSet::Default`: folding, boolean identity, De Morgan,
  comparison canonicalization), `proto_text.*`/`proto_schema.*`
  (serialization + `ScopedComplianceEnumOrdering`), `expr_simplify_oracle.*`
  (fuzz oracle).
- `statement.hpp` — SQL `Statement` / `SelectStatement` / `JoinType` /
  `SetOperationTree` IR (moved from `query/` in Wave 10 so `plan/` and
  `executor/` read it downward without layering debt).
- `data_chunk.{hpp,cpp}`, `selection_vector.{hpp,cpp}`, `zone_map.{hpp,cpp}` —
  batch chunk representation, validity/selection masks, and block zone maps
  (moved from `executor/` into `expression/` / `tinylamb_expression` in
  Wave 10 so `BytecodeColumnView`/`BytecodeColumnSink`, `table/`, and `plan/`
  depend downward cleanly with zero allowlisted edges).

## Rules for new operators

AST first, then Bytecode, then (only if INT64-narrow) JIT. Run
`differential_test`, `bytecode_test`, `jit_test`, `rewrite_test`,
`expression_test`, `function_call_test` (and `executor/data_chunk_test.cpp`
for `DataChunk` / `SelectionVector` / `ZoneMap`).
