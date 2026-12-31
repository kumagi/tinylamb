# Cascades Optimizer Improvements

This document tracks the incremental work required to turn tinylamb's Cascades
framework into a production-grade query optimizer, replacing the remaining
hand-written portions of `plan/optimizer.cpp`.

> Revision 2026-12: Phases 1–9 are complete (audited during the 2026-08/09
> handovers; see Handover Logs below). Phase 10 records the unified full-query
> Memo and general subquery-unnesting roadmap required for warm-execution parity
> alongside LambIR ([`docs/ir/74-lambir.md`](ir/74-lambir.md)).

## Handover Log (2026-08)

Audit found the plan-level LIMIT work half-wired, producing wrong results:

- **Double application**: the optimizer folded LIMIT/OFFSET into the plan
  (`LimitPlan`) while `sql_engine.cpp` unconditionally wrapped another
  `LimitExecutor`. `SELECT ... ORDER BY a DESC LIMIT 2 OFFSET 1` returned one
  row instead of two. Fixed by adding `PlanBase::EnforcesLimit()`; the engine
  skips its wrapper when the plan already enforces the exact limit/offset.
- **Truncation before sort**: the `limit` implementation rule folded a
  truncating `LimitPlan` even when the child did not deliver a required
  ordering; the engine would then sort the truncated stream (wrong top-N).
  The rule now passes the child through unchanged in that case, leaving
  Sort+Limit to the engine (O6 soundness).
- **DISTINCT interaction**: DISTINCT is applied by the engine *above* the
  plan output, so a plan-level limit would truncate before dedup. The engine
  therefore withholds LIMIT from `QueryData` when `select->Distinct()` is
  set; Distinct → Sort → Limit stays ordered correctly above the plan.
- **Nested-loop predicate loss**: the `nested_loop_join` implementation built
  a cross product but reapplied only non-equality residuals, even though the
  cross-product executor does not enforce equality keys. With hash/index join
  rules disabled this returned unrelated row pairs. It now evaluates the full
  join predicate; the physical-rule subset sweep guards this fallback path.

Regression guards added to `query/query_test_part*.cpp` (`query_test` target;
`SqlEngineSelectOrderByLimitOffset` covers unordered ORDER BY+LIMIT+OFFSET,
plain LIMIT+OFFSET single application, and DISTINCT+LIMIT).

## Handover Log (2026-09, suite-green pass)

Three defects surfaced while re-running the widened suite; all fixed with
regression guards:

- **ORDER BY over an output alias lost its key on aliased self-joins.**
  `SELECT p1.id, p2.id AS other_id ... ORDER BY p1.id, other_id` degraded
  every tie of `p1.id` to hash-build order: the sort key resolved through the
  projected output schema first, where `FindColumn`'s bare-name fallback let
  the qualified `p2.id` reference be captured by the projection's same-named
  bare `id` column of the *first* input. `Lookup` now resolves every scope
  exactly first and only applies the degraded-metadata bare-name fallback in
  a second pass (`executor/detail/expression_eval.cpp`). Guard:
  `OrderByAliasKeyResolvesAcrossSelfJoinScopes`, plus the compliance case
  `adaptive_join_switches_after_outer_cardinality_surprise`.
- **Typed arithmetic rewrites on column operands.** The aspirational
  compliance contract (`optimizer_arithmetic_high_expectations.test`) pins
  `-1 * a` → `-a`, `a + a` → `a * 2`, and INT64 add/subtract/multiply
  constant reassociation on columns — shapes the schema-less rewriter cannot
  see because column result types need the input schema.
  `RewriteTypedArithmetic` (`expression/rewrite.cpp`) now implements them:
  sign absorption is exact for INT64 and IEEE doubles, repeated-addend
  doubling likewise, and constant reassociation is INT64-only with
  overflow-checked constant combines (overflow skips the rewrite). Unit
  coverage in `expression/rewrite_test.cpp`
  (`TypedSignAbsorptionAndRepeatedAddend`,
  `TypedConstantReassociationStaysExact`).
- **Golden-result comparisons for join-order-sensitive chains** (the last
  open Phase 9 item): `JoinChainMatchesGoldenResultUnderRuleSubsets`
  captures the golden output of a four-relation chain under the default rule
  set, then sweeps every logical join-order subset (full physical set) and
  every physical-rule subset (full logical set), requiring row-for-row
  equality against the golden sequence.

## Optimizer Capability Follow-ups (2026-08, post-Phase 8)

Three improvements landed after auditing the aliased/self-join path:

1. **Index nested-loop join for renamed (aliased) inputs**
   (`implementation_rules.cpp`, `product_plan.hpp`). The index-join branch
   now locates the owning relation key for statistics, translates join-key
   qualifiers to physical names, and declares a renamed full-width output
   schema via a new `ProductPlan` constructor — previously the alias-
   qualified keys never matched the physical schema, silently disabling
   index joins for every self-join. A soundness guard skips index joins when
   the right scan group carries a pushed filter: the lookup join executor
   probes the raw table through its index and bypasses the child plan, so a
   filter implemented by that child would otherwise vanish.
2. **Ordering visibility across renames** (`plan/relation_rename_plan.*`).
   The rename is now a dedicated positional pass-through plan whose
   `IsOrderedBy` translates requests back to physical names and whose
   executor surfaces a `Rename:` node in EXPLAIN. Aliased ORDER BY + LIMIT
   queries regain index-provided-order credit and Top-K folding
   (`AliasedOrderByLimitFoldsTopK`).
3. **Constant IN lists drive point-union index access**
   (`executor/index_scan.*`, `plan/index_scan_plan.*`). A constant IN list
   on a leading index key becomes one point range per distinct value,
   offered as an alternative against full/range scans; the IN conjunct stays
   in the scan predicate so correctness never depends on bound tightness.
   Point unions and OR-of-prefix ranges build sorted, disjoint ranges and
   advertise the full key order, so an ORDER BY on the key (or any prefix)
   needs no Sort.

Routing note: plain multi-table joins with table aliases now go to the
cost-based optimizer; the relational-engine EXPLAIN/spill tests that pin
relational internals use a semantically neutral `EXISTS` marker to stay on
that path.

---

## Current Status

**Phases 1–7: complete.** Summary of what exists:

- Logical operators in `plan/cascades.hpp`: 28 `LogicalOperator` kinds (`kScan`,
  `kJoin`, `kOuterJoin`, `kCrossJoin`, `kSemiJoin`, `kAntiJoin`, `kSelection`,
  `kProjection`, `kAggregation`, `kSort`, `kTopN`, `kDistinct`, set operations
  `kUnion`/`kUnionAll`/`kIntersect`/`kIntersectAll`/`kExcept`/`kExceptAll`,
  `kLimit`, `kEmpty`, `kValues`, `kDummyScan`, `kWindow`, `kUnnest`,
  `kRecursiveCte`, `kApply`, `kSample`, `kRelational`) with payload storage,
  payload-aware `Fingerprint()`, arity validation in `Memo::AddExpression`, and
  derived root-layer groups (`EnsureDerivedGroup`) tagged
  selection/aggregation/projection/limit/distinct/sort/topn/window.
- Predicate pushdown: WHERE decomposition into `ConjunctInfo` at memo build;
  rules `split_selection_over_join`,
  `push_selection_into_scan` (scan-group filters), `merge_selections`.
  Join conditions attach to their deepest covering join (`Memo::NewJoin`),
  so every conjunct applies exactly once per root-to-leaf path.
- Projection handling: required-column computation flows into scans via
  `RuleContext::scan_projections` (global touched-set approximation, adequate
  for conjunctive queries); multi-table `SELECT *` expansion works.
- Implementation rules moved out of the optimizer core into
  `plan/implementation_rules.cpp` (46 registered rules covering scans,
  selection, projection, aggregation, sort/topn/distinct/limit, set operations,
  in-memory/hybrid hash join, outer/semi/anti/cross joins, index join, nested
  loop join, window, unnest, values/empty/dummy/recursive-cte/sample, and
  opaque relational). No thread-local context; explicit
  immutable `RuleContext` instead.
- Physical properties: `RequiredChildProperties` derivation (joins and
  aggregation drop ordering/row-position requirements), ordering modeled as a
  property with N·log N sort penalties for non-delivering alternatives,
  `access_method` hint, reserved `distribution` field, `limit_hint` enabling
  Top-K costing on order-delivering scans.
- Cost model: selectivity from `TableStatistics::EstimateSelectivity`; join
  cardinality starts from `ColumnStats::EstimateJoinMatches` per equality key,
  normalized by each side's population (MCV, NULL mass, histogram/domain
  overlap, and NDV fallback). Composite keys use independence backoff floored
  at the most selective key, then cap at the cross product; missing stats fall
  back to the cross product. Hybrid hash-spill penalty and estimated rows are
  threaded through `PlanAlternative`/`BestPlan`.
- Exploration: worklist-based (`DrainTouchedGroups`, expression cursors — no
  fixed pass cap, but bounded by hard step caps `kMaxExploreSteps = 20000`,
  `kMaxExploreRuleSteps = 50000`, and `search_step_budget`, setting
  `explore_limit_reached_` when hit), per-rule operator hints (`Rule::MayApply`), disconnected-cut
  pruning in `join_enumeration` (`Memo::CutConnected`), graceful degradation
  via per-group expression caps (`Memo::Degraded()`).
- Diagnostics: `OptimizerOptions::dump_memo` logs Memo contents plus chosen
  plan.

`plan/optimizer.cpp` no longer contains the DP-era search logic; it serves as
the QueryData→Memo façade and also hosts statement-level rewrites and lowering
helpers including `TryEliminateUnusedOuterJoin`, `TryDecorrelate` (semi/anti
wrapping), `ExtractWindowCalls`, `SupportsGrouping`/`OptimizeGrouping`, and
`OptimizeRelational`.

## Optimizer-local Design Decisions (O1–O6; separate from docs/design.md D1–D11)

- **O1 Group identity**: Selection/Projection/Aggregation/Limit live as
  expressions inside groups sharing their child's relation set; derived
  root-layer groups disambiguate via tags. Fingerprints include payloads
  (canonicalized conjuncts).
- **O2 Property derivation**: `SearchEngine::RequiredChildProperties`.
- **O3 Cost units**: rows accessed; estimates as above.
- **O4 Context plumbing**: `RuleContext` replaces the former thread-local.
- **O5 Join-graph metadata**: conjunct masks on the Memo
  (`CutConnected`, `JoinGraphDisconnected`).
- **O6 Ordering/LIMIT/DISTINCT boundary**: the Memo carries root-layer
  `kDistinct` / `kTopN` / `kSort` groups with `distinct` and `topn`
  implementation rules (and the limit rule folds Sort+Limit into `TopNPlan`).
  The engine remains the safety net for post-plan Distinct, Sort, and Limit:
  under the default pipeline path, `PipelineLowering` applies `post_distinct` /
  `post_sort` / `post_limit` (legacy executor wrappers run only on the
  non-pipeline branch), skipping each stage only when the plan proves
  satisfaction (`EnforcesDistinct`, `IsOrderedBy`, `EnforcesLimit`).

## Phase 8 — Query Coverage Gaps

Completed 2026-08 unless noted. Routing contract after this phase:

- **Optimizer path (cost-based)**: single-relation queries; multi-relation
  queries with or without explicit table aliases (unaliased sources use their
  table name as relation identity) — including self-joins of one
  physical table; plain INNER/CROSS `JOIN ... ON` (the engine folds the ON
  conjunction into WHERE before planning); plain single LEFT JOIN over two
  base tables with an explicit ON (M6 slice: ON rides the `kOuterJoin`
  predicate via `Memo::NewOuterJoin`, WHERE over the null-supplying side
  stays above the join); left-deep LEFT chains, including an inner prefix,
  lower to nested `kOuterJoin` nodes so the outer hash and nested-loop
  executors run, with WHERE rechecked above the chain and only
  preserved-prefix conjuncts pushed into scan filters; single-table
  uncorrelated FROM-subqueries without outer stars/grouping (M5 slice: flattened
  by `FlattenDerivedSources` / `FlattenOneDerivedSource` before routing — inner
  `SELECT *`, including `EXCEPT`/`REPLACE`, is expanded against the base schema
  and flattened, with inner WHERE merged into WHERE or — for a null-supplying
  outer side — into ON); singly-referenced
  non-recursive single-table CTEs (M4 slice: inlined by
  `InlineSingleUseCtes` into derived sources, then flattened by M5);
  multiply-referenced CTEs through shared High IR producers, including
  bounded inputs. Recursive CTEs expose the anchor, recursive steps and
  delta inputs in [the same program](ir/73-execution-contract.md). Window
  functions over flat queries without grouping (M-window slice: hoisted by
  `ExtractWindowCalls` into kWindow nodes with a `WindowExecutor`
  delegating to the canonical evaluator; QUALIFY lowers to a Selection
  above the nodes); single-table non-TLCS grouped queries by default via
  `TryLowerGroupedStatementToPipeline` over `Optimizer::Optimize(core)` (with
  `OptimizeGrouping` available under `TINYLAMB_GROUPED_ROUTE=cascades`); and
  unqualified unique column references across multiple relations (ambiguity
  diagnostics are enforced in `QueryData::Rewrite`).
- **Relational path (heuristic)**: RIGHT/FULL
  JOIN chains (single RIGHT/FULL edges route through Cascades since M6+1),
  mixed outer+inner graphs / USING / nested joins / outer joins with grouping,
  FROM-subqueries with aggregation, outer stars, correlation or multiple tables,
  multi-table GROUP BY/HAVING (and
  single-table grouped shapes that fall back from the grouped pipeline), and
  non-decorrelated subquery expressions
  (`NeedsRelationalEvaluation`; OR is no longer a routing boundary, and
  canonical WHERE `IN`/`EXISTS`/`NOT EXISTS` shapes that pass
  `CanUseDecorrelatedSubqueryOptimizer` route through `TryDecorrelate`).

Implemented in this phase:

- [x] Table aliases and self-joins. Relation identity = alias when given,
      else table name (`QueryData.from_` + `aliases_`); scan implementations
      rename their output schemas to the relation identity
      (`RenameToRelation`, `plan/implementation_rules.cpp`) while translating
      pushed conjuncts down to physical names (`QualifyDown`). Memo groups,
      join conditions, and root projections all speak the alias-qualified
      names, so `FROM t AS a JOIN t AS b ON a.k = b.k` plans and executes
      correctly through Cascades, including index-backed range selection on
      one side.
- [x] INNER/CROSS `JOIN ... ON` through SQL: conditions fold into WHERE and
      attach to their deepest covering join (`Memo::NewJoin`); non-equality
      residuals apply above the cross product.
- [x] Disjunctions: `NeedsRelationalEvaluation` no longer treats OR as a
      complexity boundary — it just recurses into the two operands. Cost-based
      scan rules derive either a full-scan residual or a union of disjoint
      composite-prefix index ranges, and `or_to_union` can expand OR into a
      UNION in the Memo, so disjunctive predicates stay inside pushdown
      reasoning. Covered by the optimizer's OR/index-union tests.
- [x] LEFT JOIN end-to-end correctness guarded by a dedicated test
      (`SqlEngineLeftJoinStaysCorrect`): the aliased join plans through
      Cascades and the outer executor null-pads unmatched rows.
- [x] Ambiguity diagnostics preserved: unqualified unique columns across
      multiple relations plan directly through Cascades, while ambiguous
      unqualified names are diagnosed and rejected in `QueryData::Rewrite`.

Deliberately not migrated to cost-based planning (functional via the
relational executor; each needs its own design note):

- Outer-join predicate pushdown inside the memo: `kOuterJoin` and the
  LEFT/RIGHT/FULL hash implementations now exist, and the M6 slice lowers
  single LEFT joins end-to-end (`QueryData::outer_joins_` +
  `Memo::NewOuterJoin` + `TryEliminateUnusedOuterJoin`; left-side pushdown
  and null-rejecting outer→inner reduction apply through the existing
  rules). M6+1 added single RIGHT/FULL lowering (join-type payloads, kinds
  1/2). Still outstanding: RIGHT/FULL chains, grouped
  outer joins, and a memo-level (vs statement-level) unused-outer-side
  elimination; null-rejection analysis must still gate every remaining
  pushdown rule and commutativity restriction.
- Subquery decorrelation into SemiJoin/AntiJoin: `in_list_to_semi_join` is
  registered and gated (semi/anti hash-join reduction is gated directly in
  `plan/implementation_rules.cpp`; see `docs/cascades_optimizer.md`), and
  statement-level `TryDecorrelate` (`plan/optimizer.cpp`) wraps canonical
  WHERE `IN`/`EXISTS`/`NOT EXISTS` conjuncts into semi/anti `ProductPlan`
  nodes (bypassing the relational route via
  `CanUseDecorrelatedSubqueryOptimizer`). Remaining non-canonical or nested
  IN/EXISTS shapes still evaluate via `subquery_runtime`. Further decorrelation
  shapes change cardinality estimation and need their own implementation rules.
- General projection pushdown across all operators: `push_projection_through_join`
  (plus `push_selection_through_projection` and `merge_projections`) is
  registered in `RuleSet::Default()` (`plan/cascades.cpp`, pruning inner-join
  children for qualified columns), alongside the `RuleContext::scan_projections`
  touched-set projection into scans. Extending rule-based projection pushdown
  to outer/semi/anti joins and remaining relational subquery shapes is still
  outstanding.
- RIGHT/FULL OUTER joins: single edges lower through the M6+1 slice; chains,
  USING and grouped shapes stay on the syntactic relational path and need
  null-rejection-aware rewrites.

## Phase 9 — Hardening

- [x] Plan-dump diagnostics (`dump_memo`).
- [x] End-to-end suites: `SqlEngineTpchTest` / `SqlEngineTpccTest` exercise
      the Cascades path and pass.
- [x] Widen golden-result comparisons for join-order-sensitive queries
      against captured outputs
      (`JoinChainMatchesGoldenResultUnderRuleSubsets`).
- [x] Deterministically sweep pseudo-randomized physical-rule subsets
      (`OptimizerOptions::disabled_implementation_rules`) and compare every
      executable plan after the engine's Sort/Limit safety-net semantics.
      `PhysicalRuleSubsetsPreserveOrderedLimitResults` covers alternative
      scan and join combinations and reproduces failures by a fixed seed.

## Phase 10 — Unified Full-Query Memo & General Subquery Unnesting (LambIR Warm-Parity Prerequisite)

See the [optimizer remediation plan](cascade.md) for reproduced SQL failures, prerequisites, and acceptance tests for this phase.

To ensure zero structural blind spots on cached warm executions alongside LambIR
([`docs/ir/74-lambir.md`](ir/74-lambir.md) §3, §6.7), Cascades must optimize the
entire query algebra inside a single Memo and decorrelate arbitrary subqueries
before `ImportLamb`:

- [ ] **10.1 Unified Full-Query Cascades Memo (Retire Post-Cascades Grouped-Tail Split)**:
      - Model multi-table `GROUP BY` (including `GROUPING SETS` / `ROLLUP` /
        `CUBE`), `HAVING`, `WINDOW`, `QUALIFY`, `DISTINCT`, and `ORDER BY` /
        `LIMIT` directly as logical and physical groups inside the single
        Cascades `Memo`, retiring the split `core_plan` + post-hoc
        `BindGroupedTail` attachment in [`plan/optimizer.hpp`](../plan/optimizer.hpp)
        and [`query/grouped_pipeline_lowering.hpp`](../query/grouped_pipeline_lowering.hpp).
      - Enable cost-based multi-table **Eager / Partial Aggregation Pushdown
        (`EagerAggOverJoin`)** across key-preserving and functional-dependency
        joins, cost-based `StreamAggregate` vs `HashAggregate` (plus the `Sort`
        enforcer) physical order
        delivery into parent joins and window operators, and unified cost
        comparison of `groupjoin` / `HighRepeat` weight propagation via the
        shared `PhysicalFacts` and `AggregateCapabilities` contract in
        `executor/detail/`.
- [ ] **10.2 Neumann-Kemper General Subquery Unnesting & Magic Sets**:
      - Generalize dependent-join (`kApply`) pushdown rules beyond canonical
        top-level `WHERE IN` / `EXISTS` conjuncts (`TryDecorrelate`) so
        arbitrary correlated subqueries — including correlation inside `OR` /
        `CASE` / `SELECT` projections, multi-level correlation, non-equi
        predicates, and `GROUP BY` / `HAVING` subqueries (e.g., TPC-H Q18) —
        unnest into set-oriented semi/anti/outer/group joins inside the Memo,
        preserving 3-valued logic, empty-group semantics, and single-row scalar
        subquery cardinality checks.
      - Introduce **Magic Sets** (sideways information passing of deduplicated
        outer correlation-key domains into expensive grouped or multi-join inner
        subqueries during unnesting) so inner aggregations never scan or group
        irrelevant partitions.
      - Restrict LambIR's `active_mask`-gated `PipelineCall`
        ([`docs/ir/74-lambir.md`](ir/74-lambir.md) §6.5) strictly to genuinely
        non-unnestable shapes (e.g., volatile or recursive dependent subqueries).

## Executor regression status

The four previously recorded direct-executor failures are resolved. Floating
point aggregate assertions use numeric tolerance, and NULL has defined hash
semantics so DISTINCT treats it as a value. The complete `executor_test` suite
passed in the 2026-08-26 validation; no current test count is asserted here.

---

## Notes for Other Agents

- Cascades logical operators, Memo, and search machinery live in
  `tinylamb::cascades`. Physical implementation rules are registered in
  `plan/implementation_rules.cpp` under `tinylamb` and directly depend on plan,
  executor, index, and value types. `RuleContext` carries explicit planning
  inputs; it does not hide those dependencies. Keep predicate rewrites in
  expression utilities (`TouchedColumns`, `SplitConjuncts`) and keep concrete
  physical dependencies in the implementation-rule layer.
- Soundness invariants that must not regress:
  1. Every WHERE conjunct is applied exactly once per root-to-leaf path
     (`Memo::NewJoin` canonicalization; never bypass it when synthesizing
     joins).
  2. A plan may only truncate (`LimitPlan`) when it delivers any required
     ordering; otherwise pass through.
  3. Post-plan Distinct → Sort → Limit ownership is gated by plan proofs
     (`EnforcesDistinct`, `IsOrderedBy`, `EnforcesLimit`): under the default
     pipeline path `PipelineLowering` applies `post_distinct` / `post_sort` /
     `post_limit` (while the legacy wrapper chain applies only on the
     non-pipeline branch), and the Memo may already satisfy these layers via
     `kDistinct` / `kTopN` / `kSort` rules so the engine must not double-apply
     them.
- If reality diverges from this document, update this document in the same
  change.
- Tests: `plan/cascades_test_part*.cpp` (`cascades_test`) for framework checks,
  `plan/optimizer_test_part*.cpp` (`optimizer_test`) for end-to-end integration,
  `query/query_test_part*.cpp` (`query_test`) for SqlEngine-level behavior.
