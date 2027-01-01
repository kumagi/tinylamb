# `plan/` — Layer 9 Cascades optimizer (logical info only)

Memo + transformation/implementation rules. `plan/` holds logical plan info;
concrete `EmitExecutor` bodies live in `executor/relational_factory.cpp`
(see `executor/AGENTS.md`; `hash_join_mode.hpp` moved to `executor/detail/` in
Wave 10, resolving V4 layering debt).

## Key files

- `plan.hpp` (`PlanBase`: `NodeKind` (`enum class PlanKind : uint8_t`),
  `EmitExecutor/ScanSource/GetStats/GetSchema/AccessRowCount/EmitRowCount/
  IsOrderedBy/OrderIsMeasured/EnforcesLimit/Dump` and parameter-slot /
  distinct / collation / EXPLAIN metadata) + one `*_plan.{hpp,cpp}` per operator
  (full/index/index-only/bitmap/minmax/multi-index-covering scan, projection,
  selection, product, merge-join, sort, topn, limit, aggregation, distinct,
  set-op, values, unnest, apply, recursive-cte, …). Every `PlanBase` subclass overrides
  `NodeKind()` so callers (`pipeline_lowering`, `rpt_transfer_pass`) dispatch
  via `PlanKind` without RTTI `dynamic_cast`s.
- `full_scan_plan.{hpp,cpp}` — `FullScanPlan` plus the **clustered index
  order** claim: `ClusteredOrderColumn(table, stats)` returns the single column
  whose stored ascending order a plain scan can *prove* (unique single-column
  key + NOT NULL + measured `ColumnStats::IsNonDecreasing()` + an unchanged
  `Table::LayoutGeneration()` + no in-place rewrite in this process;
  `Correlation()` is I/O locality only), and
  `PlanBase::DependsOnClusteredOrder()` lets the query engine keep such a
  statement out of the compiled-plan cache (the claim is revocable, so a plan
  that folded a LIMIT or an incremental sort on it must not outlive the
  statement). `IsOrderedBy` answers ascending/first key/bare column only (and
  requires any secondary clustered column to match `OrderCollation()`).
  `FullScanPlan` also stores the optimizer's `SearchIndexChoice`
  (`SetSearchIndexChoice` / `SearchIndex` / `SearchIndexDecided`, preserved by
  the narrowing constructor) so lowering does not re-pick a different search
  index.
  `PlanBase::OrderIsMeasured()` keeps that claim out of costing: an order
  measured from the layout still paid for a whole chain, so it neither wins
  the ordered-candidate preference nor the `ScoreForLimitProps` early-stop
  discount (`BuildFullScanAlt` sets `startup_cost = cost`;
  projection/selection/limit forward it).
- `collation_property` contract: `SortKey`/`TopNKey` carry the collation
  their expression resolves to (`expression/collation.hpp`) and override
  `PlanBase::OrderCollation()` / `OrderCollationAt()` (`FullScanPlan`,
  `BandJoinPlan`, `MergeJoinPlan`, and `WindowPlan` override them;
  `PlanBase::PinnedOrderSkip()` skips leading binary-equal pinned index keys so
  `OrderCollationAt(i - skip)` aligns with `Index[Only]ScanPlan`'s unpinned
  `provided_order_`, forwarded/translated through order-preserving wrappers;
  `MergeJoinAlternative`, `ChildDeliversGroupKeyOrder`, `ImplSortDistinct`, and
  `ImplLimit` compare per-key collations);
  `PhysicalProperties::collation` (empty = the engine default, i.e. binary)
  travels in `Key()` and EXPLAIN, and `SatisfiesOrderingCollation(plan,
  required)` decides whether a delivered order may serve a requirement — a
  case-insensitive order is *not* a binary order, so `ORDER BY x COLLATE
  'und:ci'` never folds into a scan/index order. The row-shaping wrappers
  (projection/selection/limit) forward the claim. Dead `PhysicalProperties`
  fields (`distinct`, `partition_by`, `bloom_filter_keys`, `is_unique`,
  `join_multiplicity`) have been removed from both the struct and `Key()`.
  Test: `./build/collation_property_test`.
- `sort_plan.{hpp,cpp}` — one logical ORDER BY, two memory shapes:
  `BufferedSortPlan` (in memory) and `ExternalMergeSortPlan` (sorted runs +
  merge), both deriving from `SortPlan`, which keeps the whole ordering
  contract (`IsOrderedBy` / `OrderCollation` / row counts / parameter slots;
  neither `SortPlan` nor `SortDistinctPlan` forwards `EnforcesLimit` from its
  child) and its historical "Sort" rendering, so existing
  `dynamic_pointer_cast<SortPlan>` callers keep working. The only per-shape
  logical information is `SortMemoryPolicy{memory_budget_bytes,
  estimated_row_bytes}`; `SortRowCapacity(policy)` turns the budget into a row
  count and `MakeSortPlan(child, keys, estimated_rows, policy)` is the single
  place the choice is encoded. The single `sort` implementation rule (which
  absorbs former `sort_external_merge`) runs `PrepareSortShape` and
  `MakeSortPlan` once, eliding an already-ordered child or emitting whichever of
  `BufferedSortPlan` / `ExternalMergeSortPlan` matches `SortRowCapacity(policy)`.
  Each shape has its own `EmitExecutor` in `executor/relational_factory.cpp`.
  Test: `./build/sort_shape_test`.
- `aggregation_plan.{hpp,cpp}` — one GROUP BY payload, two physical
  algorithms (`SortAggregatePlan` / `AggregationStrategy::kSort` is retired).
  `AggregatePayload{group_keys, aggregates, having, estimated_groups, memory}`
  is what every shape receives, and the base `AggregationPlan` keeps the whole
  contract (payload accessors, output schema = keys then aggregates, row counts,
  parameter slots, `EnforcesDistinct` — one row per group, so the keys are
  unique by construction) plus its historical per-strategy rendering, so
  `dynamic_pointer_cast<AggregationPlan>` and the keyless scalar callers keep
  working. `AggregateMemoryPolicy` is the only per-shape logical information:
  `AggregateGroupCapacity` turns the budget into groups, which is what makes
  the memory decision decidable from an estimate. The two shapes differ in the
  *order they promise*: `HashAggregatePlan` promises none (ordered consumers
  over an unordered input get a `Sort` enforcer), and `StreamAggregatePlan`
  promises the group-key order (ascending, NULLS first) under its input-order
  contract (`RequiresOrderedInput()`, false for a keyless payload — one group is
  order independent). `OrderCollation` resolves over the group keys, so a
  collated key folds the delivered order like a `SortPlan` does. The
  `aggregation` implementation rule builds the payload from the node's
  `grouping_sets`/`partition_by` and offers `HashAggregatePlan` always, plus
  `StreamAggregatePlan` when keyless or when the child already delivers the
  group-key order (`ChildDeliversGroupKeyOrder`). `HashAggregatePlan` prices
  its spill with `EstimateMemorySpillCost` (`O(N * log_F(N / M))` over
  `AggregateMemoryPolicy`, zero while estimated groups fit
  `AggregateGroupCapacity()`).
  Test: `./build/aggregate_shape_test`.
- `cascades.{hpp,cpp}` — `Memo/Group/LogicalExpression/Pattern/Rule/RuleSet/
  SearchEngine/PhysicalProperties/ImplementationRule/BestPlan`. Groups are
  keyed by relation-set + tag; each `Group` owns its scan filter so
  alternatives stay semantically identical; expression cap 4096 degrades
  gracefully (`Degraded`). `Memo::CutConnected(left_mask, within_mask)` rejects
  hyperedges spanning outside `within_mask` (`(mask & ~within_mask) == 0`);
  `cascades.cpp` and `cascades_predicate_rules.cpp` support `ValueType::kBytes`
  and native temporal (`kTimestamp`/`kDatetime`/`kTime`/`kInterval`)
  constant/predicate rules and propagate errors cleanly
  via `StatusOr` (no `CHECK_MSG` abort). `Memo` bills estimated memory in
  64 KiB batches against `ProcessMemoryBudget` (`kQuery`) and wires
  `SetJoinCardinalityCallback` / `SetJoinCostBudget` into `RelDpHypSolver`.
  `SearchEngine::Optimize` honors thread cancellation plus
  `RuleContext::transaction` cancellation and deadline, and
  `cascades::EstimateSortPlanCost` (with `EffectivePlannerDop`) is the single
  sort-cost formula across `ImplementSort`, `EnsureOrderedInput`, `TopN`
  `WITH TIES`, `ImplSetOp`, `ImplSortDistinct`, and sort enforcers (keeping
  `spill_io` unscaled by DOP). `PlanAlternative::cost_breakdown` and
  `BestPlan::cost_breakdown` propagate `cost_model::PlanCost` components
  (`cpu`, `seq_io`, `rand_io`, `mem_bw`, `spill_io`, validated via
  `PlanCost::IsFinite()` and logged under `TINYLAMB_PLAN_PROFILE`).
  `PlanAlternative::child_cost_override` + `BestPlan::children_cost` allow
  `IndexJoin`, `LateMaterializationJoin`, `SkipScanDistinct` (`0.0`), and
  `Limit(Sort->TopN)` to price local work without double-counting child costs.
  `SearchEngine` caches one canonical `GroupCardinality` per
  `(GroupId, filter_version)` (invalidated on `Memo::Revision()` /
  `ExploreForTest()`):
  `kEmpty` (`0`) → `cardinality_oracle` → `ce_feedback` (gated by
  `Group::HasBaseCardinality()`) → `GroupId`-independent canonical logical
  estimate (`EstimateLogicalLeafCardinality` /
  `EstimateLogicalOperatorCardinality`, exhaustive over all `LogicalOperator`s
  and sharing `EstimateOutputRows` with `WindowPlan`, `SetOperationPlan`,
  `TopNPlan`, `UnnestPlan`, `RecursiveCtePlan`, `ApplyPlan`, and `SamplePlan`)
  → `max_1_row` clamp, exposed via `RuleContext::group_rows` and applied to
  every alternative's `estimated_rows` and sort-enforcer penalty; LIMIT
  early-stop scoring runs solely through `ScoreForLimitProps` over
  `(startup_cost, total_cost)` (former `ApplyLimitHint` is deleted).
- `output_statistics.hpp` — shared `plan_detail::{ProjectedStats, GroupedStats,
  JoinedStats, RemapFunctionalDeps, RemapRowSample, EstimateDistinctExprs,
  MakeUniformIntRangeStats, ExtractNumericMoments, MakeBoundedNormalStats,
  EstimateUnmeasuredTableRows}` (defined in `projection_plan.cpp`,
  `aggregation_plan.cpp`, `product_plan.cpp`) plus inline `EstimateColumnBytes`
  / `EstimatePlanRowBytes` (shared by `ProductPlan::BuildLeft()` and
  `cascades_search.cpp`). `ProjectedStats` derives stats for constants,
  monotone/non-safe `CAST`, `COALESCE`/`IFNULL` (keeping MCV/histogram
  disjoint), `LOWER`/`UPPER`, and evaluates safe expressions on `row_sample_`
  (also preserved on narrowed `FullScanPlan` and unbounded `IndexOnlyScanPlan`).
  `GroupedStats` keeps key MCV/histogram/FDs (with `norms_exact_upper=false` on
  estimated `sqrt(nn)`) and derives Fent–Neumann output distributions for
  `COUNT`/`COUNT(DISTINCT)`/`SUM`/`AVG`/`MIN`/`MAX`/`ANY_VALUE`. `JoinedStats`
  is shared by `ProductPlan`, `MergeJoinPlan`, `BandJoinPlan`, and
  `LateMaterializationJoinPlan` (equi-key NDV clamp, `[min, max]` intersection,
  non-null-safe NULL clearing, outer-join unmatched NULL padding, layout-proof
  clearing). `PlanBase::ResourceId()` is the canonical `Plan` node ID for
  `EXPLAIN ANALYZE` / `RuntimeFacts`, and all non-leaf `PlanBase` subclasses
  override `PlanChildren()`. `LpBound` in `implementation_rules.cpp` accepts
  only unfiltered base-table counts from a fresh `LayoutGeneration()`
  (`!RowsRewrittenInPlace()`) with `NormsExactUpper()` or proven single-key
  uniqueness.
- `product_plan.{hpp,cpp}` — `ProductPlan::HasExplicitBuildSide()` and
  `ProductPlan::BuildLeft()` (weighted by estimated row bytes via
  `ColumnStats::AvgWidthBytes()`) are the single source of truth for HashJoin
  build-side orientation shared across `ProductPlan`, `implementation_rules.cpp`,
  `rpt_transfer_pass.cpp`, and `pipeline_lowering.cpp`. Supports left-built
  `RightSemi`/`RightAnti` (`PreferBuildLeft()`), `kMark`/`kSingle`, and
  right-side NULL elimination CE for `kNullAwareAnti`.
- `ir/{column_id,cte_registry}.hpp`,
  `normalize/{pass_manager,logical_tree,decorrelate,rbo_passes}.*`,
  `join_order/{dphyp,ikkbz_lindp}.hpp`, `search/order_fsm.hpp` —
  modular optimizer building blocks: integer `ColumnId`/`TableOccId`/`CteId`,
  `CteRegistry` (Orca `kCteAnchor`/`kCteProducer`/`kCteConsumer` with
  reverse-topological dead pruning, mandatory 1-ref inlining, column pruning,
  safe disjunctive predicate pushdown, per-site `cte_inline_consumer` CBO
  inlining, and implicit CSE lowering through `RelationRenamePlan::SetSharedCte`
  onto `OocSharedCteSink`/`OocSharedCteSource`), dynamic `RelBitSet`,
  deterministic `PassManager<QueryData>`, Stage 1b `LogicalTree`
  RBO (`rbo_passes.cpp`, incl. post-unnest `Single→LeftOuter`,
  `NullAwareAnti→Anti`, and `Mark→Semi/Anti/NullAwareAnti` reductions) and
  1-pass top-down Neumann D-Join unnesting (`decorrelate.cpp`, with cost-based
  Magic Sets, `OocHashJoinSink`-compatible 3VL `kMark` / `kNullAwareAnti`
  lowering, and `Memo::RegisterAuxTableAlias` on import), bottom-up
  `RelDpHypSolver` + CD-C conflict rules + Neumann–Radke `LinDP` (arbitrary
  $N > 63$), and Neumann–Moerkotte `ColumnOrderingEquivalenceSet`.
  Test: `./build/decorrelate_test`, `./build/optimizer_test`.
- `normalize/snapshot_bounds.{hpp,cpp}` — interval arithmetic behind the
  Stage 1b snapshot overflow proof. The CTE hard-throw gate
  (`CteExprHasHardThrow`, Step 2.5 branch specialization and Step 4
  disjunctive pushdown) rejects INT64/DOUBLE `+ - * /` and SUM because they
  can overflow on pruned rows; when the optimizer supplies
  `RboOptions::snapshot_column_bounds` (only for snapshot-exact statistics:
  measured, unsampled, `ModificationCount() == 0`, `LayoutGeneration()` equal
  to the table's, zero unanalyzed-mutation bound, no own writes, finite
  exact min/max, no NaN), exact `Int128` / outward-rounded DOUBLE intervals
  and overflow-checked row bounds may prove every row value and every SUM
  total stays in range on this snapshot. A rewrite relying on that proof
  calls `note_snapshot_proof`, so the plan is marked
  `DependsOnSnapshotProof()` and never cached past DML; unproven cases keep
  the strict gate. Test: `./build/snapshot_bounds_test`,
  `RboSargPropagationTest.CteDisjPushSnapshotOverflowProof`,
  `QueryTest.SnapshotOverflowProof*` (`next_rule_d_test`).
- `rpt_transfer_pass.{hpp,cpp}` — RPT semi-join transfer pass dispatches over
  `PlanBase::NodeKind()` across all 33 `PlanKind`s, rejects `Interval` and
  case-insensitive keys, guards `Collation` compatibility, and uses
  `ProductPlan::BuildLeft()`.
- `window_plan.{hpp,cpp}` — one kWindow node, two memory shapes.
  `WindowMemoryPolicy{memory_budget_bytes, spill_partition_count}` is the only
  per-shape logical information: `WindowRowCapacity` turns the budget into a row
  count and `WindowPolicyForRows(rows)` picks buffered-only (budget 0) while the
  child estimate fits the default 64MB, the spill-capable shape above it (a NaN
  estimate stays buffered; infinity spills). The buffered shape appends a column
  per call to the rows the child produced, so it keeps the child's ordering
  claim; the spill-capable shape drains the input into PARTITION BY hash spill
  files and emits one file at a time, so `IsOrderedBy` returns false whenever
  `SpillCapable()` — decided at plan time, before the runtime row count is
  known, so a mis-estimate can only be conservative. `CallsShareOnePartitionKey`
  is the safe-split condition: one row's file is chosen from that key, so calls
  with different PARTITION BY lists would cut each other's partitions and stay
  buffered. `Dump` names the shape only for the spill form. Test:
  `./build/window_shape_test`; the operator half is covered by `window_coeval_test`
  and the `OocWindowSink` forced-spill cases in `pipeline_p3b_test`.
- `multi_index_covering_scan_plan.{hpp,cpp}` — the covering case that no
  SINGLE index can serve: two or more indexes whose stored columns (key +
  INCLUDE, `Index::CoveredColumns()`) together cover every column the
  predicate and the projection touch. `ScanAlternatives` offers it only when
  no single index covers the set alone (that case stays `IndexOnlyScanPlan`),
  every participant carries a leading-key range (an index without one would
  force a full walk), a greedy minimal cover picks the set, an entry-retaining
  (`kVersionedUnique`) index is never a participant, and redundancy pruning
  leaves at least two. The node's schema is the union of the participants'
  stored columns in table slot order, so the executor can assemble rows
  positionally. Costed like a covering read (`kCoveringIndexCostFactor`).
  Its `EmitExecutor` takes `IndexOnlyScanPlan`'s stale-key gate around a read
  guard for EVERY participant, acquired in one index-root order.
- Rule families: `ExpressionRuleSet::Default` (56 rules; `RewriteContext`
  `kValue`/`kPredicate`, `predicate_only=21`, `root_only=4`, `allows_param=7`,
  `DefaultValueContext()=35`; folds, De Morgan, comparison canonicalization,
  SARGable rewrites…) → Stage 1a RBO (`plan/optimizer.cpp`, 7 `PassManager`
  passes) → Stage 1b RBO (`plan/normalize/rbo_passes.cpp`, 17 `LogicalTree`
  passes, incl. `normalize_right_outer_join`) → `cascades::RuleSet::Default`
  (19 logical CBO rules, incl. `cte_inline_consumer`, all 19 firing in SQL,
  0 shadowed) → `implementation_rules.{hpp,cpp}`
  (`DefaultImplementationRules`, 27 physical registrations using multi-op
  `ImplementationRule::target_mask_`: single `scan` [Index/Bitmap/FullScan],
  `vector_search`, `selection`, `sample`, `projection`, `aggregation`
  [Stream/Hash/MinMaxIndex], single `sort` [incremental +
  `BufferedSortPlan`/`ExternalMergeSortPlan`, see `sort_plan.hpp`], `window`,
  `topn`, `empty`, single `distinct` [hash/sort/skip-scan], single
  `set_operation`, `limit`, single `cte` [anchor/producer/consumer],
  `free_join`, `hash_join` [inner/outer/semi/anti/mark/single, single
  `HashJoinMode` candidate], `merge_join` [inner/outer/semi/anti],
  `band_join`, `index_join`, `late_materialization_join`, `nested_loop_join`
  [inner/outer/semi/anti/cross], `dummy_scan`, `values`, `derived_plan`,
  `unnest`, `apply`, `recursive_cte`; all single-table queries, including exact
  `MIN`/`MAX` endpoint lookup (`MinMaxIndexPlan` inside `ImplAggregation`),
  participate in Memo).
  Index nested-loop costing discounts the **probe half** of its per-left-row
  cost (`kOrderedLookupProbeFactor`) when the outer plan already delivers the
  probe key order (`DeliversProbeOrder` over `probe->left_columns`): sorted
  probes stay on the leaf the previous one used (or its neighbour), so the
  descent path and the leaf page stay resident. Measured (clustered) orders
  count — the order really is delivered; `OrderIsMeasured` only keeps them out
  of the LIMIT early-stop discount, and such statements are already excluded
  from the compiled-plan cache. It is a tie-breaker, not a requirement: the
  join does not yet ask its child for the probe order.
  Dynamic join filters: the hash-join implementation rule decides
  `ProductPlan::PreferDynamicFilter` directly via symmetric
  `CanAcceptDynamicFilterProbe(memo, probe)` (accepting scans, inner /
  semi joins including left-built `kSemi` via `PreferBuildLeft()`, and
  grouped/union-all probes; rejecting `sample_barrier` and shared CTEs). The
  former `dynamic_filter_pushdown_join`
  logical rule and write-only `Group::dynamic_filter_keys` field have been
  removed. Hash semi reduction is decided directly by the
  hash-join implementation rule via `SemiReductionProfitable` (calling
  `ProductPlan::PreferSemiReduction`, after checking
  `CanBuildLeftForExistence()` so `RightSemi`/`RightAnti` remain eligible); the
  write-only `Group::semi_reduction_probe_keys` annotation and its two
  `semi_reduction_pushdown_{semi,anti}_join` rules have been removed. Neither
  layer names a filter or reduction shape — that is an executor decision.
- `optimizer.{hpp,cpp}` (`Optimizer/OptimizerOptions`) — entry point; reads
  `plan/query_data.{hpp,cpp}` (moved from `query/` in Wave 10) and
  `expression/statement.hpp` for decorrelation analysis;
  `trust_not_null` enables `NOT NULL`-based simplifications only after
  outer-join null-supplying sides have `NOT NULL`/`PRIMARY KEY` cleared.
  Execution stays in `subquery_runtime`.
- `matview_match.{hpp,cpp}` — Goldstein–Larson materialized-view matching
  over the imported memo (`InjectMatViewAlternatives`): a fresh MV
  (`plan_ir::MatViewCandidate`, built by `SqlEngine::PopulateMatViewCandidates`)
  becomes a costed `kDerivedPlan` alternative, never a forced rewrite.
  Grouped views are injected into `kAggregation` groups (compensating filter
  plus rollup); SPJ views (no GROUP BY / aggregate; their plain column outputs
  are listed in `group_by_cols`) into `kProjection` groups over a pure SPJ
  subtree, recomputing the target list over the view's columns, and into
  untagged multi-relation inner-join groups covering exactly the view's
  tables, exposing every column those scans would emit
  (`RuleContext::scan_projections`) as `alias.column`, so a query's extra
  tables join above the view (back-join compensation; a view missing a needed
  join key or column is not used). Single-relation groups are never replaced
  (their scan filter can still grow, and a derived plan ignores group
  filters). Every
  query column must resolve to a view column of the identical type,
  signedness, collation and NUMERIC parameters. MV residual containment is exact-expression match or `SargSet` containment
  (query search arguments on the MV column's equi-join class ⊆ the MV range;
  `=`/`<>`/`<`/`<=`/`>`/`>=`/`IN` over INT64/DATE/TIME/TIMESTAMP/DATETIME/
  NUMERIC/BYTES/default-collation STRING). DOUBLE (NaN/-0.0), any explicit
  collation, BOOL, JSON/VECTOR and coerced literals fail closed. `AVG(x)`
  derives as `SUM(x) / CAST(NULLIF(COUNT(x), 0) AS <SUM type>)` (COUNT(*)
  stands in for a NOT NULL `x`; a rollup re-aggregates SUM and COUNT first)
  for NUMERIC and, without rollup, DOUBLE; AVG(INT64) never derives because
  native AVG rounds the int128 total once. Test:
  `./build/matview_test`.

## Normative doc

`docs/cascades_optimizer.md` (+ `docs/optimizer_improvements.md`,
`docs/optimizer_rule_audit.md`; open items tracked in `TODO.md` and `ooca-v2.md`).

Execution note: `SqlEngine` lowers non-grouped physical `Plan`s via
`executor/pipeline_lowering.hpp` (and uses
`query/grouped_pipeline_lowering.hpp` or the relational path for grouped
routes); retired physical `Plan` nodes calling `PlanBase::EmitExecutor` in
`executor/relational_factory.cpp` likewise delegate through `EmitViaPipeline`.

Layering status (Wave 10): **zero** allowlisted upward edges remain from
`plan/`. `plan/query_data.hpp` (same layer), `executor/detail/hash_join_mode.hpp`
(`HashJoinMode` enum), `expression/statement.hpp`, and
`executor/detail/scan_filter.hpp` are all intra-layer or downward dependencies.
`JoinKind` lives in `common/join_kind.hpp`.

Test: `./build/plan_test`, `optimizer_test` (`optimizer_test_part*.cpp`),
`cascades_test` (`cascades_test_part*.cpp`),
`late_materialization_join_plan_test`, `plan_extra_test`,
`full_scan_plan_test`, `collation_property_test`, `sort_shape_test`,
`aggregate_shape_test`, `window_shape_test`.

Calc policy: there is deliberately no `kCalc`/`CalcPlan`.  Filters merge
scan-ward (`push_selection_into_scan` leaves a `SelectionPlan` directly above
the scan, where the zone-map/SIMD/JIT batch filter lives) and projections merge
with each other (`merge_projections`), while identity projections disappear in
the scan's `fallback_select`.  Splitting is the transpose
`push_selection_through_projection`.  The "selection" implementation rule also
collapses a selection whose child plan (through `RelationRenamePlan`) already
applies the same predicate, comparing with `CanonicalizeFilterColumns` /
`QualifyDown` because the pushed group filter speaks physical table names and the logical node speaks the query
alias; without that merge the filter runs twice per row.  Revisit (a fused
`CalcPlan`) only if profiling shows the Selection→Projection batch copy
dominating.

Rule reachability audit: `docs/optimizer_rule_audit.md`. There are 27 physical
registrations. Exploration retries dependent parents after a child changes.
`OptimizeGrouping` lowers the supported single-table grouped SQL slice into the
same scan/aggregate memo; `QueryData::grouping_keys_` carries resolved keys.
Do not treat a rule tested only with an invented payload as SQL integration.

`IndexScanPlan::LimitHint()` carries downstream prefix demand as scheduling
metadata. It never limits visited rows (residuals may reject them). The factory
keeps such scans serial and omits the synchronous look-ahead cursor; the
`LimitExecutor` passes a bounded NextBatch request through projections/filters.
