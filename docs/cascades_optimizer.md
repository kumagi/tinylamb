# Cascades optimizer

tinylamb's optimizer is split into three independent rule layers:

1. `ExpressionRuleSet` normalizes and folds scalar expression trees.
2. `cascades::RuleSet` inserts equivalent logical expressions and scan-filter
   annotations into a memo.
3. `cascades::ImplementationRuleSet` turns logical expressions into physical
   plans, which are costed and cached by required physical properties.

The layers are separate rule sets, but the implementation layer has explicit
dependencies on executor and index APIs for some physical alternatives. Adding
or removing a scalar rule does not require editing memo exploration, and
adding a logical equivalence does not usually require changing physical
implementations; changes to physical operators may touch both.


The current audit and complete registry are in [optimizer_rule_audit.md](optimizer_rule_audit.md).
There are 21 logical CBO rules (`RuleSet::Default()`, 3 pending Wave D single
Memo), 7 Stage 1a RBO passes (`plan/optimizer.cpp`), 16 Stage 1b RBO passes
(`plan/normalize/rbo_passes.cpp`), 44 physical registrations
(`DefaultImplementationRules()`), and 62 expression registrations
(`ExpressionRuleSet::Default()`). Normal single-table queries
use the same memo as joins; only exact MIN/MAX index endpoint retrieval retains
its specialized shortcut. For multi-table GROUP BY without WITH,
HAVING, QUALIFY, ORDER BY, LIMIT or DISTINCT, `SqlEngine` first tries
`Optimizer::OptimizeGrouping` so Cascades can optimize joins and aggregation
together. Other grouped statements use the grouped pipeline binder when
eligible, with `GroupByPlan` available for the general finish.

Exploration seeds reachable children before parents. A changed child group
requeues previously processed dependents from their first expression, while
budget and size caps bound the fixed point. Physical search detects cycles.
Ordering penalties select a preferred child but are not accumulated as if an
unbuilt sort had executed. EmptyPlan's child contributes schema, not execution
cost. Aggregation and sort also compare children requested in key order.

Join costing uses ColumnStats::EstimateJoinMatches (MCV frequencies, NULL mass,
NDV and disjoint histogram domains). Group/distinct estimates share
TableStatistics::EstimateDistinctRows; this is a monotone NDV backoff heuristic,
not measured multicolumn correlation. Large-join seeding uses filtered base rows.
Range-index I/O uses direction-independent `ClusteringStrength`; ascending
order certification still uses `Correlation` and its layout-generation gate.
The persisted statistics format is unchanged.

Filters move correlated columns. `TableStatistics::Filter` evaluates the
predicate on the row sample; an unconstrained INT64/DATE column whose
surviving sample rows sit in a window too narrow to be a random subset
(`k * w^(k-1) <= 1%` for `k >= 5` survivors in a window holding a share `w`
of the sample) is clipped to that window widened by one expected gap per side
(a `d_year` filter keeps one year of `d_date_sk` and drops a `d_week_seq` MCV
the year never takes). The PK-FK join rule then counts the FK rows inside the
PK side's surviving key range: its effective domain becomes
`D * frac_pk / frac_fk` (pre-filter PK share and FK share of that range, with a
half-row floor for disjoint ranges) instead of the whole PK domain `D`.

## TLCS statistics publication

Compaction stages inline statistics in the caller's writable transaction.
Only commit marks them fresh. Abort preserves pending Auto-ANALYZE work.
A read-only caller cannot publish catalog changes. Explicit `ANALYZE` and
`CompactAllTablesToTlcs` perform their own refresh after compaction.
When a checkpoint starts with active transactions, auto-compaction leaves
statistics publication pending, even if no DML has been recorded. This
avoids advancing the catalog past an existing session's snapshot. A later
idle checkpoint drains a bounded batch via Auto-ANALYZE. Idle checkpoints
use a fresh write context per table so an earlier table's catalog writes
do not prevent subsequent compactions.

## Search flow

`Optimizer::Optimize` rewrites expressions, decomposes conjuncts while building
the memo, builds one memo group for every equivalent relation set, explores
logical rules with a child-first, dependency-aware worklist, and performs a top-down cost search
from the root group. A memo group can contain multiple join trees. The best
physical plan is cached with a `(group, PhysicalProperties)` key.

Every predicate conjunct is attached to the deepest covering join or to a
single-relation scan filter. A residual `Selection` remains where the chosen
physical access path cannot prove it consumed a conjunct. For MULTI-relation
groups the residual re-evaluates every conjunct, so scan-filter bounds are a
pure optimization there. Single-table predicates are also exposed as Selection expressions for logical
rewrites. A pushed scan is added to the Selection result group; it must not
mutate the shared input group. Scan bounds must remain semantically exact.

The built-in logical CBO rules (`RuleSet::Default()`, 21 total; see
`plan/cascades.cpp`, `plan/cascades_predicate_rules.cpp`, and
`plan/cascades_aggregate_rules.cpp` for the authoritative list) cover join
reordering, projection/aggregate pushdown, semi/anti/outer rewrites, and
disjunction/IN transformations (62 former logical RBO rules moved into the
16 deterministic Stage 1b `LogicalTree` passes in
`plan/normalize/rbo_passes.cpp`, and 7 Stage 1a `PassManager` passes live in
`plan/optimizer.cpp`):

- `join_enumeration`, `join_commutativity`, `join_associativity_left`,
  `join_associativity_right`, `push_projection_through_join`
- `union_to_union_all_plus_distinct`, `setop_to_existence_join`,
  `self_join_agg_to_window` (3 pending Wave D single Memo)
- `distinct_and_group_by_interchange`, `unique_semi_to_inner`,
  `right_to_left_outer_join`, `full_outer_join_decomposition`,
  `outer_join_associativity`, `semi_join_inner_join_reorder`,
  `semi_join_commutativity`
- `in_list_to_semi_join`, `or_to_union`, `join_disjunction_to_union_all`
- `inner_join_to_semijoin_idempotent_aggs`, `eager_aggregation_over_join`,
  `aggregate_union_transpose`, `eager_distinct_below_join`,
  `eager_distinct_agg_below_join`, `split_multi_distinct_aggregate`,
  `lazy_aggregation_over_unique_join`

The built-in physical rules include (see `plan/implementation_rules.cpp`):

- `full_scan`
- `index_scan` (forward and reverse twins for ORDER BY DESC)
- `selection`
- `projection`
- `aggregation`
- `limit`
- `hash_join` (inner; emits a single `HashJoinMode` candidate),
  `outer_hash_join`, `outer_merge_join`, `semi_hash_join`, `anti_hash_join`
  (separate registrations)
- bitmap scans are alternatives emitted by `index_scan`; `topn`, `sort`,
  `sort_incremental`,
  `distinct`, `sort_distinct`, `skip_scan_distinct`, `window`, and the
  `union` / `union_all` / `intersect` / `intersect_all` / `except` /
  `except_all` set-operation rules
- `band_join` (inner; one signed INT64/DATE ordered comparison, with child SortPlans)
- `outer_nested_loop` (LEFT/RIGHT/FULL non-equi, plus equi+subquery predicates;
  absorbs former `batch_nested_loop_outer`)
- `semi_nested_loop`, `anti_nested_loop` (renamed from
  `batch_nested_loop_{semi,anti}`; `kNullAwareAnti` stays excluded)
- `index_join`
- `late_materialization_join` (inner equi; right index key prefix supplies
  row identities, then the payload is read above the identity join)
- `nested_loop_join` (absorbs former `batch_nested_loop`: blocked nested loop
  for non-trivial predicates, plain cross for none/`TRUE`)
- `aggregation` (`HashAggregatePlan`, plus `StreamAggregatePlan` when keyless
  or when the child already delivers group-key order; ordered consumers over
  unordered input use the `Sort` enforcer)
- `sort` (single rule choosing between the two memory shapes of one ORDER BY: an
  in-memory `BufferedSortPlan` at or below the policy's row capacity, or an
  `ExternalMergeSortPlan` above it, absorbing former `sort_external_merge`; the
  choice is a deterministic function of the estimate via `PrepareSortShape` /
  `MakeSortPlan` — see `plan/sort_plan.hpp`)
- `sort_incremental` reuses an ordered prefix and costs only the suffix runs.

`index_scan` may produce an `IndexOnlyScanPlan` when the chosen index covers
the requested columns. Covering candidates are priced as matched rows times
`kCoveringIndexCostFactor` (0.5) and skip the range clustering penalty (their
I/O is index-only and key-ordered), so a covering index wins over a
non-covering index of the same range and stays competitive with the
sequential full scan on an unclustered column. Multi-range shapes (constant
IN-list point unions and OR-of-prefix disjunctions) build sorted, disjoint
ranges and advertise the full key order, so an ORDER BY on the key needs no
Sort. A large ascending single-range
`IndexScanPlan` emits `ParallelIndexScan` (leaf-aligned key morsels,
`kParallelIndexScanMinRows`) with the residual predicate on a Selection above
it; the morsel-ordered handoff keeps the key order. `hash_join` offers both
in-memory and hybrid variants;
`nested_loop_join` is a cross product followed by evaluation of the complete
join predicate. `late_materialization_join` is limited to inner signed
INT64/DATE equijoins whose right child is a filter-free table scan with a
payload column beyond the index key prefix; its alternative declines
row-position-required shapes, so the existing DML property boundary is
unchanged.

Scalar defaults include constant folding for binary, unary, and `IN`
expressions, comparison canonicalization, boolean identities, singleton `IN`
lowering, double-negation, De Morgan, and constant `CASE` pruning. Further
normalizations cover `NOT` push-down over comparisons, `LIKE`, and null
checks; XOR boolean identities; idempotence (`x AND x`) and absorption
(`x AND (x OR y)`); arithmetic identities (`x + 0`, `x * 1`, `-(-x)`);
constant reassociation (`(x + 1) + 2` to `x + 3`); duplicate elimination in
`IN` lists; and uniform-result `CASE` flattening. Wildcard-free `LIKE`
constants become equality comparisons, stacked null checks collapse to
constants, `(x - c1) + c2` style mixed reassociation merges the constants.
Nested identical `CAST`s
collapse, and a common conjunct factored from both sides of `OR` becomes
`x AND (y OR z)`. Rewriting is bottom-up and continues to a fixed point.

## Selecting rules per optimization

Rules are values held by `OptimizerOptions`; no global registry is mutated.

```cpp
tinylamb::OptimizerOptions options = tinylamb::OptimizerOptions::Default();
options.relational_rules.Remove("join_commutativity");
options.expression_rules.Remove("de_morgan");
options.disabled_implementation_rules.insert("index_join");

auto plan_or = tinylamb::Optimizer::Optimize(query, context, options);
if (!plan_or) {
  return plan_or.GetStatus();
}
auto plan = plan_or.Value();
```

`Add` replaces a rule with the same name, which makes a local override
explicit and avoids ordering two implementations with the same identity.

A `Rule` may declare one target operator, a set of them, or none. The target
set is an applicability prefilter for the dependency-aware worklist: a rule whose
body gates on several root operators (INTERSECT/EXCEPT shapes, the
window/projection pair of `no_op_window_elimination`, …) must declare all of
them, so scan/join expressions skip the rule without running its pattern.
Setting `TINYLAMB_RULE_STATS` (any present value) logs per-rule attempt counts during `Explore`
(planning-cost attribution; zero cost when unset).

**Execution lowering note:** `SqlEngine` always lowers non-grouped physical `Plan`s
through `PipelineLowering` (`executor/pipeline_lowering.hpp`) onto OOC
spillable pipelines (the historical `TINYLAMB_EXEC_ENGINE=legacy`,
`TryCreateDirectColumnarScanOrTopNExecutor`, and `WITH TIES` bypasses have been
retired, and `PlanBase::EmitExecutor` on retired physical `Plan` nodes in
`executor/relational_factory.cpp` likewise routes through `EmitViaPipeline`).
Both memo aggregation and `TryLowerGroupedStatementToPipeline` feed the same
compiled grouped SELECT cache. Only a retainable `HighQuery` may be replayed.
Replay checks literal values and rebuilds execution state for the current
transaction. Plans with incomplete search, parameter slots, measured order or
snapshot-dependent proofs are ineligible. Projection wrappers propagate
search and snapshot flags from the selected plan.

Flat and grouped SELECT share one exception for incomplete search. If rule exploration
exhausts its step budget (`step_budget_exhausted`) and yields a costed plan,
the session may reuse it in its existing LRU for identical SQL text only.
Other search cutoffs remain ineligible.

Notice also that planner shape policies
(`kSortDefaultMemoryBudgetBytes`, `kWindowDefaultMemoryBudgetBytes`,
`kAggregateDefaultMemoryBudgetBytes` = 64 MiB) still use static defaults for cost
modeling independently of dynamic runtime `QueryMemoryGrant` admission.

## Phase 0 regression contracts

`plan/phase0_contract_test.cpp` is the executable contract for the optimizer
boundary. It compares the SQL facade, a plan emitted by `Optimizer::Optimize`,
and a directly emitted physical executor on the same ordered row multiset. Its
manifest repeats the success, NULL, empty-input, duplicate, boundary, and
error cases for Phase 0 items 55–59. The rule-contract case snapshots the
output schema, child ordering properties, evaluated row multiset (including
duplicates), and `TableStatistics::Filter` estimate before and after
`push_selection_into_scan`.

Every implementation alternative considered by `SearchEngine` carries its
implementation rule name, physical-operator name, required properties, and
provided properties.
SQL `EXPLAIN` renders these as `Rule:`, `Physical operator:`,
`Required properties:`, and `Provided properties:` lines, followed by the
sorted logical `Applied rules:` trace when exploration fired any rule. Ordinary single-table statements report their selected implementation rule; a missing or degraded
route remains visible through the best plan found so far.

Memo expression fingerprints are checked before insertion, and duplicate
rewrites do not count as rule applications or memo growth. `SetStepBudget`
terminates the dependency-aware worklist at the requested rule-application bound;
the built-in worklist and rule-application ceilings remain the final safety
nets. `plan/phase0_contract_test.cpp` exercises both the fingerprint-idempotent
and unique-growth budget paths.

## Adding a scalar rule with the C++ DSL

```cpp
using namespace tinylamb;
using namespace tinylamb::expression_dsl;

options.expression_rules.Add(ExpressionRule(
    "my_double_not",
    Unary(UnaryOperation::kNot,
          Unary(UnaryOperation::kNot, Any("input"))),
    [](const Expression&, const ExpressionBindings& bindings) {
      return bindings.at("input");
    }));
```

Patterns may capture any expression or constrain its `TypeTag`, binary
operation, unary operation, and children. `ExpressionChildren` and
`WithExpressionChildren` provide generic traversal/reconstruction for binary,
unary, aggregate, `CASE`, `IN`, function-call, `CAST`, array, and subquery
expressions.

## Adding a logical transformation

```cpp
using namespace tinylamb::cascades;
using namespace tinylamb::cascades::dsl;

options.relational_rules.Add(Rule(
    "my_join_swap", Join(Any("left"), Any("right")),
    [](const Bindings&, Memo& memo, GroupId group,
       const LogicalExpression& expression) {
      memo.AddExpression(group, memo.NewJoin(expression.children[1],
                                             expression.children[0]));
    }));
```

Logical patterns know only memo groups and logical operators. They do not
include catalog, executor, plan-cost, or storage types.

## Adding a physical implementation

Construct a `cascades::ImplementationRule` and append it to
`OptimizerOptions::extra_implementation_rules`. The callback receives captured
groups, the matched logical expression, already optimized child plans, and the
required `PhysicalProperties`; it returns zero or more `PlanAlternative`
values. The rule can later be replaced by adding another rule with the same
name, or disabled by placing its name in
`disabled_implementation_rules` when it is a built-in rule.

Tests for rule isolation and memo enumeration are in
`expression/rewrite_test.cpp`, `plan/cascades_test_part*.cpp` (`cascades_test`),
and `plan/optimizer_test_part*.cpp` (`optimizer_test`).

## Implementation notes (reviewed 2026-08-24)

- `Optimizer::Optimize` returns `StatusOr<Plan>` and uses
  `Status::kNotImplemented` when no enabled implementation-rule combination
  can produce the root.
- Total cost is child cost plus each rule's `local_cost`. Scan rules use
  statistics/selectivity and Top-K hints; joins use cardinality estimates and
  spill penalties. Range index scans multiply matched rows by the column
  clustering penalty; covering (index-only) scans apply the covering factor
  instead and carry no clustering penalty. A single equijoin key still
  estimates `|L|*|R|/max(NDV)`.
  Additional keys combine those per-key selectivities with exponential
  backoff (`EstimateEquijoinSelectivity`): the catalog has no cross-column
  NDV, so the estimate sits between max-NDV and full independence. A plan
  that misses required ordering also pays an estimated `N log N` engine-side
  sort cost.
- `PhysicalProperties` (`plan/cascades.hpp`) carries `require_row_position`,
  `wait_for_write_intent`, `ordering`, `sort_ascending`, `sort_nulls_first`,
  `collation`, `limit_hint`, `access_method`, `distribution`, and `distinct`. Selection, projection, and limit forward ordering/position
  requirements as applicable; joins and aggregation drop them.
- Logical exploration drives a dependency-aware worklist, bounded by
  `kMaxExploreSteps` (20000 worklist pops/group visits) and
  `kMaxExploreRuleSteps` (50000 rule applications). The rule-application cap
  and worklist-pop caps set `SearchEngine::ExploreLimitReached` when work
  remains. `OptimizerOptions::search_step_budget` can impose a smaller
  rule-application budget; that separate limit sets `BudgetExhausted`, which
  the optimizer reports in `dump_memo`. The optimizer keeps the best available plan when exploration
  stops. Costing prunes
  branch-and-bound style: expressions whose children alone reach the incumbent
  are skipped. Groups have an expression cap and set
  `Memo::Degraded()` when alternatives are dropped. Join enumeration partitions
  each group once. A connected group emits only csg-cmp pairs (both sides
  induced-connected and the cut crossed by a conjunct); a disconnected group
  keeps exhaustive bipartitions. Enumeration stops above 16 relations and keeps
  the initial order. Left-deep LEFT chains, including an inner prefix, lower
  to nested `kOuterJoin` nodes so the outer hash and nested-loop executors
  run; WHERE is rechecked above the chain, and only preserved-prefix conjuncts
  become scan filters. GROUPING SETS / ROLLUP / CUBE branches are UNION ALL
  of one FROM+WHERE core; `SqlEngine` keeps that Cascades plan for the
  statement and reuses it for a later branch whose required columns are
  already in the plan schema. Scalar rewriting treats the pass cap as a safety net:
  when a rule set oscillates it returns the last stable (still
  semantics-preserving) form instead of rejecting the query (D6).
- Logical and implementation rules all get a chance to apply in registration
  order. `Add` replaces an existing rule of the same name. Scalar rewriting is
  first-success per node and also supports literal function-call folding.


## Cartesian pair cost with missing statistics

A zero row estimate can denote missing statistics. For the pair term in
the cost of a Cartesian product, charge at least one row for a zero
estimate unless the input is an explicit empty plan. This prevents a
free Cartesian product from winning a tie with a keyed join. The rule
leaves estimated output cardinality unchanged.

## Correlated existence predicates

For a conjunctive `NOT EXISTS` with an equality correlation key,
`TryDecorrelate` can attach a mixed inner/outer predicate to an anti hash
join. The extra columns stay live until the join. Only a candidate with a
TRUE residual excludes the probe row. FALSE and UNKNOWN leave the search
open for another candidate. A NULL equality key has no match. This rule
does not apply to `NOT IN`, whose NULL semantics differ.

The residual anti join requires an ungrouped inner query without QUALIFY
or set operations. Both the inner filters and the residuals must be
immutable and provably safe to evaluate with the combined schema. Otherwise
the correlated expression stays in the filter.

When a derived probe has a zero output estimate but still accesses input
rows, the semi-reduction cost test uses a one-row floor. This leaves the
plan cardinality unchanged. The executor collects actual probe keys before
filtering the build, even when the estimate rounded down to zero.

For either semi or anti joins with a residual, the probe key domain can
still discard unrelated build keys. All candidate rows for a retained key
must survive, including when the domain exceeds its cap. Key-only
deduplication could discard the only witness. See
`HashSemiReductionSqlTest.ResidualNeedsLaterRowsWithTheSameKey`.

A left build for SEMI or ANTI preserves each left row until all probes
finish. Cascades only offers it for equijoins without residuals or
semi-reduction. A residual could raise an error after the first match,
and reducing the output side could discard duplicates or unmatched rows.
`ProductPlan::BuildLeft` checks the same conditions for explicit preferences.

## Rule precondition gates and D5 audit (docs/design.md D5)

Every logical equivalence rule must carry a precondition gate that proves the
rewrite preserves the result multiset. A rule whose precondition cannot be
proved does not fire; a rule found to violate the semantics is removed or
disabled and its basis recorded here. Counterexample tests live in
`plan/cascades_test_part*.cpp` (`cascades_test`); the dual-path row-set audit
lives in `executor/executor_test_part*.cpp` (`executor_test`: `OptimizerAndRelationalPathsAgree`).

| Rule | Required precondition | State | Counterexample test |
|------|---------------------|-------|---------------------|
| `push_down_limit_through_join` | every left row matches a right row (referential integrity) — right-key uniqueness only bounds matches at ≤1 | **Disabled**: uniqueness alone let LIMIT truncate the join output whenever an unmatched left row sat inside the limit prefix | `PushDownLimitThroughJoinOnUniqueKey`, `PushDownLimitThroughJoinSkipsNonUniqueJoin` |
| `topn_push_through_inner_join` | every left row matches exactly one right row; right uniqueness + left NOT NULL proves only ≤1 | **Disabled**: an unmatched left row inside the top-(limit+offset) prefix dropped rows the original plan keeps | `TopNPushThroughInnerJoinOnForeignKey` |
| `topn_push_through_proven_one_to_one_join` | inner join, single col=col edge, TopN keys local to the pushed side, other-side keys unique + NOT NULL, **and** ≥1-match proof via declared FOREIGN KEY (only with a pushed-side NOT NULL proof: a NULL key matches nothing, so the FK certificate alone bounds matches at ≤1) or optimizer snapshot containment (`Memo::IsProvenOneToOne`); no WITH TIES | Gated: the ≥1-match half re-enables the TopN push family only under 1:1 proof | `TopNPushThroughProvenOneToOneJoin{WithForeignKey,WithSnapshotProof,SkipsWithoutProof,SkipsNonLocalKeys}`, `TopNPush{ThroughSnapshotProvenOneToOneJoin,SkippedWhenReferentialIntegrityFails}` |
| `or_to_union` | Selection over any relation set; 2–8 stable disjuncts (no subquery/agg/window/volatile function), skipped only when every branch is a same-column `col = const` equality (or_to_in territory) | Gated: UNION DISTINCT keeps the OR multiset under overlap and three-valued logic; branch tags content-addressed | `OrToUnion{SplitsTwoBranchDisjunction,SkipsSameColumnEqualities,SplitsThreeBranchDisjunction,SplitsMultiRelationDisjunction}` |
| `join_disjunction_to_union_all` | inner join whose ON clause has a 2–8 way disjunction where every disjunct carries a cross-side `col = col`; every conjunct pure and non-throwing (`SafePlannerExpression`; a branch evaluates disjuncts the OR could short-circuit); both inputs free of volatile calls / samples (read once per branch); both sides resolve to base-table columns (`ResolvePinnedOutputColumns`, honouring scan projections) that stay lossless through `SetOperationPlan` (`UnionLosslessColumn`) | Gated alternative: branch `i` = `d_i AND rest AND d_1..d_{i-1} IS NOT TRUE`, so a pair is emitted by exactly the branch of its first TRUE disjunct (3VL NULL / FALSE disjuncts pass the guard), keeping bag semantics; each branch is pinned to a fixed `l`-then-`r` column order because branch joins commute and UNION ALL is positional | `JoinDisjunctionToUnionAll{BranchesOnFirstTrueDisjunct,SkipsThrowingOrNonEquiDisjunct}`, `CascadesRuleParityTest.JoinDisjunctionToUnionAllKeepsBagSemantics` |
| `eager_distinct_agg_below_join` | every aggregate multiplicity-insensitive (`IsMultiplicityInsensitiveAggregate`: `COUNT`/`SUM`/`AVG(DISTINCT)`, `MIN`, `MAX`, ...) over an inner-join tree with pure join predicates; every referenced column qualified; the DISTINCT columns (the leaf's join-path columns plus the columns the aggregation reads from it) neither DOUBLE (-0.0 / 0.0 and NaN fold into one representative that `1/x` can tell apart) nor case-insensitive; leaf not already unique on them | Gated alternative (Yan–Larson eager distinct): the aggregation only observes the set of joined value combinations, which DISTINCT on a leaf preserves, so values, NULL groups and raised errors are unchanged | `CascadesRuleParityTest.EagerDistinctAggBelowJoinKeepsResults` |
| `split_multi_distinct_aggregate` | `>= 2` different `COUNT`/`SUM`/`AVG(DISTINCT x)` arguments; plain-column grouping keys that are neither DOUBLE nor case-insensitive; no HAVING / grouping-set context / FILTER; every aggregate result INT64 / DOUBLE (`COUNT`, or `SUM`/`AVG`/`MIN`/`MAX` over a plain INT64 / DOUBLE column) with a unique alias | Gated alternative: `Agg(keys; MAX(c))(UNION ALL_j Pad_j(Agg(keys; part_j)))` — every part groups the same input by the same keys (same groups, original NULL-equal grouping, no join re-match), padding NULLs make MAX return each part's own value, and a global aggregate keeps one row per part over empty input (`COUNT` = 0, `SUM` = NULL) | `CascadesRuleParityTest.SplitMultiDistinctAggregateKeepsResults` |
| `lazy_aggregation_over_unique_join` | inner join of `Agg(keys; aggs)(I)` (optionally behind a relation rename / projection) with D, predicate only `key = d_col` equalities, D unique on those columns, plain non-DOUBLE / non-case-insensitive keys, no HAVING / grouping-set context, I free of volatile calls / samples (a renamed I must be single-relation) | Gated alternative (Yan–Larson lazy aggregation): `Project(Agg(keys + D cols; aggs)(I JOIN D))`; every row of a group carries the key values, so the group joins the same ≤1 D row before and after the pull-up and keeps its row multiset; D's columns are constant inside a group | `CascadesRuleParityTest.LazyAggregationOverUniqueJoinKeepsResults` |
| `distinct_eager_over_join` | full-row DISTINCT directly over inner join (either side) or LEFT join (preserved side only), other-side equi keys unique | Gated: ≤1 match per row makes pre-join dedup multiplicity-preserving; no containment needed; pushed-join tags carry the predicate | `DistinctEagerOverJoin{PushesDistinctBelowJoin,SkipsNonUniqueSide}` |
| `topn_push_through_union_all` | TopN (no WITH TIES, finite) over UnionAll; per-branch same-keys TopN cap not already present | Gated: branch top-(limit+offset) provably contains global candidates; parent TopN re-establishes output; branch keys reference projected output slots by ordinal, including renamed and computed columns. Projection pushdown alone substitutes the underlying expressions. Branch tags carry the branch GroupId | `TopNPushThroughUnionAll{CapsBranches,SkipsWithTies}` |
| `hash_join` (`PreferDynamicFilter`) | `hash_join` checks probe eligibility directly via symmetric `CanAcceptDynamicFilterProbe(memo, probe)` (accepting scans, inner/`!BuildLeft()` semi joins, and grouped/union-all probes; rejecting `sample_barrier` and shared CTEs). The former `dynamic_filter_pushdown_join` logical rule and write-only `Group::dynamic_filter_keys` field have been removed in `C.0-plan-rbo` (`wave-c/c0-plan-stack` `81d3034b`) | Gated: `CanAcceptDynamicFilterProbe` mirrors `pipeline_lowering.cpp` scan-origin producers; `hash_join` sets `ProductPlan::PreferDynamicFilter(build_left)` when a non-hybrid, non-NULL-safe equi-join has a profitable build side, and the executor publishes a sound `RuntimeFilterGroup` (exact set / min-max / Bloom) to the probe scan | `OptimizerTest.DynamicFilterMarkerFollowsTheAnnotatedProfitableShape`, `OptimizerTest.DynamicFilterMarkerEngagesOnAProbeHeavyShape`, `implementation_rules_test` |
| `semi_hash_join` / `anti_hash_join` (`PreferSemiReduction`) | semi/anti equi-join with non-NULL-safe key whose build side `SemiReductionIsProfitable` says probe-domain reduction would shrink (the former write-only `Group::semi_reduction_probe_keys` annotation and `semi_reduction_pushdown_{semi,anti}_join` logical rules have been removed) | Gated directly in `plan/implementation_rules.cpp`: sets `ProductPlan::PreferSemiReduction()`; the OOC hash join filters the build by the probe key domain (deduplicating by key only when there is no residual), falling back to unrestricted intake when the domain outgrows its cap | `HashSemiReductionSqlTest.*`, `HashSemiReductionExecutorTest.*`, `SemiReductionGateTest.*` |
| `late_materialization_join` | inner `kJoin` only; no row-position requirement; right child is a filter-free base scan; at least one same-typed equi column on a signed INT64/DATE index prefix; payload columns survive the right projection; no NULL-safe key, ARRAY, retained-versioned index, subquery, or volatile expression | Gated (2026-09): unsupported shapes return no alternative and the existing hash/index/outer implementations keep ownership; a stale index read set falls back in the relational factory to a predicate join | `LateMaterializationPlanTest.RulePublishesLogicalPlanForWideSmallBuild`, `LateMaterializationPlanTest.RuleRejectsRowPositionOuterAndArrayShapes`, `LateMaterializationQueryTest.OuterJoinFallsBackAndNullKeysNeverMatch`, `LateMaterializationJoinTest.StaleIndexFallsBackToPredicateJoin` |
| `outer_hash_join` / `outer_merge_join` | LEFT/RIGHT/FULL with an equality key (`outer_merge_join` is registered separately from `outer_hash_join`); a non-equality ON residual is evaluated per candidate before match marking and NULL padding; a residual is never placed in a post-join Selection for an outer kind | Gated: residual-aware hash/merge execution; NULL/UNKNOWN failures remain unmatched and preserve the outer side | `OptimizerTest.OuterHashResidualPadsWhenAllKeyMatchesFail`, `HashJoinOuterTest.NonRejectingResidualPadsEveryOuterKind` |
| `outer_to_anti_join` | LEFT outer join, at least one IS-NULL on a right column that is declared NOT NULL/PK **or** null-rejected by the ON predicate; any other conjuncts must be pure left-only residuals (wrapped in `Selection` above `AntiJoin`); right-column references in an outer `Projection`/`Aggregation` fold to typed `NULL` constants | Gated (Lean-verified: `lean/TinylambOpt/OuterJoinToAntiJoin.lean`) | `OuterToAntiJoinFiresOnNullableJoinKeyRejectedByOn`, `OuterToAntiJoinRefusesNullableNonJoinColumn`, `OuterToAntiJoinRefusesNullSafeOnForNullableColumn`, `OuterToAntiJoinPreservesLeftResidualConjunct` |
| `distinct_idempotent_aggregate_elimination` | `kAggregation` (and SQL `StripIdempotentDistinctAggregates` + `AggregateAccumulator::AnalyzeShape`): strips `DISTINCT` on `MIN`/`MAX`/`LOGICAL_AND`/`LOGICAL_OR`/`BIT_AND`/`BIT_OR` when `!NeedsGroupContext()` | Gated (Lean-verified: `lean/TinylambOpt/AvgMinMaxHavingDistinct.lean` §3-1) | `DistinctIdempotentAggregateEliminationStripsMinMaxDistinct`, `StripIdempotentDistinctEliminatesMinMaxOnly` |
| `inner_join_to_semijoin_idempotent_aggs` | `kAggregation` over `kJoin(L, R, p)`: all grouping keys and target expressions touch strictly one side (`L` or `R`) and every aggregate is multiplicity-insensitive (`MIN`/`MAX`/`LOGICAL_*`/`BIT_AND`/`BIT_OR`, or `COUNT`/`SUM`/`AVG(DISTINCT)` with non-null child and `!NeedsGroupContext()`) | Gated (Lean-verified: `lean/TinylambOpt/AvgMinMaxHavingDistinct.lean` §3-3) | `InnerJoinToSemiJoinForIdempotentAggsAndRefusesSum` |
| `having_extremum_bound_pushdown` | `kSelection` (`HAVING`) over `kAggregation` (and SQL `PushHavingExtremumBounds`): every aggregate in the query is a single `MAX(col)` (resp. `MIN(col)`) without `NeedsGroupContext()`/`WhereFilter()`, no ungrouped representative-row columns, `col` resolves to a binary-collated **non-`DOUBLE`** reflexive domain (`INT64`/`DATE`/`VARCHAR` with binary collation — `DOUBLE` is excluded due to GoogleSQL `NaN` poisoning, and non-binary collations differ from raw index/storage ordering), and `HAVING` has `MAX(col) > c` / `>= c` (resp. `MIN(col) < c` / `<= c`); keeps `HAVING` intact above `Aggregation` | Gated (Lean-verified: `lean/TinylambOpt/AvgMinMaxHavingDistinct.lean` §4-2) | `HavingExtremumBoundPushdownFiresForIntAndRefusesDoubleNaN`, `PushHavingExtremumBoundsPushesIntAndPreservesDoubleNaN` |
| `aggregate_filter_disjunction_pushdown` (Stage 1b `simplify_aggregates`) | `kAggregation` whose every aggregate has a row condition (`FILTER (WHERE p)`, or a NULL-ignoring (optionally `DISTINCT`) `COUNT(expr)`/`SUM`/`AVG`/`MIN`/`MAX` over `CASE WHEN p1 THEN x1 [...] [ELSE NULL] END` — `query/logical_plan_builder.cpp` normalizes basic `AGG(x) FILTER (WHERE p)` to that CASE form), every condition pure and non-throwing (`SafePlannerExpression`), no `NeedsGroupContext`/inner `GROUP BY`/partial mode, no `COUNT(*)`; inserts `Selection(OR_i p_i)` below the aggregate. Global aggregate: always (one output row either way). Grouped: only directly under a `HAVING` selection that is FALSE (or, when non-throwing, FALSE/NULL) with every aggregate output replaced by its empty-group value (`COUNT` 0, `SUM`/`AVG`/`MIN`/`MAX` NULL), with non-throwing grouping keys — otherwise a group whose rows all fail must still be emitted (`COUNT` 0); skipped once the child already guarantees the disjunction | Gated: a row failing every `p_i` contributes to no aggregate, and the CASE arm / FILTER argument is evaluated only when its condition is TRUE | `AggregateFilterTest.*` (`query/aggregate_filter_test.cpp`) |
| `outer_to_inner_join_on_null_rejecting_having` | `kSelection` (`HAVING`) over `kAggregation` over `kOuterJoin` (and SQL `ReduceOuterJoins`): `GROUP BY` and bare columns do not touch the padded side, every aggregate is a non-`COUNT(*)` strict `SUM`/`AVG`/`MIN`/`MAX`/`COUNT(expr)` on the padded side (`ExpressionCannotThrowForPlanner`), and `HAVING` rejects unmatched-group identities (`NULL` / `0`) | Gated (Lean-verified: `lean/TinylambOpt/AvgMinMaxHavingDistinct.lean` §4-3) | `OuterToInnerOnHavingDemotesStrictAggAndRefusesCountStar`, `HavingDemotionRefusesWhenCountStarPresent` |
| `eager_aggregation_over_join` | `kAggregation` (non-empty `GROUP BY`) over inner equi-join `kJoin(L, R, equi_pred)`: all aggregates (`COUNT`/`MIN`/`MAX` only — `SUM` is unconditionally rejected because `INT64` overflow and `DOUBLE` IEEE-754 rounding depend on multiplicity/order; non-distinct, context/filter-free) depend on one side `S`; skips `S` when pre-agg keys already cover a candidate key of `S` | Gated (Lean-verified: `lean/TinylambOpt/JoinPreaggregation.lean`) | `EagerAggregationOverJoinPushesTwoStagePreAgg` |
| `in_list_to_semi_join` | every OR branch is a col=const equality on one column (no branch dropped); group tag fingerprints all constants | Gated | `InListToSemiJoinRejectsMixedColumnOr`, `InListToSemiJoinRejectsUncollectableBranch` |
| `sort_merge_of_compatible_orders` | one key list is a prefix of the other with matching expressions, directions and NULL placement | Gated | `SortMergePreservesStrongerInnerOrder`, `EliminateDoubleSortRequiresSameKeyExpressions`, `EliminateDoubleSortRequiresSameNullsFirst` |
| `no_op_window_elimination` bypasses | kWindow targets contain no window calls (branch 1); outer targets reference no `$win` outputs of the bypassed node and contain no raw calls (branch 2) | Gated: the comment promised "when outer expressions do not reference results" but the code never checked — bypassing a live `$win` silently dropped its computation (`compatible_windows_share_single_sort` regressed to `column $win0 not found` with ANALYZE) | `NoOpWindowElimination` (plain-target bypass preserved), `SqlEngineWindowRankingPlansThroughCascades` |
| opaque recursive-CTE leaf (`LiftRecursiveCtes`) | single top-level FROM site; body references no mapped CTE except itself (worktable); unique output names; single-use counting excludes the body's own self-references | Gated: multiple sites would re-run the fixpoint per site instead of sharing it; sibling-scoped references keep map-scoped execution; a renamed alias with surviving CTE-qualified refs would orphan them | `SqlEngineRecursiveCtePlansOuterThroughCascades`, `SqlEngineMultiUseAndRecursiveCteStayCorrect` |
| `unused_left_join_elimination` (statement-level, `TryEliminateUnusedOuterJoin` & `EliminateUnusedOuterJoinsForIdempotentResult`) | LEFT/RIGHT edge (FULL excluded) where nothing above the join names the dropped side, AND **either** a single col=col equi-ON whose null-supplying-side column is declared UNIQUE/PK **or** the consumer is multiplicity-insensitive (`SELECT DISTINCT` without aggregates/windows, or solely multiplicity-insensitive aggregates `MIN`/`MAX`/`LOGICAL_*`/`BIT_AND`/`BIT_OR` / `COUNT`/`SUM`/`AVG(DISTINCT)` with non-throwing ON; Lean Theorem 3-4) | Gated: without uniqueness or multiplicity-insensitivity duplicate matches would collapse (`OuterJoinSliceKeepsJoinWithoutUniquenessProof` pins 3 rows vs 2); an orphaned right reference has no sound placement so it blocks elimination | `OuterJoinSliceEliminatesUnusedUniqueRightSide`, `OuterJoinSliceEliminatesUnusedUniqueLeftSideForRight`, `OuterJoinSliceKeepsJoinWithoutUniquenessProof`, `EliminateUnusedOuterJoinDropsNonUniqueLeftJoinUnderMaxAndDistinct` |
| derived group creation | tag must fingerprint the expression *meaning*, never a bare count | `TargetListFingerprint` used by all projection/aggregate/values derived groups | `DerivedGroupFingerprintSeparatesDifferentInLists` |
| `setop_empty_simplification` | INTERSECT empties on ANY empty branch; EXCEPT only when its LEFT branch is empty (an earlier gate accepted any empty branch, collapsing non-empty `A EXCEPT empty-B` to `Empty`) | Gated (2026-09) | `CascadesTest.SetopEmptySimplification*` family |
| `filter_aggregate_pushdown` | scalar aggregation only (with GROUP BY, groups whose every row fails the predicate would survive as COUNT=0 phantoms); every target must be a top-level context-free `kAggregateExp` or constant (compound `SUM(x)+1` or bare columns would remain unfiltered); outer `HAVING` (`predicate`) is preserved; the predicate must be evaluation-count-safe (`SafeToReduceEvaluationCount`); a FILTER already present on an aggregate is conjoined, never overwritten | Gated (2026-09; Lean-audited 2026-11: `lean/TinylambOpt/NullRejectionAndGroupRewrites.lean`) | `FilterAggregatePushdown`, `FilterAggregatePushdownRefusedForGroupedAggregation`, `FilterAggregatePushdownRefusedForVolatilePredicate` |
| `push_selection_through_aggregation` | grouped aggregation only (`!grouping_sets.empty()`; scalar aggregation emits 1 row on empty input so pushing a filter turns 0 rows into 1); copies `grouping_sets`, `partition_by`, `predicate`, and `output_schema` onto the rewritten `kAggregation` | Gated (Lean-audited: `lean/TinylambOpt/NullRejectionAndGroupRewrites.lean`) | `PushSelectionThroughAggregationKeepsGroupingSetsAndSkipsScalar` |
| `distinct_over_group_by` / `distinct_and_group_by_interchange` | requires EVERY grouping key (including computed expressions like `t.b + 1`, never skipping non-`kColumnValue` keys) to survive in `target_list`; `distinct_and_group_by_interchange` additionally forbids `HAVING` (`predicate`) and requires every projected item to be a grouping key | Gated (Lean-audited: `lean/TinylambOpt/NullRejectionAndGroupRewrites.lean`) | `DistinctOverGroupByRefusesWhenComputedGroupingKeyDropped` |
| `aggregate_union_transpose` | plain-column `grouping_sets`, at least one top-level `SUM`/`COUNT`/`MIN`/`MAX` aggregate with unique non-empty alias and no `DISTINCT`/`FILTER`/`NeedsGroupContext()`, no compound aggregate targets (`SUM(x)+1`), and outer `HAVING` (`predicate`) kept strictly on the final re-aggregation (never on per-branch aggregates) | Gated (Lean-audited: `lean/TinylambOpt/NullRejectionAndGroupRewrites.lean`) | `AggregateUnionTransposeRefusesCompoundAggAndPreservesOuterHaving` |
| `DeriveLogicalProperties(kOuterJoin)` | propagates left candidate keys through `LEFT OUTER JOIN` only when unique right columns are equated to left-side columns or non-null constants (rejecting right self-equalities `R.pk = R.col`) | Gated (Lean-audited: `lean/TinylambOpt/NullRejectionAndGroupRewrites.lean`) | `OuterJoinRightSelfEqualityDoesNotCertifyLeftCandidateKey` |
| `eliminate_sort_under_unordered_consumer` | the lowered aggregation copies the full payload including `predicate` (`HAVING`) and recursively inspects nested subtrees of targets and `HAVING` so nested order-sensitive aggregates (`STRING_AGG`, `ARRAY_AGG`, `WITHIN GROUP`, `ANY_VALUE`, sketches) never lose their `Sort` | Gated (2026-09-16; Lean-audited 2026-11: `lean/TinylambOpt/SetJoinAndScalarRewrites.lean`) | `EliminateSortUnderAggregationKeepsGroupingSets`, `EliminateSortSkipsOrderSensitiveAggregate`, `EliminateSortUnderAggregationPreservesHavingAndRefusesNestedStringAgg` |
| `setop_to_existence_join` | `BuildEqualityOnAllColumns` requires non-`DOUBLE`/non-`ARRAY` domains (`SetOperationExecutor` equates `NaN == NaN` whereas `IS NOT DISTINCT FROM` delegates to `=` where `NaN = NaN` is `FALSE`) and plain `kColumnValue` branch projections (refusing computed branch expressions instead of falling back to `JoinConditionFor`) | Gated (Lean-audited: `lean/TinylambOpt/SetJoinAndScalarRewrites.lean`) | `IntersectToSemiJoinRewrite`, `ExceptToAntiJoinRewrite`, `IntersectAndExceptRefuseDoubleNaNAndComputedBranchAlias` |
| `redundant_join_predicate_elimination` | union-find tracks explicitly constrained columns so unconstrained self-equalities `x = x` (which reject `NULL` and `NaN`) are never dropped by union-find reflexivity | Gated (Lean-audited: `lean/TinylambOpt/SetJoinAndScalarRewrites.lean`) | `RedundantJoinPredicateEliminationKeepsUnconstrainedSelfEquality` |
| `in_list_to_semi_join` | every OR branch is a non-null same-typed `col = const` on one column with no `ParameterSlot`; derived `Values` group fingerprint type- and length-prefixes each constant (`['a;b','c']` vs `['a','b;c']`) | Gated (Lean-audited: `lean/TinylambOpt/SetJoinAndScalarRewrites.lean`, `WindowTopNDecorrelate.lean`) | `InListToSemiJoinRejectsMixedColumnOr`, `InListToSemiJoinSeparatesSemicolonConstantFingerprints` |
| `push_selection_through_window` / `split_window` / `no_op_window_elimination` | `push_selection_through_window` intersects `partition_by` across EVERY `WindowFunctionCallExpression` in `target_list`; `split_window` splits into maximal contiguous length-prefixed partition runs so output column positions never swap; `no_op_window_elimination` checks `*` and qualified output names | Gated (Lean-audited: `lean/TinylambOpt/WindowTopNDecorrelate.lean`) | `WindowRulesRespectMixedPartitionsContiguousOrderAndStars` |
| `push_projection_through_aggregation` | collects `needed_cols` across `grouping_sets`, `partition_by`, `target_list`, AND `predicate` (`HAVING`) so `HAVING`-only columns are never pruned below `kAggregation` | Gated (Lean-audited: `lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean`) | `PushProjectionThroughAggregationKeepsHavingColumns` |
| `unnest_filter_pushdown` | treats empty `unnest_alias` as default `"unnest"`, checks both column name and schema against `eff_alias`, and requires `ExpressionCannotThrowForPlanner` + `SafeToReduceEvaluationCount` so empty arrays never gain division-by-zero throws | Gated (Lean-audited: `lean/TinylambOpt/WindowTopNDecorrelate.lean`) | `UnnestFilterPushdownBlocksDefaultAliasAndThrowingPredicates` |
| `equivalence_class_propagate` / `tree_equivalence_propagate` (former `infer_join_predicates`) | restricts inequality pushdown to `{!=, <, <=, >, >=}` and refuses cross-type `=` edges (e.g. `INT64` vs `DOUBLE` non-transitivity around $2^{53}$) when catalog schemas are present | Gated (moved from `RuleSet::Default()` to Stage 1a/1b RBO in `C.0-plan-rbo`; Lean-audited: `lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean`) | `LateralSelectStarAndCrossTypeJoinPreserveExactSemantics` |
| `ParameterSlot` non-freezing (retired `dynamic_filter_pushdown_join` removed in `C.0-plan-rbo`) | `ExpressionIsAlwaysFalse`, `eliminate_{false,true}_selection`, `join_on_false_to_empty`, `constant_unnest_to_values`, `recursive_termination_predicate_pushdown`, `in_list_to_semi_join`, and `having_extremum_bound_pushdown` refuse `ContainsParameterSlot` | Gated (Lean-audited: `lean/TinylambOpt/WindowTopNDecorrelate.lean`) | `DynamicFilterAndParameterSlotsPreserveSemantics` |
| `push_limit_through_left_join` | LIMIT without ORDER BY (any subset of the join output is acceptable); re-introduces the limit-through-join family ONLY under unordered semantics — must not be enabled once a required ordering can attach to a kLimit expression | Gated (recorded 2026-09) | — |
| `Memo::AddExpression` | schema/arity/child-group/relation-set contract | Violations are `CHECK` aborts (fast-fail, no exceptions); rule bodies must probe with `Memo::ContainsRelation` / uniqueness checks instead of relying on throws. `ExploreGroup` skips a rule whose alternative is declined, and keeps a legacy `std::invalid_argument` containment for the remaining planning-path throws | memo contract tests in `plan/cascades_test_part1.cpp` / `_part2.cpp` / `_part3.cpp` |

Re-adding a disabled rule requires re-establishing its precondition gate and a
counterexample test; a rule may not be re-enabled just to recover an
optimization opportunity.

## Distributed exchange selection

[Flock](cloud/flock.md) binds an inner equijoin tree or final grouped
reduction. The [distribution rules](../plan/distribution.cpp) search the
whole join tree in one Cascades memo. Each equality adds a relation to the
logical tree. The physical rules accept connected splits with exactly one
crossing equality, including splits into two nontrivial subtrees. The usual
memo and search limits apply. Local searches keep their unconstrained
distribution and existing implementation registry.

`PhysicalProperties::Key` includes both the distribution requirement and
the equality class of the requested partition key. Thus a join on B.x
can reuse the partition of A.x after A.x = B.x, but a later join on B.y
requires an independent placement decision. The scan rule selects a verified
key layout when available. Grouped reduction compares single and hash input.

For each split the optimizer compares two single inputs on rank 0, two hash
inputs on the crossing key, and a partitioned input with a replicated input
in either orientation. Broadcast preserves the partition of its probe, so
the search also requests any partition that an ancestor could reuse. Each
child charges the movement its consumer needs, including redistribution of
intermediate results. The emitted postorder assigns that same cost to the
consuming exchange for reporting. Each exchange cost includes local join
work and both input motions. Summing these costs gives the tree estimate.

### Distribution of a query block with replicated inputs

For a verified full snapshot, the distributed implementation rule compares
execution on one rank with each legal choice of a partitioned outer input.
The other inputs and all nested scopes are evaluated over complete copies.
Each joined tuple therefore belongs to exactly one partition even for a
self-join. A correlated subquery sees all possible matches. This preserves
scalar cardinality checks and three-valued membership tests. The local
optimizer handles decorrelation inside the block.

The memo prices the selected input divided by fanout, repeated scans and
builds of the remaining relations, stream startup, transferred columns or
group states, and final merge work. Group counts use column NDV estimates
bounded by estimated input cardinality. The estimates affect cost only.
The binder supplies legal cuts and maps the winning owner by source ordinal
to the corresponding GoogleSQL table span. A missing state decomposition
can still allow projection before exchange and aggregation after exchange.

### Partial grouping inside a join tree

For an aggregate consumer of a distributed inner equijoin tree, Cascades
keys the memo by bag representation as well as layout and transfer policy.
A child can deliver ordinary tuples, group its output before the next
exchange, or carry counts produced by earlier groups. The two children make
independent choices at each connected split. This allows grouping a leaf,
either subtree of a bushy join, or an already grouped subtree again. A
consumer that observes individual rows never requests this rewrite.

The grouping key for a subset contains every column used by an equality
crossing its boundary and every aggregate argument that must retain its
value. A column consumed only by MIN or only by MAX can be replaced by that
state once no remaining join needs it. Conflicting uses keep the value.
Grouping appends a positive COUNT(*) factor and retains earlier factors as
keys. Because group members have identical future matches, a joined tuple
represents the product of its factors. No product or checked SUM is
evaluated on an intermediate tuple that a later join might discard.

Costing uses projected key and state widths, key NDVs, existing hash
placement, grouping work and estimated spill, and propagates separate
logical and representative cardinalities through joins. Missing join-key
NDVs use the square root of the input size for grouping. Unknown payload
NDVs receive no assumed compression. The estimates affect choices only.
The search retains one winner per memo requirement, subject to the normal
search limits. It does not enumerate all possible histograms of counts.

The transfer policy is also a memo property. Automatic planning compares
off, child-to-parent, and bidirectional passes across the whole join tree.
Each policy propagates estimated surviving rows in worker traversal order.
Local predicates currently use a selectivity of 0.25. A receiving column
with known NDV uses the estimated fraction covered by the sending domain.
Without a receiving NDV the rule takes no pruning credit. The root charges
filter construction, probes and all-to-all traffic once, including the
transition from exact keys to a 64 KiB Bloom filter above 2,048 local keys.
A distributed scalar reduction compares sending joined rows with sending
partial states. A single-rank join can finish the aggregate on that rank.

For eligible single-table aggregates the implementation rule compares
exchanging projected rows before aggregation with exchanging partial
states. The state estimate uses group NDV (square root of input rows for
an unknown single key), rank count and aggregate width. A matching key
layout permits complete local groups. Top-N pricing includes local sorting,
the exchange of winners and the final merge. For a bounded ordered result
each rank retains at most LIMIT + OFFSET complete rows or groups. Only
rank 0 applies OFFSET. The count threshold candidate additionally prices
the bounds, candidate keys and exact counts. Its runtime fallback still
gathers all partial counts when the candidate limit is exceeded.

For N ranks and B projected bytes, uniform Gather and Shuffle move
B × (N − 1) / N bytes. Broadcast moves B × (N − 1). The model adds a
startup cost per directed stream (N − 1 for Gather, N × (N − 1) for the
other exchanges) and local row work on the busiest rank assuming uniform
partitioning. The join rule includes the existing hash spill estimate.
Defaults of 64 byte equivalents per stream and 16 per row are heuristic.
The estimates exclude RPC framing and final client delivery. Projected
integer columns use 8 bytes and other columns use a conservative 32-byte
estimate. Group estimates use column NDV when available. Join cardinality uses the input product divided by the larger available
key NDV, bounded by surviving rows. Without NDVs it uses the larger input
size for nonempty inputs. Skew, predicate selectivity
and actual network throughput can therefore change which plan is fastest.
