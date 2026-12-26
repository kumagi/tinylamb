# `query/` — Layer 11 SQL frontend (`sql` rank)

GoogleSQL AST → `Statement` IR → `SqlEngine` routing → Cascades + executors.
Entry points for CLI, server and benchmarks are `SqlEngine::Execute(ctx, sql)`
(`StatusOr<QueryResult>`) and `Prepare(ctx, sql)` (`StatusOr<Executor>`).

## Key files

- `sql_engine.{hpp,cpp}` — facade. `QueryResult` unifies `Next`, `ForEach`,
  `Drain`, `Collect`, `AffectedRows` and `Dump`. Routes set operations
  (INTERSECT binds tighter), GROUP BY/HAVING and UNNEST/lateral queries.
  SELECT execution lowers plans through `executor/pipeline_lowering.hpp`
  (`TryOptimizeLogicalSelect` in `logical_plan_builder.{hpp,cpp}` handles
  eligible `WITH` CTEs, derived set-ops/WITHs, `DISTINCT` aggregates,
  `RIGHT`/`FULL` outer joins, expression and key-only `GROUP BY`, root set
  operations, and 2-child `kApply` lowering for `EXISTS`/`NOT EXISTS`/
  `IN`/`NOT IN`/scalar subqueries with `demand_guard` short-circuit safety;
  `OptimizeDmlSource` in `sql_engine_statements.cpp` routes single-table DML
  source scans through `Optimizer::OptimizeLogical`, preserving
  `require_row_position` and `wait_for_write_intent`; `grouped_pipeline_lowering.{hpp,cpp}`
  lowers grouped SELECT pipelines onto the OOC pipeline runtime;
  `TINYLAMB_EXEC_ENGINE=legacy` was retired in Wave 9b).
  Exposes `LastError`, `LastStatementType`, `LastDmlTable`,
  `ResultColumnNames`, `ThreadExecutionCount`, `RuntimeStats` and
  `CompliancePrimaryKeyMode`.
- `logical_plan_builder.{hpp,cpp}` — builds `normalize::LogicalTree` +
  `LogicalQuery` metadata for `Optimizer::OptimizeLogical` (including 2-child
  `LogicalPlanBuilder::Apply`, multi-level outer-scope correlation frames,
  `RIGHT`/`FULL` outer joins, `GROUP BY expr`, key-only `GROUP BY`, and
  subqueries under demand-evaluated arms
  (`IF`/`IFNULL`/`COALESCE`/`CASE`/`AND`/`OR`/`__between`, lowered under the
  guard that selects the arm; IN-list elements after the first only when
  non-raising); `HAVING` subqueries (after aggregation, before select-list
  subqueries) and `ORDER BY` subqueries; `INNER JOIN ... ON` subquery conjuncts
  (as WHERE conjuncts when no later `RIGHT`/`FULL` join or `LATERAL` source exists); `LATERAL` /
  correlated derived tables (correlated subtree joined by an INNER/LEFT
  `kApply`, columns exposed under bare `__lat<n>_<i>` names)). Basic
  `COUNT/SUM/AVG/MIN/MAX([DISTINCT] x) FILTER (WHERE p)` normalizes to
  `AGG([DISTINCT] CASE WHEN p THEN x END)` (`COUNT(*)` counts `CASE WHEN p
  THEN 1 END`); other filtered aggregates keep `FILTER` and fall back. Current fallback
  boundaries (`Status::kNotImplemented`): `DISTINCT ON`, `AS STRUCT`, `GROUP BY
  ALL`, `GROUPING SETS`/`ROLLUP`/`CUBE`, `FOR UPDATE`, `WITH RECURSIVE`, `BY
  NAME`/`CORRESPONDING` set-ops, `TABLESAMPLE`/`UNNEST`/`USING`/`VECTOR_SEARCH`
  sources, `ARRAY(SELECT ... ORDER BY/LIMIT ...)` (unordered single-column `ARRAY(SELECT ...)` lowers into `ARRAY_AGG` over `kApply`), volatile subqueries/group keys, UDF (`kUnknown`)
  calls wrapping subqueries, a raising subquery under an error-catching call
  (`IFERROR`/`ISERROR`/`NULLIFERROR`), a demand-evaluated raising subquery whose
  guard is not safe to re-evaluate, and subqueries in outer-join `ON` (or in an
  `INNER` `ON` before a later `RIGHT`/`FULL` join or `LATERAL` source). Live SQL coverage:
  `query/logical_subquery_entry_test.cpp`.
- `grouped_pipeline_lowering.{hpp,cpp}` — lowers grouped SELECT pipelines onto
  the OOC pipeline runtime.
- `googlesql_frontend.{hpp,cpp}` — spawns the pinned external
  `TINYLAMB_GOOGLESQL_EXECUTABLE --mode=parse -`, feeds stdin and enforces a
  timeout. Uses a 16-shard parse cache (capacity 1024) and one-second negative
  cache. Literal/comment-masked prepasses rewrite GROUP BY DISTINCT,
  ILIKE / NOT ILIKE (`LOWER() LIKE LOWER()`), CREATE TABLE
  `USING`/`ENGINE=`/`WITH(engine=...)` (`OPTIONS(engine=...)`),
  DISTINCT ON, FETCH WITH TIES, `AT TIME ZONE` (`NormalizeAtTimeZone`),
  and window-frame `EXCLUDE` (`ExtractWindowFrameExclusions` /
  `InjectWindowFrameExclusions`) syntax.
- `googlesql_ast.{hpp,cpp}` + `googlesql_ast_visitor.{hpp,cpp}` — AST dump to
  Statement IR. Missing set-operation text is recovered from source byte ranges.
- `../expression/statement.hpp` — statement types and `SelectStatement`,
  `SelectSource`, `JoinType`, `SetOperationTree` (moved from `query/` in
  Wave 10 so `plan/` and `executor/` depend downward without layering debt). No
  `kExplain`: **EXPLAIN [ANALYZE] (and parenthesized options `ANALYZE`,
  `PIPELINE`, `IR`, `FORMAT TEXT|JSON`) is a Prepare-level string prefix for
  SELECT/WITH and DML (INSERT/UPDATE/DELETE/MERGE)**, rejected for other
  statements without executing them.
- `plan_cache.hpp`, `sql_template.{hpp,cpp}` — fingerprint/literal binding.
  SELECT/UPDATE/DELETE retain parameter slots and rebind on replay. A SELECT
  replay slower than 50 ms and eight times its first replay is replanned.
  INSERT uses a per-execution slot clone in the process-global cache.
  EXPLAIN never participates; non-templatable SQL with literals is parsed
  verbatim, while literal-free SELECTs may replay audited immutable artifacts
  from the compiled-plan cache. Plans based on measured
  clustered order (`PlanBase::DependsOnClusteredOrder()`) must not be cached:
  row mutation can invalidate the order proof and any folded LIMIT/sort.
- `../plan/query_data.{hpp,cpp}` — optimizer input, moved from `query/` into
  `plan/` (`tinylamb_executor`) in Wave 10. `join_reduction.*` simplifies joins.
- **Template-cache contract.** The parsed-tree cache (`FindTemplate` /
  `RememberTemplate` in `sql_engine.cpp`, keyed by the literal-free
  fingerprint) replays through `SqlTemplate::BindSelect`, which must rebuild
  the tree in *text order* and carry every piece of metadata a route depends
  on: `WITH RECURSIVE` markers, `RecursiveDepthSpec` (including its bounds,
  which are metadata rather than expressions, so the binder consumes their
  literals from the parameter list itself), per-branch
  `SetOperationMatch`/`SetOperationKind`, and the `SetOperationTree`. A set
  operation keeps two views of the same operands (the flat `UnionAll()`
  vectors and the tree, sharing the branch nodes) — bind the flat vectors
  once and rebuild the tree from them, or every literal is consumed twice and
  the bind dies with a parameter underflow. Tests can distinguish "the cache
  served this statement" from "it parsed verbatim" with
  `PlanCacheStats().template_fills` / `template_hits`.
  Regressions: `QueryTest.TemplateCacheKeepsRecursiveCteMetadata`,
  `SqlTemplateTest.BindsRecursiveWithSetOperationOnce`,
  `SqlTemplateTest.BindsRecursiveWithDepthBounds`.
- `testdata/googlesql_compliance/` + `googlesql_compliance_file_test_util.*` +
  `googlesql_compliance_test.cpp` — corpus-driven compliance (`[mode=explain]`
  / `[mode=explain_analyze]` fragments). `sql_oracle_fuzzer.*`, `expr_oracle_fuzzer.*`,
  `griffin_fuzzer.*` (+ `scripts/expr_oracle.py` Python oracle),
  `sql_ooc_fuzzer.*` (+ `testdata/ooc_regressions/`), `sql_session_fuzzer.*`
  (+ `testdata/session_regressions/`).

## Before adding syntax

New syntax = frontend parse + `expression/statement.hpp` shape + engine route
(+ plan node if it needs optimizing). V3' debt was resolved in Wave 10 when
`statement.hpp` moved to `expression/statement.hpp`.

Keep `sql_normalizer.{hpp,cpp}` and `join_reduction.{hpp,cpp}` restricted to
general, semantics-preserving normalization. Do not add query-shape or
benchmark-specific rewrites (or `*_rewrites.cpp`); put general algebraic rules
in `expression/rewrite.cpp` or `plan/cascades*.cpp` per root
[`AGENTS.md`](../AGENTS.md) §2.

## DML contracts

- Column DEFAULT uses `Constraint::kDefault` with a constant payload frozen at
  CREATE time; volatile expressions are rejected. INSERT substitutes defaults
  for omitted columns and the `__column_default` VALUES marker. UPDATE SET
  col=DEFAULT resolves the same way. Undeclared defaults are NULL. The single
  constraint slot prevents combining DEFAULT/FOREIGN KEY/PRIMARY KEY on a
  column; conflicting constraints must be rejected explicitly.
- PRIMARY KEY in CREATE TABLE is parsed both as a column attribute
  (`k INT64 PRIMARY KEY`) and as a table-level `PRIMARY KEY (k)` element, and
  INSERT enforces the resulting uniqueness on both spellings (a duplicate key
  fails with `kDuplicates`). `sql_dml_paths_coverage_test` pins this contract.
  Compliance mode can additionally tag the first column as a key for optimizer
  rules.
- MERGE runs under a `QueryMemoryGrant` / `OocQueryScope` backed by a lazy
  `SpillStore`. It lowers `target [INNER|LEFT|RIGHT|FULL] JOIN source ON <cond>`
  (with `FullScanPlan::SetEmitRowPositionColumns` on the locked target scan and
  a `1` sentinel column on the source, plus `Sort` by target position when a
  `WHEN MATCHED` `UPDATE`/`DELETE` clause is present) through
  `Optimizer::OptimizeLogical` and `PipelineLowering`, then streams the joined
  rows into `SpillableStore`-backed pending deletes/updates/inserts (streaming
  straight to the table when no reverse/self FK pre-images are required;
  charging pre-images via `QueryMemoryGrant::LocalBatchCache` otherwise).
  Multiple source matches for target UPDATE/DELETE are rejected. At most one
  NOT MATCHED BY TARGET and one BY SOURCE clause is supported. Ambiguous bare
  names fail, NULL keys do not match, and FK NO ACTION edges are enforced.
  MATCHED may read source columns; BY SOURCE may read only target columns.
  `UPDATE ... FROM` desugars into `MERGE`. Tests: `query/merge_test.cpp`.
- Every write path coerces each value with `Column::ValidateAndCoerceValue`
  before it reaches storage, including `UPDATE t SET s.field = ...` and nested
  array DML: it checks nested types and stamps declared nested `COLLATE` tags.
  An ARRAY/STRUCT column that declares no parts stores its text untagged.
- UPDATE/DELETE WHERE subqueries become joins when the optimizer accepts them.
  `CanDecorrelateWhereClause` only predicts that; `BuildDmlSource` checks the
  optimized plan and, if a query expression remains, rebuilds the source with
  the subquery executor attached and does not cache it.
- CTAS and materialized views declare the element/field collations their rows
  carry. If rows disagree, the ARRAY/STRUCT column stays untyped
  (`HasNestedType() == false`) and its nested collations are removed.
  `REFRESH` ignores parts that are NULL in every row, and otherwise fails with
  `kConflicts` when a type, field name or collation changed, or when an untyped
  column would lose a nested collation.
- TRUNCATE TABLE lowers to unconditional DELETE, retaining MVCC/WAL behavior.
  A dedicated physical chain reset is future work.
  Test: `MergeTest.TruncateTableDropsRowsAndKeepsSchema`.
- CREATE MATERIALIZED VIEW materializes into a catalog table and stores its
  defining SELECT under `Database::kMaterializedViewKeyPrefix` in the functions
  tree. Base writes do not auto-refresh it; `REFRESH MATERIALIZED VIEW [IF EXISTS]
  <name>` (intercepted before the pinned parser like `ANALYZE`, in
  `query/sql_engine_statements.cpp`) recomputes the stored rows and updates freshness metadata.
  DROP removes rows/definition and rejects plain tables.
  `PopulateMatViewCandidates` hands every fresh view over inner/cross joins of
  plain tables to the optimizer as a `plan_ir::MatViewCandidate`: grouped
  (GROUP BY / aggregate) or SPJ (`is_grouped == false`, plain column outputs
  only exposed); matching lives in `plan/matview_match.cpp`.
  Test: `query/matview_test.cpp`.
- CREATE TABLE FUNCTION stores an AST clone. FROM calls substitute
  statement-constant arguments (`SubstituteInSelect`); volatile arguments are
  rejected and trailing DEFAULT binding follows scalar UDF rules.
  Test: `QueryTest.TableValuedFunctionInvokesStoredBody`.
  Builtin GENERATE_SERIES lowers through the same TVF node to implicit UNNEST
  of an ARRAY. Its unaliased column is `value`; START/STOP/STEP named arguments
  reorder to the positional signature. TABLESAMPLE is rejected and JOIN accepts
  TVF operands. Test: `QueryTest.BuiltinTableFunctionBecomesRowSource`.
- `FuseSiblingDerivedAggregates` combines sibling aggregates over the same base
  table and GROUP BY keys. Member WHERE clauses become CASE expressions;
  HAVING lifts to an outer conjunction. Filtered members require a
  `COUNT(CASE WHEN p THEN 1 END) > 0` witness to preserve group membership.
  The rewrite is all-or-nothing: bare member references, outer stars and outer
  subqueries prevent it. A member with its own ORDER BY stays unfused. The
  outer ORDER BY can refer to member columns through the SELECT output names.
  `TINYLAMB_FUSE_SIBLING_AGG=0` disables it; `LastFusedSiblingAggregates()` counts
  firings. Tests: `sibling_aggregate_fusion_test` and
  `QueryTest.SiblingDerivedAggregatesFuseIntoSingleScan`.

`expression/collation.hpp` reaches the frontend: an `ORDER BY x COLLATE 'spec'`
clause (a `Collate` child of `OrderingExpression`) is rewritten into the same
`COLLATE(x, 'spec')` call the function form builds, and a collated SELECT-list
ordinal (`ORDER BY 1 COLLATE 'spec'`) keeps its collator across the deferred
ordinal resolution. Without that the clause parsed but silently ordered binary,
and an unresolved ordinal left a constant key that ordered nothing.

`expression/statement.hpp` records set-operation column matching per pair: the
visitor turns `BY NAME` / `STRICT CORRESPONDING` into `SetOperationMatch::by_name`,
plain `CORRESPONDING` into `corresponding`, and an `ON/BY (col_list)` into
`columns`, then hands the match to the `AddSetOperation` that introduces the
branch. `SelectStatement::MatchFor(pair_index)` resolves it per term (falling
back to the head-level `union_by_name_` flag for hand-built statements).
Both `ExecuteRecursiveCte` and non-recursive set operations (routed to the
relational executor via `sql_engine.cpp`) honor `BY NAME` column binding;
`CORRESPONDING` and `ON/BY (col_list)` are rejected explicitly (`not supported
in relational execution`) rather than silently falling back to positional
matching.

WITH lists are resolved in dependency order, not declaration order, and the
check runs before any rewrite: `SqlEngine::PrepareStatement` calls
`relational_detail::ValidateCteDependencies` (living in
`executor/detail/subquery_runtime`, the lowest place both layers can include)
and reports "cyclic CTE reference among a, b" for a mutual reference. A
non-recursive entry is **not** visible inside its own definition — its
self-named reference resolves to the enclosing WITH or to a catalog table
(the compliance corpus's `with_on_multiple_levels` pins this for nested
WITHs), so it is not a cycle. Only a `WITH RECURSIVE` entry reads its own
name (as the work table). A recursive body that reads a sibling CTE must keep
the dependency-ordered relational route, which is why
`ExecuteUnnestSelect` consults `RecursiveCteLiftable` before minting a
work-table leaf.

A CTE hides a base table of the same name, and WITH names match
case-insensitively. `ExecuteSelectImpl` first runs `CteNameCanonicalizer`:
references take the declared spelling, and a CTE whose name exists in the
catalog is renamed (`dim$cte0`, with the written name kept as the alias), so a
later `GetTable(name)` cannot reach the hidden table. The optimizer has the same
guard: `QueryData::shadowed_cte_names_` carries every CTE in scope, and a rule
that resolves a subquery FROM item against the catalog must check
`IsShadowedCte()`. Tests: `SqlCteShadowingTest.*`,
`OptimizerTest.ShadowedCteNamesNeverResolveToBaseTables`.

Views expand earlier, in the AST visitor, so the visitor tracks WITH scopes
itself (`CteNameScope`). A visible CTE suppresses the expansion of a view with
its name; a non-recursive body sees only the entries before it. The bodies of
views and SQL functions (`SAFE.` calls and DEFAULT arguments included) are
visited with an empty scope, and a CTE named like a table they read is renamed
(`dim$with`), because the body is spliced into the statement the CTE is visible
in. A CTE that hides an outer one is renamed too, and so are the CTEs of a
parenthesized query or first set operand, whose WITH entries move to the
enclosing statement. `UnusedCteName` picks a name no relation of the statement
uses. Tests: `SqlCteViewShadowingTest.*`.

`FoldPipeOperators` extends the current SELECT in place while its output is that
of its FROM clause, so range variables and repeated column names survive
`|> JOIN b ... |> SELECT a.v, b.v`; otherwise it wraps it as a derived table.
A derived table resolves columns by name, so `WrapPipeInput` renames repeated
names of an explicit SELECT list. Tests: `SqlPipeInputTest.*`.

A planned relation resolves columns by name. `RepeatedColumnSeparator` therefore
runs right after `CteNameCanonicalizer`: a derived table or CTE body that
repeats an output name gives the later ones internal names (`x$2`), and every
star reading one is spelled out under the written names, so no route sees two
columns of one name. Naming a repeated column is `kAmbiguousQuery`.
Tests: `RepeatedColumnTest.*`.

`derived_plans` is the single description of a planned FROM source: a CTE
reference, derived table, or sample is planned once and removed from the
statement, so every route (including `ExecuteUnnestSelect`) must join the plan
and not re-read `SelectSource::query`. A parenthesized join keeps its operands
in `nested_sources`; walk FROM lists with `LeafSources()`.
Tests: `SqlCteUnnestTest.*`.

CTE execution strategy is decided before the plan is built, in
`PrepareStatement`, and the order is load-bearing: `InlineSingleUseCtes`
(non-recursive entry with exactly one reference becomes a derived source, so
the body runs once and M5 flattening pushes the consumer's WHERE into the
body's scan) → `PushSharedCteRestrictions` (an entry that stays shared
materializes once, and only the **disjunction** of the per-site restrictions
may be pushed into its body: one site's predicate alone would delete rows
another site needs) → `MaterializeCtes` (one eager cell, shared `kValues`
leaf) → `FlattenDerivedSources`. The pushdown is gated on plain FROM sites
joined by CROSS/INNER, a self-only predicate at every site, a single-table
unnamed projection body with no GROUP BY/DISTINCT/LIMIT/QUALIFY/window/
set-op/subquery, and an `EstimateSelectivity < 1` estimate from the base
table's statistics (for single-target CTEs, no statistics ⇒ no pushdown;
multi-target UNION-over-GROUP BY CTEs still push when statistics are absent). `LastCteRestrictionPushdowns()`
reports it; `SqlEnginePushesSharedCteRestrictionsDisjunctively` pins the
disjunction, the gates, and the shrunken cell (leaf `rows_evaluated`).

## Locking selects

`SELECT ... FOR UPDATE` is GoogleSQL's only lock clause (the AST's `LockMode`
node; `FOR SHARE`/`NOWAIT`/`SKIP LOCKED` are parser errors). It is not a new
lock layer: the statement takes the **DML source contract**, i.e.
`QueryData::require_row_position_ = true` makes the access path `lock_rows`,
so the scan reserves a write intent (`Transaction::AddWriteSet`) on every row
it visits *before* the WHERE drops it, and the intent lives until
commit/abort. Consequences to keep in mind when touching the select route:

- The predicate is applied after the lock, exactly like UPDATE/DELETE sources;
  a full scan reserves the whole scanned table (safe, wider than PostgreSQL's
  matched-rows-only rule). An index range still bounds the visited rows.
- Shapes with no single row position per output row (JOIN, aggregate, DISTINCT,
  GROUP BY, HAVING, window, set operation, CTE, derived source, table sample)
  are refused with an explicit diagnostic, as is the relational route (it does
  not carry positions). Never fall back to an unlocked read.
- `BindSelect` must re-apply `ForUpdate()`; otherwise a template-cache hit
  replays the statement as an unlocked read.
- Rows come from the locking scan's head-version resolution, so the returned
  image and the locked image are the same version.

The wait policy is an embedder knob, not syntax: GoogleSQL has no
`NOWAIT`/`SKIP LOCKED` (the parser stops after `FOR UPDATE`).
`SqlEngine::SetForUpdateWaitMode(kNoWait)` makes the statement use the
try-lock path (`QueryData::wait_for_write_intent_ = false`, the same policy
DELETE's source scan uses) so a conflicting writer fails the statement at once
with `kConflicts` instead of parking for the 5s cap. The mode is part of the
plan-cache fingerprint for `FOR UPDATE` text; without that, a plan filled under
`kWait` would be replayed by a `kNoWait` engine.

Regressions: `QueryTest.SqlEngineForUpdate*`,
`SqlTemplateTest.BindSelectPreservesForUpdate`.

Test: `./build/query_test` (`query_test_part*.cpp`),
`googlesql_frontend_test`, `googlesql_ast_test`,
`sql_template_test`, `join_reduction_test`, `sql_clustered_order_test`,
`sql_collation_test`, `pipeline_p3a_sql_test`, `sql_ooc_fuzzer_test`,
TPC-H/TPC-C suites (`sql_engine_tpch_test`, `sql_engine_tpcc_test`),
`sql_extra_test`.

CREATE INDEX SQL routes through `CreateIndexStatement` to
`Database::CreateIndex`: plain ascending column keys, UNIQUE, IF NOT EXISTS,
GoogleSQL STORING, `CREATE SEARCH INDEX`, and `CREATE VECTOR INDEX` are
supported. Names are checked within the target table. Expression/DESC/OPTIONS/
OR REPLACE spellings are rejected explicitly (outside the supported
SEARCH/VECTOR options). The pinned AST dump omits IF NOT EXISTS / OR REPLACE, so the
visitor validates the source keyword prefix (including comments); source-less
CREATE INDEX dumps are refused. DDL never enters the literal template cache.
Regressions: `GoogleSqlAstTest.CreateIndex*`, `SqlEngineExtraTest.SqlCreateIndex*`.
