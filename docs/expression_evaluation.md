# Expression evaluation policy

## Canonical semantics

**`EvaluateBinary` / `Expression::Evaluate` on the AST is the semantic reference**
for scalar SQL expressions. Any fast path must produce the same `Value` results
for the rows and types it claims to support.

`SAFE_CAST` can suppress conversion errors. `IFERROR`, `NULLIFERROR` and
`ISERROR` can handle SQL errors in the protected argument. All must propagate
cancellation, exhausted memory, exhausted spill space and oversized items
according to [MustAbortEvaluation](../expression/evaluation_context.hpp).
The text-to-number JIT helper records these failures in the invocation arena
before returning to the caller. Check that status before replaying a batch.

## Batch evaluation

`Selection`, `Projection` and computed compact aggregate keys share [BatchExpression](../executor/detail/batch_expression.hpp).
A binding can cover several projection outputs. Separately compiled conjuncts
and hidden common expressions count the rows offered to each binding.
Numeric expressions lower directly into LambIR SSA. Predicates retain
named-layout checks for JIT. Projection can bind by ordinal when the
augmented layout has lost its column names. Selection replays failed
batches against the original conjuncts to preserve error suppression.

A LambScalar instruction identifies its direct binding source. Row inputs
and query slots have independent dense ordinals. Literal values and IN sets
belong to the query frame. A static instruction can still consume row-dependent
operands. Before running a nonempty stage, the JIT wrapper checks the input
array when row slots are used and the query frame when query slots are used.
These checks cover the filter and every output before the first store.
Expressions with no row slots use the logical row count, including repeated
selection indices. An empty batch never evaluates their arithmetic.

A complete projection of eager INT64 and DOUBLE arithmetic can share one
LambScalar DAG across its computed outputs. Direct columns retain their own
positions. Each input column has one definition, identical arithmetic reuses
the first definition, and each literal occurrence has an independent slot.
`outputs` lists result IDs in projection order and allows repeats. The JIT
cache key includes that order. Only the first output descriptor supplies
the shared inputs and literals. Every descriptor supplies a value buffer
and a NULL buffer. Verification rejects unreachable operations, invalid
roots, and control flow in an eager multi-output program.

The interpreter and CodegenBuilder read the same definitions. A checked
failure discards the batch. If the interpreter encounters an arithmetic
error, it replays definition prefixes in output order starting at that
logical row. This preserves the first error of the original column-at-a-time
evaluation even if a later output fails on an earlier row. Fatal errors
return immediately.

A stage can compare uncollated VARCHAR inputs and literals with the six
ordered comparison operators, IS DISTINCT FROM, IS NOT DISTINCT FROM,
LIKE and NOT LIKE. Both distinctness tests produce non-NULL booleans,
treat two NULLs as equal, and use ordinary equality for present strings.
An error evaluating either operand is still observable. Patterns can come from
a literal or a column. Both evaluators share the AST pattern matcher.
A trailing unescaped backslash raises the AST error only on an active
lane with two non-NULL operands. VARCHAR and BYTES also support NULL tests.
A text literal slot stores a word offset to a byte length and payload
in the same execution frame. Frame copies and changed literal lengths do
not affect generated code. Borrowed column slices are read only on active,
non-NULL lanes. Both evaluators use the AST comparison rules for ambiguous
text such as timestamps. A mixed or collated physical column prevents
the native call and preserves the original value metadata during replay.

A LambIR `IN` predicate can reuse the AST's compiled constant set when
the probe and set share a signed INT64, DATE or uncollated STRING domain.
Even a single constant can bind a set so a short list does not prevent stage
compilation. Empty, all-NULL, dynamic or mixed-domain lists use ordinary
expression evaluation. Materialized integer subqueries retain a four-value
minimum for their optional index.
A timestamp-shaped string in the list prevents indexing because the AST
can compare different offsets by instant. The execution frame owns the
expression and its index. Generated code
binds the index once per batch and probes only active, non-NULL values.
A miss returns NULL if the list contains NULL. Missing or disabled indexes
force replay. Cached code holds neither set contents nor their addresses.

`UPPER` and `LOWER` preserve their input type. STRING uses whole-string
Unicode case mapping. BYTES maps ASCII letters and preserves all other bytes,
including embedded NULs. Stage evaluation measures the mapped length before
allocating the output in the query arena.

`REPEAT` preserves the STRING or BYTES type of its first argument.
`CONCAT` over BYTES resolves to BYTES, including when a surrounding
`COALESCE` checks the types of its arms before evaluation. Mixing BYTES
with non-null STRING arguments remains an error. `SUBSTR` and `SUBSTRING`
also preserve the input type, counting UTF-8 characters in STRING and
bytes in BYTES. `BYTE_SUBSTR` requires BYTES. A negative length raises
a SQL error even when the start is beyond the end of a non-NULL input.

`TRIM`, `LTRIM` and `RTRIM` retain STRING or BYTES. The optional cutset
must have the same type. Omission selects the default whitespace set and an
empty cutset removes nothing. The AST and both stage evaluators share
`TrimView`. Active LLVM lanes borrow a descriptor from the stage arena.

A CASE, IF, IFNULL or COALESCE with a DOUBLE result promotes the chosen
integer or decimal value before any parent expression runs. This also
applies when the physical input differs from its declared type and the
stage runs in the interpreter. Rounding after the next operation could
change comparisons or cause a spurious integer overflow.

Row predicates use the same scalar binding as batches. Worker-local
`RowEvaluator` objects hold temporary values and refer to immutable bindings.
The index-only scan binds its predicates once per open. Scan filter caching
owns the frozen literals and the residual predicate. There is no separate
thread-local cache of row bytecode. An untyped NULL result or a COALESCE
with incompatible physical types can fall back to AST evaluation without
assuming a homogeneous result column.

For remaining supported expressions the binding uses `BytecodeCompiler`.

1. `ExpressionRewriter` constant-folds where possible. Boolean absorption,
   factoring and distribution must preserve BOOL validation errors even
   when the operand itself evaluates successfully. Check both its type
   and its evaluation before moving it across a short circuit.
   Folding a self-comparison with `IS [NOT] DISTINCT FROM` removes both
   evaluations. The rule requires both references to resolve uniquely to the
   same scalar column of a supported type. An unbound expression can still
   fail, even when both sides print identically.
2. Supported nodes become a stack program (`BytecodeOp` + typed operands).
3. `BytecodeProgram::TryEvaluateBatch` evaluates every row using
   **`TryEvaluateBinary` and `TryEvaluateUnary`** (plus typed fast kernels) —
   matching the `StatusOr<Value>` AST ground-truth helpers. (`EvaluateBatch`
   is a thin compatibility wrapper.)

The batch evaluator probes compiled string and integer IN sets in logical
row order. A null input or a miss against a nonempty set containing NULL
produces an unknown result. Short or dynamic lists can reuse the operand
through the same stack duplication and removal instructions as the row VM.
For uncollated text with no interval metadata, vector comparisons defer
to the row VM when both operands have timestamp syntax. Ordinary labels
with a numeric prefix and spaces remain byte-comparable.

If bytecode compilation fails, the executor falls back to per-row
`Expression::Evaluate`.

### Predicates on joined chunks

The lazy nested-loop join uses `BytecodeProgram::TryMatchPair` for a single
compiled predicate. The VM loads referenced numeric columns at the two
logical row positions, respecting both selection vectors. A false or NULL
result rejects the pair before collecting the right payload. Inner and
semi joins can defer collecting the left payload until the first match.
Other joins retain the left row for unmatched output.

An unsupported operand, type or evaluation error returns control to the
row evaluator. This preserves error reporting, including overflow and the
join's suppression rules. Conjunctions requiring tolerant evaluation stay
with the ordinary evaluator. No column pointer is retained across a yield
or a spill.

### Short-circuit AND/OR (D7, `docs/design.md`)

`AND` and `OR` compile to control flow, not an eager binary op, so the VM
skips the right operand exactly when the AST evaluator does and the three
evaluation paths (AST / Bytecode / JIT) keep identical truth tables **and
identical error behaviour**:

```
AND:  <left>  JumpIfFalse -> end  <right>  BinaryInt64(AND)   end:
OR :  <left>  JumpIfTrue  -> end  <right>  BinaryInt64(OR)    end:
```

The jump peeks the stack (does not pop), so every path reaches `end` with one
value. NULL never jumps (three-valued logic evaluates the right operand
through `EvaluateBinary`). Consequently `FALSE AND rhs` and `TRUE OR rhs`
never evaluate `rhs`, so a division-by-zero or other error in `rhs` is
suppressed on exactly the rows the AST suppresses it on. The VM runs under a
program counter to support these jumps. LambIR numeric stages encode
short-circuit edges in postorder. Their ordinary interpreter skips inactive
subtrees. LLVM masks errors in inactive arms and replays the batch in order
if a live operation fails. For remaining bytecode, `JitBranchlessProgram`
gates compilation via `ValidateBytecode`, which accepts
AND/OR subtrees including fallible integer operations (`has_fallible_ops`) by
emitting checked kernels that report guarded runtime errors and fall back to
Bytecode/AST when triggered (`executor/selection.cpp`); checked variants flag integer wraps via output
booleans so callers raise the same overflow error as AST without C++ throws.
Diagnostic env vars `TINYLAMB_JIT_DISABLE_OPT` and `TINYLAMB_JIT_DUMP_DIR`
control LLVM O3 middle-end optimization and IR/object dumps (see
`docs/jit_profile.md` and `docs/environment_variables.md`). Coverage lives in
`differential_test.cpp` (`Evaluate_LogicalShortCircuitErrors_MatchAcrossPaths`)
and `bytecode_test.cpp` (`D7_*`).

### Searched CASE (and kPop)

Searched CASE lowers to the same control-flow machinery, one conditional jump
per WHEN: `cond_i; JumpIfTrue -> T_i; Pop`, chained, then `<else | NULL>`;
`T_i: Pop; then_i; Jump -> END`. The conditional jump PEEKS the condition, so
both of its exits pop explicitly (`kPop`): the taken path drops the normalized
TRUE before evaluating the branch, the fall-through drops the FALSE/NULL
condition before the next WHEN. This preserves `TryPickBranch` semantics
exactly: a NULL condition never takes its branch, a raising condition aborts
the whole CASE in evaluation order, and no match yields ELSE-or-NULL. Branch
types must unify (CaseExpression::ResultType kInvalid fails Compile, as
before — such shapes stay on the AST evaluator). The fast interpreter supports the lowering's jumps and Pop operations; VARCHAR/DATE kernels delegate to canonical scalar evaluation. The `IS [NOT] NULL` unary ops are type-agnostic on both legs; `IS [NOT] TRUE/FALSE` compile into the same `kUnaryInt64` opcode for any operand type, but at evaluation time both the bytecode VM and AST require the `INT64` `BOOL` carrier (or `NULL`) and return `kInvalidArgument` for non-BOOL operands. Coverage:
`bytecode_test.cpp` (`SearchedCase_*`) and `differential_test.cpp`.

For a terminal single-WHEN CASE whose two arms only load columns or
constants, the batch evaluator can select numeric or date values using the
predicate vector. NULL conditions select ELSE. It validates both loads and
the optional FLOAT64 promotion before selecting in logical row order.
An arm containing a computation retains conditional execution.

A terminal two-argument `COALESCE` or `IFNULL` can use the same vector
selection when the fallback is a column or constant. A non-NULL first
argument wins even when its value is zero. Computed fallbacks retain the
short-circuit jumps. Mixed numeric arguments with a common FLOAT64 type
can use batch bytecode because the compiler emits a promotion after the
branches converge. Mixed NUMERIC results still require the existing
fallback to avoid changing decimal scale.

The VARCHAR/DATE fast kernels only cover non-collated, non-interval operands:
`FastSlotFromValue` reports `kUnsupported` for collated or interval VARCHAR, so
the fast evaluator first returns to the canonical bytecode VM, which in turn
falls back to the AST evaluator for shapes it cannot compile. The two-step
fallback (fast VM → canonical VM → AST) preserves the AST result for every
rejected shape.

### IN lists (kDup / operand-carrying kPop)

`x IN (a, b, ...)` evaluates the child **exactly once**, matching
`InExpression::TryMembership`: the child value stays under a running
three-valued OR accumulator and every candidate compares against a `kDup`
copy of it (the earlier OR-of-equalities expansion re-evaluated the child
per candidate, diverging on volatile or erroring children and in emitted
program size). For the first item (`i == 0`): `Dup(0); <item_0>; Eq_0` (no
`JumpIfTrue` or trailing `Or`); for each subsequent item (`i > 0`):
`JumpIfTrue -> TAIL; Dup(1); <item_i>; Eq_i; Or`,
with all `JumpIfTrue`s landing on the shared `TAIL: Pop(1)` that drops the
child under the final result — a truthy equality skips later candidates and
their errors exactly like the AST's early return. `kPop` takes the depth of
the element to drop (0 = top, its historical behaviour); `kDup` pushes a
copy of the element at that depth. Coverage: `bytecode_test.cpp`
(`InList_*`) and `differential_test.cpp`.

Within a parallel stage, workers can share a cacheable uncorrelated
subquery result at the same bound call site. The first evaluation still
happens on demand. Only one-column, one-row results containing NULL,
INT64, FLOAT64 or DATE are shared. Slots are charged to the query grant
and released after the workers finish. Captured inputs, volatile calls,
errors and multi-row results are never published to other workers.

For IN subqueries, repeated probes of a cached single-column signed INT64
result may reuse the same dense or sparse membership representation as a
constant list. The index belongs to the evaluation context and the cache key
includes captured values. Above the result cache row limit, only the index
can be retained. A consumer requiring the original values must execute the
subquery again. A NULL candidate makes a miss unknown, including
under NOT IN. Unsupported domains and insufficient grant space retain the
ordinary comparison loop.

Index construction first scans borrowed values to determine the key range
and non-NULL count. It reserves the selected layout and ownership overhead
against the query grant before filling it directly in a second pass. The
last reader releases the reservation. While spill is requested, a dense
bitmap with at most 64 KiB of payload may still use available grant space.
Sparse hash construction is skipped under that pressure.

**Bytecode is the authoritative description of what a batch kernel may assume**
about an expression (column slots, constants, operators, result type).

## Predicate-context semantics (WHERE / JOIN ON)

The strict left-to-right contract above applies to a **single expression**.
At the predicate layer the engine uses two different contracts:

- **WHERE / filter conjuncts are commutative.** `MatchScanFilter`
  (`executor/detail/scan_filter.cpp`) declares this: when any conjunct
  evaluates to a clean `FALSE`/`NULL` on a row, an error raised by a
  *sibling* conjunct on that row is suppressed, because conjuncts are
  logically interchangeable and the optimizer freely reorders, splits, and
  pushes them (`CanonicalizeConjuncts`, predicate pushdown, index sargable
  extraction). Every filter evaluation site — `Selection`, index/index-only/
  bitmap scan residual conditions, `CompiledScanFilter` fallback, and
  **inner-kind** join residuals (a filter by definition) — evaluates
  top-level conjuncts with this tolerant semantics. If no conjunct cleanly
  rejects the row, the error surfaces normally.
- **JOIN ON for outer/semi/anti joins propagates errors.** Swallowing a
  sibling-conjunct error into "row rejected" would corrupt unmatched-row
  padding (LEFT/RIGHT/FULL) and especially semi/anti results, so those join
  kinds evaluate their predicate strictly and propagate errors.

A single conjunct that is itself `guard AND risky` still follows the
strict AST short-circuit order — tolerance applies *between* top-level
conjuncts, not inside one.

Regression pins: `query/query_test_part3.cpp` `WhereConjunctReorderSuppressesSiblingError`
(sibling FALSE suppresses div-by-zero across both textual orders) and the
division-by-zero propagation case (no rejecting sibling → error).

## Native expression and pipeline kernels

The AST defines scalar semantics. The expression JIT compiles verified bytecode.
The pipeline also binds typed LambIR operations to specialized LLVM kernels.
Both paths preserve the same NULL, evaluation order and error rules.

| Kernel | Input | Notes |
| --- | --- | --- |
| Numeric predicate | LambIR scalar SSA with nullable inputs | `Selection` evaluates the same predicate with the interpreter or `CompileStage` and consumes a dense boolean column. A failed batch replays with tolerant conjunct evaluation. |
| Branchless INT64 program | forward-jumping signed-INT64 DAG (`AND`/`OR`, `XOR`, `CASE`, `COALESCE`, `IN (...)`, `IS [NOT] NULL/TRUE/FALSE`, `IS [NOT] DISTINCT FROM`, `ABS`, unary `-`/`~`/`NOT`, `+`/`-`/`*`/`%`, range/constant div-mod, comparisons) | `JitBranchlessProgram::Compile`/`Filter`/`Evaluate` takes per-column 0/1 NULL bytes (`JitColumnInput::nulls`) and applies the same 3-valued logic as bytecode, so NULL-bearing batches are supported. Used by `Selection` (filtering) and `Projection` (INT64 result expressions). |
| LambIR unary operations | Signed INT64 or DOUBLE | Both support negation and NULL tests. INT64 also supports bitwise complement, NOT and truth tests. Boolean operations reject non-NULL inputs outside 0 and 1. Checked negation and boolean validation report errors only on active branches. The unary operation participates in the stage cache key. |
| LambIR DATE extraction | YEAR, MONTH or DAY of a DATE | Ordinary SSA execution shares the AST calendar conversion. LLVM uses checked integer day arithmetic and retains NULL and branch error masks. |
| LambIR bitwise operations | Signed INT64 operands | AND, OR and XOR operate on all 64 bits. Shift builtins share the LLVM emitter with binary shifts. Right shifts zero-fill. A NULL operand yields NULL. Otherwise a negative count raises an error and a count of at least 64 yields zero. The LLVM shift amount is always masked to prevent poison on speculative lanes. |
| LambIR numeric projection | signed INT64 and DOUBLE columns, literals and ordered add/subtract/multiply/divide instructions. Division always produces DOUBLE, even for two integers. Either signed zero as a non-NULL divisor triggers ordered replay for a non-NULL dividend | `Projection` and `ProjectOp` evaluate the same LambIR SSA. Complete eager arithmetic maps share definitions in the DAG. Other supported common expressions use dense hidden columns in logical selection order. |
| LambIR selection and projection | INT64 and DOUBLE comparison of arithmetic expressions, optionally followed by multiple scalar outputs | `CompileSelection` and `CompileStage` check each live operation separately on passing rows, including child operations whose parent returns NULL. On overflow the caller discards temporary output and resumes at the filter. |
| Aggregation | group keys and aggregate arguments | `OocGroupAggSink` binds matching LambReduction argument stages to the pruned input schema, compiles remaining eligible expressions through `JitBranchlessProgram::CompileForChunk` and uses `JitGroupAggKernel` for supported updates. The preceding filter remains an independent operation. |

[Pipeline control](ir/73-execution-contract.md) emits the batch loop directly from operator input requirements, independently of expression promotion thresholds. The executor runs stage barriers in C++. The production scalar JIT validates the SQL type domain before emitting numeric instructions. On first use of each kernel variant, `CodegenBuilder::EmitScalar` converts validated bytecode directly to LLVM values. The former `LowProgram` instruction list is gone. The proposed stage-wide SSA representation is still under development. The bytecode VM and the AST fallback remain available. In particular, integer opcodes cannot implicitly reinterpret dates and a FLOAT32 cast must preserve narrowing and overflow checks.

Dictionary comparisons use a lookup table for the comparison result. Its source
bitmap records NULL strings in the column. The generated comparison also checks
both operands' SSA validity bits because a branch can select NULL in place of
either the column or the literal pattern. When both strings look like timestamps,
the row interpreter and dictionary lookup builder use the AST comparison rules.
Valid timestamps compare by instant (including offsets and nanoseconds). If
parsing fails, normal string comparison applies. The dictionary JIT excludes
INTERVAL columns and literals because byte strings alone cannot preserve
INTERVAL comparison rules or type errors.

ORC checks the process and columnar limits on a code cache miss. If
either finite limit falls below the existing 4 MiB minimum JIT cache
budget, the caller uses its normal fallback for cold code. Resident
code remains reusable. This avoids repeatedly optimizing modules under
severe cache pressure. The module must be destroyed before its LLVM
context on every exit, including rejected compilations.

Promotion rules (default: `JitDefaultThresholdRows()` = 65,536 rows, or early promotion at `JitEarlyPromotionRows()` = 16,384 rows on a full 1,024-row batch, overridable via `TINYLAMB_JIT_THRESHOLD_ROWS` / `TINYLAMB_JIT_EARLY_PROMOTION_ROWS`) live in executor
code and `docs/jit_profile.md`. **New JIT shapes must be justified against an
existing bytecode program**, not against ad-hoc AST rewrites.

## Three paths today (intentional, not three semantics)

| Path | Role |
| --- | --- |
| AST `Evaluate` | General scalar evaluation; relational executor, joins, uncached plans |
| Bytecode interpreter | Default batch path; defines JIT-eligible shapes |
| LLVM JIT | Native execution of selected bytecode programs and verified pipeline operations |

**Do not add a fourth interpretation.** When extending comparisons, dates, or
NULL rules, update `EvaluateBinary` first, then bytecode opcodes, then JIT only
if a matching bytecode pattern exists.

## Testing

`BytecodeTest.EvaluateBatch_WithInt64Comparisons_MatchesAstAndJitSemantics`
checks AST, bytecode, and JIT filter kernels agree on simple INT64
column-vs-constant compares (non-NULL rows for JIT). Add similar tests when
new bytecode→JIT mappings are introduced.

## DATE の暦要素（2026-11-11 監査修正）

`extract_year` / `extract_month` / `extract_day` は DATE の日数から暦要素を求める。
負の年と 5 桁の年も省略せず、AST・Bytecode・高速 VM は同じ値を返す。
文字列を固定位置で切り出す既存の互換処理は VARCHAR 入力だけに適用する。
回帰: `DifferentialTest.AuditDateExtractKeepsSignedAndWideYears`。


### Operator state

[CodegenBuilder](../expression/jit.cpp) emits LLVM IR directly for hash lookups and compact aggregate updates. Its inputs are the [probe layout and per-slot aggregate specifications](../expression/state_ir.hpp). Input addresses belong to the caller. Integer probe batches and group updates honor logical selection order, including repeated physical indices. The group kernel indexes group IDs and weights by batch position. It adds the input offset to index compacted expressions and applies the selection to index source columns. Each NULL bitmap uses the index of its column. The loop checks every slot before committing a run. Arithmetic failure returns the number of completed rows so the generic evaluator resumes at the first untouched row. See the [execution contract](ir/73-execution-contract.md) for supported layouts and limits.

Signed `SUM(INT64)` in the reference evaluator, batch execution and LLVM
accumulates in signed 128 bits. Each non-NULL input has magnitude at most
2^63 and the checked count is at most 2^63 − 1. Partial merges, spill and
weighted updates therefore preserve cancellation across the INT64 boundary.
Only the final group or window frame must fit INT64, including groups pruned
by Top-K. For instance, MAX_INT64, 1, −1 produce MAX_INT64 in any order.
Signed INT64 AVG keeps the same wide numerator and a non-NULL count.
The empty result is NULL. Otherwise the exact quotient rounds once to
binary64 (nearest, ties to even), without an INT64 check on the numerator.
This applies to partials, DISTINCT and window frames. Explicit casts to
DOUBLE still round each argument before aggregation. Scalar argument
arithmetic and unsigned aggregates retain their own rules.

For floating SUM and AVG the generated loop checks all slots before updating the
[ExactF64Sum](../expression/exact_sum.cpp) digits directly in LLVM. It uses
integer arithmetic on the significand. The accumulator handles range changes,
special values, subnormals and periodic carries. Direct inputs with the same
slot and update rule share one state. Partial states merge before
rounding, including after spill. A failed allocation in the JIT callback
returns SIZE_MAX and stops the query with a memory error. A pre-commit arithmetic
failure permits resuming at the failed row. Lazy TwoSum also checks the
executing thread for round-to-nearest and gradual underflow before the
first row. If either condition fails, scalar evaluation starts at row zero
and uses the exact accumulator for additions and merges. Final rounding
preserves subnormal results and rounds overflow to signed infinity even
under directed rounding.

When the exponent range grows beyond the inline digits, the accumulator
charges its wide buffer to the active limited query grant. Outside such a
scope it reserves space from the process query pool. The reservation lasts
until that buffer is destroyed. The scalar compact update also propagates
allocation failure to the pipeline error boundary.
