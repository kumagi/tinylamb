import TinylambOpt.ResearchGoals.QueryRewrites.Common

/-!
Optimization and execution contracts (proved in
`TinylambOpt.ResearchProofs.SF30ScalingAndJoinCliffs`) derived from the EVO-X2
SF=30 3-database benchmark investigation (TinyLamb vs DuckDB 2.0.0 vs ClickHouse
26.10.2.103).

Each `Goal` captures a semantic equivalence or cost/soundness invariant needed
to eliminate a measured SF=30 scaling cliff or correctness gap:
- Strided and 2-level paged bitsets (`TPC-H Q03/Q04/Q05/Q07/Q08/Q09/Q10/Q21`,
  `TPC-DS Q17/Q29/Q64/Q72/Q78`): removes the hardcoded 64M / 134M key-span caps.
- Eager vs deferred materialization block-touch bound (`TPC-H Q05/Q07/Q09`).
- Semi-join domain pushdown below `GROUP BY` (`TPC-H Q21`).
- Bilateral multiplicity-weighted pre-aggregation for `SUM`/`COUNT` over
  many-to-many joins and exact integer `SUM` without `2^53` bailout
  (`H2O H5`, `LDBC-SNB L2`).
- Partitioned/spilled `GROUP BY` merge uniqueness (`LDBC-SNB L2` mismatch).
- Disjunctive `EXISTS` to union semi-join (`TPC-DS Q35/Q45`).
- CTE self-join to conditional aggregation (`TPC-DS Q04/Q11/Q74`).
- Surrogate-key reduction before wide-string `INTERSECT`/`EXCEPT`
  (`TPC-DS Q14/Q38/Q87`).
- Bloom-filter probe rejection soundness (`TPC-H Q03/Q05/Q07/Q09/Q10`).
- Constant-filtered group-key elimination (`JOB J3`, `Public BI Q108`).
-/

namespace TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs

open QueryRewrites (forKey frequency)

/-- TPC-H Q03/Q04/Q05/Q07/Q08/Q09/Q10: when every key in a finite build set `keys`
satisfies `base ≤ k` and `(k - base) % stride = 0` for `stride > 0` (for example
`o_orderkey` with `stride = 4` in TPC-H), testing membership in the compressed
strided index space `(x - base) / stride` is exact. This divides the dense bitset
span by `stride`, keeping SF=30 `o_orderkey` (180M span -> 45M bits) inside L3. -/
def StridedDenseBitsetSound.Goal : Prop :=
  ∀ (keys : List Nat) (base stride x : Nat),
    0 < stride →
    (∀ k ∈ keys, base ≤ k ∧ (k - base) % stride = 0) →
    let slots := keys.map (fun k => (k - base) / stride)
    (base ≤ x ∧ (x - base) % stride = 0 ∧ slots.contains ((x - base) / stride) = true) ↔
      keys.contains x = true

/-- TPC-H SF=30+ / TPC-DS SF=30+: a two-level paged bitset partitioned into pages
of fixed width `pageBits > 0` preserves exact membership over an unbounded key
span, removing the `64M` / `134M` `kMaxDenseSpan` fallback cliff while allocating
pages only for populated key buckets. -/
def TwoLevelPagedBitsetSound.Goal : Prop :=
  ∀ (keys : List Nat) (pageBits x : Nat),
    0 < pageBits →
    let activePages := (keys.map (fun k => k / pageBits)).eraseDups
    let pageSlots (p : Nat) :=
      (keys.filter (fun k => decide (k / pageBits = p))).map (fun k => k % pageBits)
    (activePages.contains (x / pageBits) = true ∧
      (pageSlots (x / pageBits)).contains (x % pageBits) = true) ↔
      keys.contains x = true

/-- TPC-H Q05/Q07/Q09 (`deferred_materialize_ms`): if every compressed block in
`blocks` contains at least one surviving row ID, random-access deferred
materialization must decompress at least as many blocks as an eager sequential
scan (`blocks.length`), so eager projection is never worse in block
decompressions. -/
def SelectiveDeferredMaterializeCost.Goal : Prop :=
  ∀ (numBlocks : Nat) (hitBlocks : List Nat),
    (∀ b < numBlocks, b ∈ hitBlocks) →
    numBlocks ≤ hitBlocks.eraseDups.length

/-- TPC-H Q21 (`86.3M` groups -> `~30k` groups): pushing a semi-join key domain
`domain` below a `GROUP BY` key `k` preserves the exact group `COUNT` and `SUM`
for every key `k ∈ domain`. This allows decorrelated `EXISTS`/`NOT EXISTS`
aggregates on `lineitem` to filter by qualifying outer `l_orderkey` values before
grouping. -/
def SemiJoinDomainPushdownBeforeGroupBy.Goal : Prop :=
  ∀ (rows : List (Nat × Int)) (domain : List Nat) (k : Nat),
    k ∈ domain →
    let filtered := rows.filter (fun r => domain.contains r.1)
    (filtered.filter (fun r => decide (r.1 = k))).length =
      (rows.filter (fun r => decide (r.1 = k))).length ∧
    ((filtered.filter (fun r => decide (r.1 = k))).map Prod.snd).sum =
      ((rows.filter (fun r => decide (r.1 = k))).map Prod.snd).sum

/-- H2O H5 (`876s -> <40ms`) & LDBC-SNB L2: bilateral multiplicity-weighted
pre-aggregation for `SUM` over a many-to-many equijoin `L ⋈_{L.k = R.k} R`
followed by `GROUP BY g`. Pre-aggregating `L` by `(k, g)` into `(cntL, sumL)` and
`R` by `k` into `(cntR, sumR)` yields exact `COUNT`, `SUM(vL)`, and `SUM(vR)`
without materializing the quadratic join output. -/
def BilateralMultiplicityPreAggJoin.Goal : Prop :=
  ∀ (left : List (Nat × Nat × Int)) (right : List (Nat × Int)) (g : Nat),
    let joined :=
      left.flatMap (fun (kL, gL, vL) =>
        (right.filter (fun (kR, _) => decide (kL = kR))).map
          (fun (_, vR) => (gL, vL, vR)))
    let joinedG := joined.filter (fun (gL, _, _) => decide (gL = g))
    let keys := (left.map Prod.fst).eraseDups
    let leftG (k : Nat) :=
      left.filter (fun (kL, gL, _) => decide (kL = k ∧ gL = g))
    let rightK (k : Nat) :=
      right.filter (fun (kR, _) => decide (kR = k))
    (keys.map (fun k => (leftG k).length * (rightK k).length)).sum = joinedG.length ∧
    (keys.map (fun k => ((leftG k).map (fun (_, _, vL) => vL)).sum *
                        ((rightK k).length : Int))).sum =
      (joinedG.map (fun (_, vL, _) => vL)).sum ∧
    (keys.map (fun k => ((leftG k).length : Int) *
                        ((rightK k).map Prod.snd).sum)).sum =
      (joinedG.map (fun (_, _, vR) => vR)).sum

/-- H2O H5 (`executor/detail/analytics_factorized_join.cpp:353-361`, cf. `kAvg`
at `:374-382`): exact integer `SUM` across weighted groups is associative and
exact in `Int` even past `2^53`; unlike `AVG` cast to IEEE-754 `double`,
integer `SUM` does not need a `2^53` bailout guard. -/
def ExactIntSumFactorization.Goal : Prop :=
  ∀ (groups : List (Nat × Int)),
    (groups.map (fun (mult, s) => (mult : Int) * s)).sum =
      (groups.flatMap (fun (mult, s) => List.replicate mult s)).sum

/-- LDBC-SNB L2 (SF=30 row-count mismatch `783k != 5.29M`): merging partial
grouped `(count, sum)` states from multiple workers or spilled partitions by
re-aggregating on the distinct union of keys produces unique output keys
(`Nodup`) whose per-key `(count, sum)` matches single-pass global grouping. -/
def PartitionedGroupByMergeUniqueness.Goal : Prop :=
  ∀ (partitions : List (List (Nat × Int))),
    let allRows := partitions.flatten
    let allKeys := (allRows.map Prod.fst).eraseDups
    allKeys.Nodup ∧
    ∀ k ∈ allKeys,
      (partitions.map (fun p => (p.filter (fun r => decide (r.1 = k))).length)).sum =
        (allRows.filter (fun r => decide (r.1 = k))).length ∧
      (partitions.map (fun p => ((p.filter (fun r => decide (r.1 = k))).map Prod.snd).sum)).sum =
        ((allRows.filter (fun r => decide (r.1 = k))).map Prod.snd).sum

/-- TPC-DS Q35 (`1,438 ms vs 153 ms`) & Q45 (`670 ms vs 83 ms`): a disjunction of
two correlated `EXISTS` (or `IN`) subqueries on the same outer key is equivalent
to a single semi-join against the union of both inner key sets, allowing full
hash semi-join decorrelation. -/
def DisjunctiveExistsToUnionSemiJoin.Goal : Prop :=
  ∀ (outerKeys innerA innerB : List Nat),
    outerKeys.filter (fun k => innerA.contains k || innerB.contains k) =
      outerKeys.filter (fun k => (innerA ++ innerB).contains k)

/-- TPC-DS Q04 (`1,718 ms`), Q11 (`1,057 ms`), Q74 (`965 ms`): self-joining a
grouped CTE on key `k` across two disjoint tag partitions (`t = t1` and `t = t2`,
such as `d_year = 2001` vs `2002`) is equivalent to a single grouped scan with
conditional `SUM` accumulators and presence indicators, eliminating the hash
self-join. -/
def CteSelfJoinToConditionalAggregate.Goal : Prop :=
  ∀ (rows : List (Nat × Nat × Int)) (t1 t2 k : Nat),
    t1 ≠ t2 →
    let sumFor (t : Nat) :=
      ((rows.filter (fun (rk, rt, _) => decide (rk = k ∧ rt = t))).map (fun (_, _, v) => v)).sum
    let hasFor (t : Nat) :=
      rows.any (fun (rk, rt, _) => decide (rk = k ∧ rt = t))
    let condSum (t : Nat) :=
      ((rows.filter (fun (rk, _, _) => decide (rk = k))).map
        (fun (_, rt, v) => if rt = t then v else 0)).sum
    (hasFor t1 = true ∧ hasFor t2 = true) →
      condSum t1 = sumFor t1 ∧ condSum t2 = sumFor t2

/-- TPC-DS Q14 (`3,094 ms`), Q38 (`676 ms`), Q87 (`656 ms`): when a projection
`proj : K → A` from compact integer surrogate keys to wide string tuples is
injective on the active key set, `INTERSECT` and `EXCEPT` over projected tuples
commute with `proj`, so set operations can run on compact integer keys before
materializing strings. -/
def SurrogateKeySetOpReduction.Goal : Prop :=
  ∀ (left right : List Nat) (proj : Nat → String),
    (∀ x y, (x ∈ left ∨ x ∈ right) → (y ∈ left ∨ y ∈ right) → proj x = proj y → x = y) →
    (∀ a : String,
      ((left.filter (fun k => right.contains k)).map proj).contains a =
        ((left.map proj).contains a && (right.map proj).contains a)) ∧
    (∀ a : String,
      ((left.filter (fun k => !right.contains k)).map proj).contains a =
        ((left.map proj).contains a && !((right.map proj).contains a)))

/-- TPC-H Q03/Q05/Q07/Q09/Q10 (`min_max+bloom` with `probe_rows_rejected=0`):
any probe-side Bloom filter with zero false negatives (`k ∈ build → bloom k = true`)
soundly filters probe rows before decoding non-key payload columns or probing the
join hash table, preserving the exact equijoin output. -/
def BloomFilterBlockPruningSound.Goal : Prop :=
  ∀ (build : List (Nat × Int)) (probe : List (Nat × Int)) (bloom : Nat → Bool),
    (∀ b ∈ build, bloom b.1 = true) →
    let probeFiltered := probe.filter (fun p => bloom p.1)
    let joinWith (ps : List (Nat × Int)) :=
      ps.flatMap (fun (kp, vp) =>
        (build.filter (fun (kb, _) => decide (kb = kp))).map (fun (_, vb) => (kp, vp, vb)))
    joinWith probeFiltered = joinWith probe

/-- JOB J3 (`208 ms vs 32 ms`) & Public BI Q108 (`4.25 ms vs 0.90 ms`): when a
`WHERE` predicate pins the sole `GROUP BY` key to a constant `c`, grouped
aggregation reduces to a single 0-key scalar accumulator (emitting one group
`(c, count, sum)` iff at least one row passes, and empty otherwise), avoiding
hash-table group insertion on every surviving row. -/
def ConstantFilterGroupKeyElimination.Goal : Prop :=
  ∀ (rows : List (Nat × Int)) (c : Nat),
    let matching := rows.filter (fun r => decide (r.1 = c))
    let keys := (matching.map Prod.fst).eraseDups
    (matching = [] → keys = []) ∧
    (matching ≠ [] →
      keys = [c] ∧
      (matching.filter (fun r => decide (r.1 = c))).length = matching.length ∧
      ((matching.filter (fun r => decide (r.1 = c))).map Prod.snd).sum =
        (matching.map Prod.snd).sum)

end TinylambOpt.ResearchGoals.SF30ScalingAndJoinCliffs
