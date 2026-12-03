import TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b
import TinylambOpt.ResearchProofs.CloudBI.Common

/-!
BigBench B2 joins visits to qualifying ranking rows and groups by country.
For each country's probe stream the build supplies an exact match count (zero
for an SQL NULL key or a miss). Ordinary matches may be emitted individually.
A hot key can contribute its entire multiplicity in one aggregate update.
The model counts logical contributions and uses widened, exact integer sums.
-/

namespace TinylambOpt.ResearchProofs.AnalyticsWorkloads.AdaptiveFanout

open TinylambOpt.ResearchGoals.AnalyticsWorkloads (Totals zero plus weighted summarize histogram)
open TinylambOpt.ResearchProofs.CloudBI.Helpers (histogram_getD)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9437730d5b.V1 (summarize_append summarize_replicate)

variable {Row : Type}

/-- The first component is the aggregate state (rows, non-NULL rows, sum).
The second counts updates for matches. A packed miss emits zero updates. -/
def accumulate (fanout : Row → Nat) (revenue : Row → Option Int) (pack : Row → Bool) :
    List Row → Totals × Nat
  | [] => (zero, 0)
  | r :: rs =>
    let (rest, updates) := accumulate fanout revenue pack rs
    let n := fanout r
    if pack r then (plus (weighted n (revenue r)) rest, min 1 n + updates)
    else (plus (summarize (List.replicate n (revenue r))) rest, n + updates)

/-- Any choice of hot keys gives the same bag aggregate. The exact saving
is the number of extra copies beyond the first on the packed hits. -/
theorem adaptiveFanout (fanout : Row → Nat) (revenue : Row → Option Int)
    (pack : Row → Bool) (rows : List Row) :
    let result := accumulate fanout revenue pack rows
    let expanded := rows.flatMap (fun r => List.replicate (fanout r) (revenue r))
    result.1 = summarize expanded ∧
      result.2 + (rows.map (fun r => if pack r then fanout r - 1 else 0)).sum =
        expanded.length := by
  induction rows with
  | nil => exact ⟨rfl, rfl⟩
  | cons r rs ih =>
    obtain ⟨state, work⟩ := ih
    cases hot : pack r <;>
      simp only [accumulate, hot, Bool.false_eq_true, ↓reduceIte,
        List.flatMap_cons, List.map_cons, List.sum_cons, List.length_append,
        List.length_replicate, summarize_append, summarize_replicate, state] <;>
      exact ⟨True.intro, by omega⟩

/-- SQL input columns used on the probe side of B2. -/
structure Visit where
  url : Option String
  country : Option String
  revenue : Option Int

/-- Rows whose non-NULL URL compares equal and whose page rank exceeds the bound. -/
def qualifying (ranks : List (Option String × Option Int)) (v : Visit) :=
  ranks.filter (fun (url, rank) => v.url.any (fun key => url == some key && rank.any (40 < ·)))

/-- Build the counts once. A NULL URL or a page rank that fails the WHERE
condition contributes no key. -/
def buildCounts (ranks : List (Option String × Option Int)) : Std.HashMap String Nat :=
  histogram (ranks.filterMap (fun (url, rank) => if rank.any (40 < ·) then url else none))

/-- NULL probes and missing keys both have zero matches in the inner join. -/
def probeCount (counts : Std.HashMap String Nat) (v : Visit) : Nat :=
  v.url.elim 0 (fun key => counts.getD key 0)

/-- Looking up the materialized build table gives exactly the multiplicity
of the SQL join predicate on the original nullable rows. -/
theorem histogramFanout (ranks : List (Option String × Option Int)) (v : Visit) :
    probeCount (buildCounts ranks) v = (qualifying ranks v).length := by
  cases h : v.url with
  | none =>
    symm
    simp [probeCount, qualifying, h, List.length_eq_zero_iff]
  | some key =>
    simp only [probeCount, buildCounts, qualifying, h, Option.elim_some,
      histogram_getD, List.count_filterMap, ← List.countP_eq_length_filter]
    apply congrArg (fun p => ranks.countP p)
    funext (url, rank)
    cases url <;> cases rank.any (40 < ·) <;> simp

/-- For each country, including a NULL group key, a histogram with one entry
per qualifying URL yields the state of the literal SQL join. A repeated URL
therefore contributes all its copies, even if the associated revenue is NULL. -/
theorem countryJoin (visits : List Visit) (ranks : List (Option String × Option Int))
    (country : Option String) (pack : Visit → Bool) :
    let groupRows := visits.filter (fun v => v.country == country)
    (accumulate (probeCount (buildCounts ranks)) Visit.revenue pack groupRows).1 =
      summarize (groupRows.flatMap (fun v => (qualifying ranks v).map (fun _ => v.revenue))) := by
  dsimp only
  have counts : probeCount (buildCounts ranks) = fun v => (qualifying ranks v).length :=
    funext (histogramFanout ranks)
  rw [counts]
  simp only [List.map_const']
  exact (adaptiveFanout _ _ _ _).1

end TinylambOpt.ResearchProofs.AnalyticsWorkloads.AdaptiveFanout
