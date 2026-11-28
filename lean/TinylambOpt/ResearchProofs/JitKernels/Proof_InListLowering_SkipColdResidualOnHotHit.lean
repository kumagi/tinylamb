import TinylambOpt.ResearchProofs.SharedPairs.Pair_400c86b0a3
import TinylambOpt.ResearchGoals.JitKernels.InListLowering

/-!
A positive hot bitset hit is a plain non-NULL membership witness: the range
filter only removes keys, so a key accepted from `rangeKeys xs lo hi` also
occurs in `xs`, and membership of a non-NULL key makes `test` return
`some true` regardless of any NULL entries that would otherwise matter on a
miss. Hence the cold residual comparisons can be skipped after a hot hit.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.InListLowering_SkipColdResidualOnHotHit
open TinylambOpt.ResearchProofs.SharedPairs.Pair_400c86b0a3.V1 (keep_iff_mem testNF)
open TinylambOpt.ResearchGoals.JitKernels.InListLowering



private theorem test_hit (xs : Keys) (w : Int) (h : some w ∈ xs) :
    test xs (some w) = some true := by
  cases xs with
  | nil => exact absurd h (by simp)
  | cons y ys => rw [testNF y ys w, if_pos (List.contains_iff_mem.mpr h)]

theorem sound : SkipColdResidualOnHotHit.Goal := by
  intro xs lo hi v h
  obtain ⟨w, hv, hw⟩ := keep_iff_mem.mp h
  subst hv
  obtain ⟨a, ha, haeq⟩ := List.mem_filterMap.mp hw
  obtain ⟨hin, _⟩ := List.mem_filter.mp ha
  cases a with
  | none => exact absurd haeq (by cases haeq)
  | some b => exact test_hit xs w ((Option.some.inj haeq) ▸ hin)

end TinylambOpt.ResearchProofs.JitKernels.InListLowering_SkipColdResidualOnHotHit
