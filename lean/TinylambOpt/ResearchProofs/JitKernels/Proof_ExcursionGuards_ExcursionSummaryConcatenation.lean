import TinylambOpt.ResearchProofs.SharedPairs.Pair_57f09e764f
import TinylambOpt.ResearchProofs.SharedPairs.Pair_08eab58778
import TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

/-!
A fused chunk's prefix extrema can be computed from the two segments'
summaries: running the scan of `b` from the accumulator `a.sum` shifts every
`b`-prefix by `a.sum`, so `low (a++b) = min (low a) (a.sum + low b)` and
dually for `high`. The proof characterizes membership in `path (a++b)` via
`List.scanl_append` (each element is either an `a`-prefix or `a.sum` plus a
`b`-prefix) and transfers the extrema through that decomposition with
`min?_eq_some_iff`/`max?_eq_some_iff`. SQL execution may therefore compute
chunk summaries segment-by-segment.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.ExcursionGuards_ExcursionSummaryConcatenation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_57f09e764f.V1 (some_min)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_08eab58778.V1 (add_sum_mem_scanl foldl_sum high_append mem_path_append_left mem_path_append_right mem_path_append_split mem_path_shift path_append_form path_shift some_max)
open TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards











private theorem low_append (a b : List Int) :
    low (a++b) = min (low a) (a.sum + low b) := by
  obtain ⟨ma, hma⟩ := some_min a
  obtain ⟨mb, hmb⟩ := some_min b
  obtain ⟨ham, hab⟩ := List.min?_eq_some_iff.mp hma
  obtain ⟨hbm, hbb⟩ := List.min?_eq_some_iff.mp hmb
  have hsome : (path (a++b)).min? = some (min ma (a.sum + mb)) := by
    refine List.min?_eq_some_iff.mpr ⟨?_, ?_⟩
    · rcases Int.le_total ma (a.sum + mb) with h | h
      · rw [Int.min_eq_left h]
        exact mem_path_append_left a b ma ham
      · rw [Int.min_eq_right h]
        exact mem_path_append_right a b mb hbm
    · intro v hv
      obtain h1 | h2 := mem_path_append_split a b v hv
      · have hle := hab v h1
        rcases Int.le_total ma (a.sum + mb) with h | h
        · rw [Int.min_eq_left h]; omega
        · rw [Int.min_eq_right h]; omega
      · have hle := hbb (v - a.sum) h2
        rcases Int.le_total ma (a.sum + mb) with h | h
        · rw [Int.min_eq_left h]; omega
        · rw [Int.min_eq_right h]; omega
  show (path (a++b)).min?.getD 0 = min (low a) (a.sum + low b)
  rw [hsome]
  have ha : low a = ma := by rw [low, hma, Option.getD_some]
  have hb : low b = mb := by rw [low, hmb, Option.getD_some]
  rw [ha, hb, Option.getD_some]


theorem sound : ExcursionSummaryConcatenation.Goal := by
  intro a b
  rw [low_append, high_append]

end TinylambOpt.ResearchProofs.JitKernels.ExcursionGuards_ExcursionSummaryConcatenation
