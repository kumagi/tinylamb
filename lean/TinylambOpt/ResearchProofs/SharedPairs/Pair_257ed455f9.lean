import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_257ed455f9
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem sum_nonpos {xs : List Int} (h : ∀ a ∈ xs, a ≤ 0) : xs.sum ≤ 0 := by
  induction xs with
  | nil => simp
  | cons a as ih =>
      simp only [List.sum_cons]
      have ha := h a (by simp)
      have hi := ih (fun b hb => h b (by simp [hb]))
      omega

theorem max0_le {xs : List Int} {c : Int} (hc : 0 ≤ c)
    (h : ∀ a ∈ xs, a ≤ c) : max0 xs ≤ c := by
  unfold max0
  apply Int.max_le.mpr
  constructor
  · exact hc
  · cases hm : xs.max? with
    | none => simpa [hm]
    | some m => exact (List.max?_le_iff hm).mpr h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_257ed455f9
