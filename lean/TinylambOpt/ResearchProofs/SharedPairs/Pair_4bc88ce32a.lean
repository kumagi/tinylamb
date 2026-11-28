import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace V1
theorem le_getD_max?_of_mem {l : List Nat} {x : Nat} (hx : x ∈ l) :
    x ≤ l.max?.getD 0 := by
  induction l with
  | nil => cases hx
  | cons y ys ih =>
    simp only [List.max?_cons]
    rcases List.mem_cons.mp hx with rfl | hx
    · cases h : ys.max? with
      | none => simp
      | some m =>
        simp only [Option.getD_some]
        exact Nat.le_max_left _ _
    · have := ih hx
      cases h : ys.max? with
      | none =>
        simp at h
        subst h
        cases hx
      | some m =>
        simp only [h, Option.getD_some] at this ⊢
        exact Nat.le_trans this (Nat.le_max_right _ _)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4bc88ce32a
