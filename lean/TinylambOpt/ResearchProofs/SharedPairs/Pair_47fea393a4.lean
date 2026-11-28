import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_47fea393a4
open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace V1
theorem flatMap_length_le_rows (rs : List Report) (rows : Nat)
    (h : ∀ r ∈ rs, r.2.length ≤ rows) :
    (rs.flatMap Prod.snd).length ≤ rs.length * rows := by
  induction rs with
  | nil => simp
  | cons r rs ih =>
      have h1 : r.2.length ≤ rows := h r (by simp)
      have h2 : (rs.flatMap Prod.snd).length ≤ rs.length * rows :=
        ih (by intro x hx; exact h x (by simp [hx]))
      simp only [List.flatMap_cons, List.length_append, List.length_cons]
      rw [Nat.add_mul]
      simp only [Nat.one_mul]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_47fea393a4
