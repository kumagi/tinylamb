import TinylambOpt.ResearchGoals.QueryRewrites.EncodedScanAggregates

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_dd4b5dea2b

namespace V1
theorem foldl_min_mono (url : Nat → String) (hmono : ∀ a b, a ≤ b → url a ≤ url b)
    (a : Nat) (as : List Nat) :
    url (as.foldl min a) = (as.map url).foldl min (url a) := by
  induction as generalizing a with
  | nil => simp
  | cons b bs ih =>
      simp only [List.foldl_cons, List.map_cons]
      rw [ih]
      congr 1
      by_cases hab : a ≤ b
      · have hab' := hmono a b hab
        rw [Nat.min_eq_left hab]
        simp [min, hab']
      · have hba : b ≤ a := Nat.le_of_not_ge hab
        have hba' := hmono b a hba
        rw [Nat.min_eq_right hba]
        simp only [min]
        split
        · rename_i h; exact (String.le_antisymm h hba').symm
        · rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_dd4b5dea2b
