
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91

namespace V1
theorem sum_eq_of_perm {l₁ l₂ : List Nat} (p : List.Perm l₁ l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | @cons a l₁ l₂ h ih => show a + l₁.sum = a + l₂.sum; rw [ih]
  | @swap a b l => show b + (a + l.sum) = a + (b + l.sum); omega
  | @trans l₁ l₂ l₃ t₁ t₂ ih₁ ih₂ => omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_2ff601da91
