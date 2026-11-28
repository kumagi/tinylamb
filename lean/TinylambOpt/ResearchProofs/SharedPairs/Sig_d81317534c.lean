
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d81317534c

namespace V1
theorem filter_length_mono {α : Type} (p q : α → Bool) (xs : List α)
    (h : ∀ a, p a = true → q a = true) :
    (xs.filter p).length ≤ (xs.filter q).length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      by_cases hp : p x = true
      · have hq : q x = true := h x hp
        simp [List.filter_cons, hp, hq]
        omega
      · by_cases hq : q x = true
        · simp [List.filter_cons, hp, hq]
          omega
        · simpa [List.filter_cons, hp, hq] using ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d81317534c
