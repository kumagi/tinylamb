
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_40080ca647

namespace V1
theorem orBool {p q : Prop} [Decidable p] [Decidable q] (h : p ∨ q) : (decide p || decide q) = true := by
  rw [Bool.or_eq_true_iff]
  rcases h with hp | hq
  · exact .inl (by rw [decide_eq_true_eq]; exact hp)
  · exact .inr (by rw [decide_eq_true_eq]; exact hq)

theorem andBool {p q : Prop} [Decidable p] [Decidable q] (h : p ∧ q) : (decide p && decide q) = true := by
  rw [Bool.and_eq_true]
  exact ⟨by rw [decide_eq_true_eq]; exact h.1, by rw [decide_eq_true_eq]; exact h.2⟩

theorem orOfOrBool {p q : Prop} [Decidable p] [Decidable q] (h : (decide p || decide q) = true) : p ∨ q := by
  rcases Bool.or_eq_true_iff.mp h with hp | hq
  · exact .inl (of_decide_eq_true hp)
  · exact .inr (of_decide_eq_true hq)

theorem notOr {p q : Prop} [Decidable p] [Decidable q] (h : ¬ (decide p || decide q) = true) : ¬ p ∧ ¬ q := by
  rcases Decidable.em p with hp | hp
  · exact absurd (orBool (Or.inl hp)) h
  · rcases Decidable.em q with hq | hq
    · exact absurd (orBool (Or.inr hq)) h
    · exact ⟨hp, hq⟩

theorem notAnd {p q : Prop} [Decidable p] [Decidable q] (h : ¬ (decide p && decide q) = true) : ¬ p ∨ ¬ q := by
  rcases Decidable.em p with hp | hp
  · right
    intro hq
    exact h (andBool ⟨hp, hq⟩)
  · left; exact hp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_40080ca647
