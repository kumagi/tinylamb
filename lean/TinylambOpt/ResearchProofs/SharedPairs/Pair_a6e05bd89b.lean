import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a6e05bd89b
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection.OrdinalResidual

namespace V1
theorem minSpec : ∀ (l : List Nat),
    (l.min? = none ↔ l = []) ∧
    (∀ m, l.min? = some m → m ∈ l ∧ ∀ x ∈ l, m ≤ x) := by
  intro l
  induction l with
  | nil => simp [List.min?]
  | cons x xs ih =>
      constructor
      · constructor
        · intro h
          cases hxs : xs.min? with
          | none =>
              rw [List.min?_cons] at h
              simp [hxs] at h
          | some y =>
              rw [List.min?_cons] at h
              simp [hxs] at h
        · intro h
          simp at h
      · intro m hm
        cases hxs : xs.min? with
        | none =>
            rw [List.min?_cons] at hm
            simp [hxs] at hm
            subst m
            have hxsempty : xs = [] := ih.1.mp hxs
            subst xs
            simp
        | some y =>
            rw [List.min?_cons] at hm
            simp [hxs] at hm
            subst m
            have hymem : y ∈ xs := (ih.2 y hxs).1
            have hyle : ∀ z ∈ xs, y ≤ z := (ih.2 y hxs).2
            by_cases hxy : x ≤ y
            · rw [Nat.min_eq_left hxy]
              constructor
              · simp
              · intro z hz
                simp only [List.mem_cons] at hz
                rcases hz with rfl | hz
                · omega
                · exact Nat.le_trans hxy (hyle z hz)
            · have hyx : y ≤ x := by omega
              rw [Nat.min_eq_right hyx]
              constructor
              · exact List.mem_cons_of_mem x hymem
              · intro z hz
                simp only [List.mem_cons] at hz
                rcases hz with rfl | hz
                · exact hyx
                · exact hyle z hz

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a6e05bd89b
