
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c8dfe1860b

namespace V1
theorem init_le_foldl_max (l : List Nat) (c : Nat) : c ≤ l.foldl max c := by
  induction l generalizing c with
  | nil => simp
  | cons a l ih =>
      simp only [List.foldl_cons]
      exact Nat.le_trans (Nat.le_max_left c a) (ih (max c a))

theorem foldl_max_le (l : List Nat) (c t : Nat) (h : ∀ x ∈ l, x ≤ t) (hc : c ≤ t) :
    l.foldl max c ≤ t := by
  induction l generalizing c with
  | nil => exact hc
  | cons a l ih =>
      simp only [List.foldl_cons]
      exact ih (max c a) (fun x hx => h x (by simp [hx]))
        (Nat.max_le.mpr ⟨hc, h a (by simp)⟩)

theorem mem_le_foldl_max (l : List Nat) (c x : Nat) (h : x ∈ l) : x ≤ l.foldl max c := by
  induction l generalizing c x with
  | nil => simp at h
  | cons a l ih =>
      simp only [List.mem_cons] at h
      simp only [List.foldl_cons]
      rcases h with hxa | hx
      · subst x
        exact Nat.le_trans (Nat.le_max_right c a) (init_le_foldl_max l (max c a))
      · exact ih (max c a) x hx

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c8dfe1860b
