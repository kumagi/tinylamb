
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d0cb32453d

namespace V1
theorem flatMap_congr {α β : Type} (f g : α → List β) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) : xs.flatMap f = xs.flatMap g := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx : f x = g x := h x (by simp)
      have ih' := ih (fun y hy => h y (by simp [hy]))
      simp [List.flatMap_cons, hx, ih']

theorem filterMap_congr {α β : Type} (f g : α → Option β) (xs : List α)
    (h : ∀ x ∈ xs, f x = g x) : xs.filterMap f = xs.filterMap g := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx : f x = g x := h x (by simp)
      have ih' := ih (fun y hy => h y (by simp [hy]))
      cases hf : f x with
      | none =>
          have hg : g x = none := by rw [← hx, hf]
          simp [hf, hg, ih']
      | some y =>
          have hg : g x = some y := by rw [← hx, hf]
          simp [hf, hg, ih']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d0cb32453d
