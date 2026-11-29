
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_05ea403057

namespace V1
theorem filterMap_filter_eq_self {α β : Type} (p : α → Bool) (f : α → Option β)
    (xs : List α) (h : ∀ x ∈ xs, (f x).isSome = true → p x = true) :
    (xs.filter p).filterMap f = xs.filterMap f := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      cases hf : f x with
      | none =>
          have ih' := ih (fun y hy hys => h y (by simp [hy]) hys)
          by_cases hp : p x = true <;> simp [hf, hp, ih']
      | some y =>
          have hp : p x = true := h x (by simp) (by simp [hf])
          have ih' := ih (fun y' hy hys => h y' (by simp [hy]) hys)
          simp [hf, hp, ih']

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_05ea403057
