import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_553686f1f9
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem getElem?_some {α : Type} (l : List α) (i : Nat) (h : i < l.length) :
    ∃ v, l[i]? = some v := by
  induction l generalizing i with
  | nil => simp at h
  | cons a as ih =>
    cases i with
    | zero => exact ⟨a, by simp⟩
    | succ j =>
      have h' : j < as.length := by
        simp only [List.length_cons] at h
        omega
      exact ih j h'

theorem zip_getElem? {α β : Type} : ∀ (xs : List α) (ys : List β) (i : Nat) {x y},
    xs[i]? = some x → ys[i]? = some y → (xs.zip ys)[i]? = some (x, y) := by
  intro xs
  induction xs with
  | nil => intro ys i x y hx _; cases hx
  | cons a as ih =>
    intro ys i x y hx hy
    cases ys with
    | nil => cases hy
    | cons b bs =>
      cases i with
      | zero =>
        simp only [List.getElem?_cons_zero] at hx hy
        have eax := Option.some.inj hx
        have eby := Option.some.inj hy
        subst eax; subst eby
        simp
      | succ j =>
        simp only [List.getElem?_cons_succ] at hx hy ⊢
        exact ih bs j hx hy

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_553686f1f9
