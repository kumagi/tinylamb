import TinylambOpt.ResearchProofs.SharedPairs.Pair_e308f6933a

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ab28f35420
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e308f6933a.V1 (nodup_decomp nodup_eraseDups sum_eraseDups_eq_of_mem)

namespace V1
theorem sum_map_filter_eq {α : Type} (l : List α) (f : α → Nat) (p : α → Bool)
    (hz : ∀ x ∈ l, p x = false → f x = 0) :
    (l.map f).sum = ((l.filter p).map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, List.filter_cons]
      by_cases h : p x = true
      · simp [h]
        rw [ih (by intro y hy hpy; exact hz y (by simp [hy]) hpy)]
      · have hf : p x = false := Bool.eq_false_of_ne_true h
        have hx := hz x (by simp) hf
        simp [h, hx]
        exact ih (by intro y hy hpy; exact hz y (by simp [hy]) hpy)

theorem sum_eraseDups_eq_of_mem_zero (f : Nat → Nat) (l₁ l₂ : List Nat)
    (hnd₁ : l₁.Nodup) (hnd₂ : l₂.Nodup)
    (hsub : ∀ d ∈ l₁, d ∈ l₂) (hzero : ∀ d ∈ l₂, d ∉ l₁ → f d = 0) :
    (l₁.map f).sum = (l₂.map f).sum := by
  let l₂' := l₂.filter (fun d => d ∈ l₁)
  have hnd' : l₂'.Nodup := by
    dsimp [l₂']
    exact hnd₂.filter _
  have hmem : ∀ d, d ∈ l₁ ↔ d ∈ l₂' := by
    intro d
    constructor
    · intro hd
      exact List.mem_filter.mpr ⟨hsub d hd, by simp [hd]⟩
    · intro hd
      exact of_decide_eq_true (List.mem_filter.mp hd).2
  have heq1 : (l₁.map f).sum = (l₂'.map f).sum := sum_eraseDups_eq_of_mem f l₁ l₂' hnd₁ hnd' hmem
  have heq2 : (l₂.map f).sum = (l₂'.map f).sum := by
    dsimp [l₂']
    apply sum_map_filter_eq
    intro d hd hpd
    exact hzero d hd (of_decide_eq_false hpd)
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ab28f35420
