import TinylambOpt.ResearchGoals.Atlas.RangePlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_180b12e5a0
open TinylambOpt.ResearchGoals.Atlas.RangePlans

namespace V1
theorem filter_nil_of_forall_not {α : Type} (l : List α) (f : α → Bool)
    (h : ∀ a ∈ l, ¬ f a = true) : l.filter f = [] := by
  induction l with
  | nil => rfl
  | cons a as ih =>
      have ha : ¬ f a = true := h a (by simp)
      have has : ∀ b ∈ as, ¬ f b = true := fun b hb => h b (by simp [hb])
      simp [ha, ih has]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_180b12e5a0
