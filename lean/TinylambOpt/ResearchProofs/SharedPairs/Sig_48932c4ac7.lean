
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_48932c4ac7

namespace V1
theorem eraseDups_eq_self_of_nodup {α : Type} [BEq α] [LawfulBEq α]
    {l : List α} (h : l.Nodup) : l.eraseDups = l := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.nodup_cons] at h
      rw [List.eraseDups_cons]
      have hf : (as.filter fun b => !b == a) = as := by
        apply List.filter_eq_self.mpr
        intro b hb
        have hba : b ≠ a := by
          intro heq
          exact h.1 (heq ▸ hb)
        simp [hba]
      rw [hf, ih h.2]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_48932c4ac7
