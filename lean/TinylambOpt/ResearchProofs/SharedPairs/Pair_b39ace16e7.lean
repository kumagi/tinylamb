
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_b39ace16e7

namespace V1
theorem perm_cons_erase {α : Type} [DecidableEq α] (a : α) (l : List α) (h : a ∈ l) :
    (a :: l.erase a).Perm l := by
  induction l with
  | nil => simp at h
  | cons b bs ih =>
      by_cases hba : b = a
      · subst b
        simp
      · have hab : a ≠ b := by
          intro heq
          exact hba heq.symm
        have hb : a ∈ bs := by simpa [hab] using h
        have ih' := ih hb
        simp [hba, hab] at ih' ⊢
        exact (List.Perm.swap a b (bs.erase a)).symm.trans (List.Perm.cons b ih')

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_b39ace16e7
