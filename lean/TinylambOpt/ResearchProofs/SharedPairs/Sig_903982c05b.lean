
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_903982c05b

namespace V1
theorem getElem?_mem {α : Type} : ∀ (l : List α) (i : Nat) (a : α),
    l[i]? = some a → a ∈ l := by
  intro l
  induction l with
  | nil => simp
  | cons x xs ih =>
      intro i a h
      cases i with
      | zero => simp at h; subst a; simp
      | succ i => simp at h; exact List.mem_cons_of_mem x (ih i a h)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_903982c05b
