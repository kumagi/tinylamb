
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_14617b046e

namespace V1
theorem filter_all_true {α : Type} (p : α → Bool) (l : List α)
    (h : ∀ x ∈ l, p x = true) : l.filter p = l := by
  induction l with
  | nil => rfl
  | cons x l ih =>
      rw [List.filter_cons_of_pos (p := p) (h x (List.mem_cons_self)),
        ih (fun y hy => h y (List.mem_cons_of_mem x hy))]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_14617b046e
