import TinylambOpt.ProposedGoals.DistinctAggMergeContract

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_dad8b0a17b
open TinylambOpt.ProposedGoals.DistinctAggMergeContract

namespace V1
theorem addOpt_comm_apply (a : Option Int) (x y : V) :
    addOpt (addOpt a x) y = addOpt (addOpt a y) x := by
  cases a <;> cases x <;> cases y <;> simp [addOpt] <;> ac_rfl

theorem foldl_addOpt_perm {l₁ l₂ : List V} (h : l₁.Perm l₂) (a : Option Int) :
    l₁.foldl addOpt a = l₂.foldl addOpt a :=
  h.foldl_eq' (by intro x hx y hy z; exact addOpt_comm_apply z x y) a

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_dad8b0a17b
